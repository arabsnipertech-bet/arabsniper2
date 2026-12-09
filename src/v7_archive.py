"""V7 evidence in the existing private journals and dated result archive."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from audit_storage import open_verified_json, read_store, write_store
from lateral_matrix import market_id, settle_spec, specification
from multimarket_model import stamp
from v7_decision import canonical, fingerprint, COMBOS, GOAL, GG, GG_SH, SIGNAL_ROLES
from v7_probability import VERSION, MEASUREMENT_PROTOCOL, blend_rates, finite, score_model, utc

ROME = ZoneInfo('Europe/Rome')
FINISHED = {'FT', 'AET', 'PEN'}
VOID = {'CANC', 'ABD', 'AWD', 'WO'}
WEIGHTS = (.50, .55, .60, .65, .70, .75, .80)
BENCHMARKS = frozenset((*GOAL.values(), GG, GG_SH, *(market_id(specification('result', 'ft', side))
                                          for side in ('1', 'x', '2'))))
WEIGHT_BENCHMARKS = BENCHMARKS | {market_id(specification('btts', 'ft', 'yes'))}
MONITORED = BENCHMARKS | {
    market_id(specification('btts', 'ft', 'yes')),
    *(market_id(spec) for spec in COMBOS),
}
ABLATIONS = frozenset({'sensitivity', 'odds_rising', 'price', 'suspicious_divergence',
                       'yield_floor', 'oci_negative'})


def day_path(root, day):
    return Path(root) / f'auditarchive/prematch_{day}_v7.json'


def valid_snapshot(snapshot, meta, published):
    observed, kickoff, at = (stamp(t) for t in
                             (snapshot.get('captured_at'), meta.get('kickoff'), published))
    valid = (snapshot.get('version') == VERSION and str(meta.get('fixture_id')) == snapshot.get('fixture_id')
             and observed and kickoff and at and observed <= at < kickoff
             and stamp(snapshot.get('kickoff')) == kickoff)
    if not valid:
        return False
    return fingerprint({k: v for k, v in snapshot.items() if k != 'sha256'}) == snapshot.get('sha256')


def read_quote_state(path, fixture_ids):
    """Stream the matrix ledger once. Attach only points that existed at publication."""
    if not fixture_ids or not path.is_file():
        return {}
    import ijson
    with open_verified_json(path) as stream:
        return {fid: value for fid, value in ijson.kvitems(stream, 'matrix_quotes', use_float=True)
                if fid in fixture_ids}


def quote_evidence(source, snapshot):
    cutoff = stamp(snapshot['captured_at'])
    if stamp(source.get('kickoff')) != stamp(snapshot['kickoff']):
        return None
    groups, intermediate = {}, {}
    for name, points in source.get('groups', {}).items():
        samples = []
        for point in points:
            at, updated = (stamp(point.get(k)) for k in ('observed_at', 'provider_updated_at'))
            if not at or at > cutoff or updated and updated > at:
                continue
            prices = {side: odd for side, odd in (point.get('odds') or {}).items()
                      if finite(odd) and odd > 1}
            if prices:
                samples.append(dict(at=utc(at), provider_at=utc(updated), prices=prices,
                                    complete=point.get('complete'),
                                    executable=point.get('quote_executable')))
        if samples:
            # Each scan remains available in the journal. Retain the first
            # observed price and latest observation for each source per scan.
            samples.sort(key=lambda p: p['at'])
            groups[name] = samples if len(samples) < 2 else [samples[0], samples[-1]]
            # Keep one extra observed provider point for the markets in the
            # weekend study. Re-reading a cached price is not a new update.
            if any(part in name for part in ('|result|ft|', '|total|ht|', '|total|ft|',
                                             '|asian_total|ht|', '|asian_total|ft|', '|btts|ht|', '|btts|ft|')):
                distinct = {}
                for sample in samples:
                    when = sample['provider_at']
                    if when and when <= sample['at'] and sample['complete'] is True and sample['executable'] is True:
                        distinct.setdefault(when, sample)
                if len(distinct) >= 3:
                    intermediate[name] = distinct[sorted(distinct)[-2]]
    if not groups:
        return None
    evidence = dict(source='matrix_quotes', captured_at=snapshot['captured_at'], groups=groups)
    if intermediate:
        evidence['intermediate'] = intermediate
    return {**evidence, 'sha256': fingerprint(evidence)}


def checked_score(result):
    score = dict(result)
    if score.get('ft_period') in ('extra_time', 'penalties', 'aet', 'pen'):
        score.update(home_ft=None, away_ft=None)
    for key in ('home_ht', 'away_ht', 'home_ft', 'away_ft'):
        if type(score.get(key)) is not int or score[key] < 0:
            score[key] = None
    if any(score[s+'_ft'] is None or score[s+'_ht'] is None or score[s+'_ht'] > score[s+'_ft']
           for s in ('home', 'away')):
        score.update(home_ht=None, away_ht=None)
    return score


def score_periods(result):
    """Normalized home_ft/away_ft are 90' only; never use aggregate goals."""
    score = checked_score(result)
    return dict(regulation_90=dict(home=score['home_ft'], away=score['away_ft'],
                    available=None not in (score['home_ft'], score['away_ft']),
                    source='normalized_fulltime'),
                extra_time=result.get('extra_time'), penalties=result.get('penalties'),
                final_status=result.get('status'), extra_time_included=False, penalties_included=False)


def rescheduled_result(result):
    return result.get('status') == 'PST' and bool(stamp(result.get('rescheduled_to')))


def merge_verified_result(previous, incoming):
    old, new = checked_score(previous or {}), checked_score(incoming or {})
    if new.get('transport') == 'audit_api' and (new.get('status') in VOID or rescheduled_result(new)):
        return new
    if old.get('status') in FINISHED and None not in (old['home_ft'], old['away_ft']):
        if new.get('status') not in FINISHED or None in (new['home_ft'], new['away_ft']):
            return old
        if None in (new['home_ht'], new['away_ht']) and None not in (old['home_ht'], old['away_ht']):
            return checked_score(dict(new, home_ht=old['home_ht'], away_ht=old['away_ht']))
    return new


def pattern_proposals(snapshot, outcomes):
    """One priced, actually elected contract per event in the final prematch snapshot."""
    from v7_patterns import pattern
    proposals = {}
    for pick in (snapshot.get('triad') or {}).values():
        if not pick or pick.get('playable') is False or not finite(pick.get('odd')) or pick['odd'] <= 1:
            continue
        key = pick['market_id']
        row = snapshot['markets'].get(key) or {}
        quote = row.get('quote') or {}
        price_at = stamp(quote.get('quote_observed_at'))
        result = outcomes.get(key) or {}
        if (pick['odd'] != row.get('odd') or quote.get('bookmaker_id') is None or not price_at
                or price_at > stamp(snapshot['captured_at']) or result.get('win') not in (0,1)
                or result.get('loss') != 1-result['win']):
            continue
        event = row.get('price_upgrade_control_market',key)
        identifier = pick.get('pattern_id')
        if not identifier:
            identifier, _ = pattern(json.loads(event),snapshot.get('rates') or {},row.get('features') or {})
        if identifier:
            proposals[event] = dict(pattern_id=identifier,odd=pick['odd'],outcome=int(result['win']))
    return proposals


def results_for_day(store, day, at, fetched=None, previous=None):
    """Latest valid pre-kickoff publication per fixture; outcomes kept separately."""
    from decision_shadow import V7_VERSION, settle_v7

    latest, invalid = {}, 0
    before_hour = {}
    kickoffs = defaultdict(set)
    for record in store.get('analysis_updates', {}).values():
        if not record.get('publication_snapshot') or record.get('retrospective'):
            continue
        meta = record.get('fixture') or {}
        snapshot = (((record.get('multimarket') or {}).get('matrix') or {}).get('v7'))
        if not snapshot:
            continue
        if not valid_snapshot(snapshot, meta, record.get('captured_at')):
            invalid += 1
            continue
        kickoff = stamp(snapshot['kickoff'])
        fid = snapshot['fixture_id']
        kickoffs[fid].add(kickoff)
        if kickoff.astimezone(ROME).date() != day or kickoff >= at:
            continue
        # The journal records when this version was staged for publication.
        # Its calculation time can be older (for example on a cached refresh).
        published = stamp(record['captured_at'])
        order = (published, stamp(snapshot['captured_at']))
        if fid not in latest or order > latest[fid][0]:
            latest[fid] = (order, snapshot, (record.get('settlement') or {}).get('result'))
        if ((snapshot.get('decision_shadow') or {}).get('version') == V7_VERSION
                and published <= kickoff - timedelta(hours=1)):
            earlier = before_hour.get(fid)
            if earlier is None or order > earlier[0]:
                before_hour[fid] = (order, snapshot)
    prior = (previous or {}).get('fixtures', {})
    fixtures, samples, progress = {}, [], Counter()
    for fid, (_, snapshot, settled) in sorted(latest.items()):
        prior_result = prior.get(fid, {}).get('result') or {}
        result = merge_verified_result(prior_result, settled) if settled else checked_score(prior_result)
        if (fetched or {}).get(fid):
            result = merge_verified_result(result, fetched[fid])
        status = result.get('status')
        score_fields = ('status', 'home_ft', 'away_ft', 'home_ht', 'away_ht')
        same_score = all(result.get(key) == prior_result.get(key) for key in score_fields)
        observed_at = (prior.get(fid, {}).get('observed_at')
                       if same_score and prior.get(fid, {}).get('observed_at') else utc(at))
        state = ('void' if status in VOID else 'postponed' if status == 'PST' else
                 'suspended' if status in ('SUSP', 'INT') else
                 'settled' if status in FINISHED and result.get('home_ft') is not None
                 and result.get('away_ft') is not None else 'pending')
        progress[state] += 1
        outcomes = {}
        rows = snapshot['markets']
        measured = (snapshot.get('measurement') or {}).get('protocol') == MEASUREMENT_PROTOCOL
        benchmarks = WEIGHT_BENCHMARKS if measured else BENCHMARKS
        role_for_market = defaultdict(list)
        role_prices = defaultdict(dict)
        commitments = snapshot.get('triad_commitments')
        signals = snapshot['signals']
        if commitments is not None:
            signals = dict(signals)
            for slot, role in SIGNAL_ROLES.items():
                pick = commitments.get(slot)
                signals[role] = pick if pick and not pick.get('study_only') else None
        signals = dict(signals)
        for slot,pick in (snapshot.get('triad') or {}).items():
            if pick and pick.get('playable') is True and finite(pick.get('odd')):
                signals[SIGNAL_ROLES[slot]] = pick
        for role, signal in signals.items():
            if role == 'observations' or not signal or signal.get('playable') is False:
                continue
            market = signal.get('market_id')
            if market:
                key = market_id(canonical(json.loads(market)))
                role_for_market[key].append(role)
                if finite(signal.get('odd')):
                    role_prices[key][role] = signal['odd']
        models = {}
        for key, row in rows.items():
            spec = json.loads(key)
            settled_weights = settle_spec(spec, result) if state == 'settled' else None
            if settled_weights is None:
                outcomes[key] = None
                continue
            win, loss = settled_weights
            odd = row.get('odd')
            profit = win * (odd - 1) - loss if finite(odd) and odd > 1 else None
            if row.get('tier') == 'NO_BET':
                profit = None
            outcomes[key] = dict(win=win, loss=loss, roi=profit)
            binary = win + loss == 1 and win in (0, 1)
            if not binary or key not in MONITORED and not role_for_market.get(key) and not row.get('choice_explanation'):
                continue
            comparable = key in benchmarks and row.get('fair') is not None
            if comparable and not models:
                models = {str(weight): score_model(blend_rates(snapshot['statistics'],
                          snapshot['market_projection'], weight)) for weight in WEIGHTS}
            variants = ({weight: round(model.estimate(spec)['p'], 8) for weight, model in models.items()}
                        if comparable else {})
            samples.append(dict(fixture_id=fid, market=key, date=str(day), kickoff=snapshot['kickoff'],
                observed_at=observed_at, outcome=int(win), roi=profit, roles=role_for_market.get(key, []),
                # Keep the production learning population exactly unchanged.
                # GG FT's new counterfactual grid is research-only.
                benchmark=key in BENCHMARKS,
                role_roi={role: win*(price-1)-loss for role, price in role_prices.get(key, {}).items()},
                supported=row['supported'],
                tier=row.get('tier'), horizon=row.get('horizon'), niche_id=row.get('niche_id'),
                features=row['features'], edge_exclusions=row['edge_exclusions'],
                policy_exclusions=row['policy_exclusions'], raw=row['raw'], corrected=row['corrected'],
                calibrated=row['calibrated'], v51=row['v51'], fair=row['fair'], variants=variants))
            if row.get('choice_explanation'):
                samples[-1].update(pattern_id=row['pattern_id'], factors_triggered=row['factors_triggered'],
                    choice_explanation=row['choice_explanation'], calibration_shadow=row.get('calibration_shadow'),
                    weaker_side_lambda=row.get('weaker_side_lambda'))
            if measured:
                samples[-1].update(statistics=row.get('statistics'),
                    audit_weight_benchmark=key in benchmarks,
                    captured_at=snapshot['captured_at'], forecast_sha256=snapshot['sha256'],
                    measurement_protocol=MEASUREMENT_PROTOCOL,
                    measurement_config_sha256=snapshot['measurement'].get('config_sha256'),
                    decision_quality_policy=snapshot.get('decision_quality_policy'),
                    selected_badge_policy=snapshot.get('selected_badge_policy'),
                    selected_qualification=row.get('selected_qualification'),
                    model_weight=snapshot.get('weight'),
                    audit=(snapshot['measurement'].get('markets') or {}).get(key))
                # This describes the latest saved election, never an imputed P
                # for an earlier official commitment with another timestamp.
                current = snapshot.get('triad')
                if isinstance(current, dict):
                    roles = [role for role,pick in current.items() if pick and pick.get('playable') is not False and pick.get('market_id') == key
                             and pick.get('probability') == row.get('calibrated')
                             and pick.get('odd') == row.get('odd')]
                    selected = any(pick and pick.get('market_id') == key for pick in current.values())
                    samples[-1].update(latest_snapshot_roles=roles,
                        selection_population='selected' if roles else 'unavailable' if selected else 'unselected')
        for pick in (commitments or {}).values():
            if pick.get('playable') is False:
                continue
            market = pick['market_id']
            weights = settle_spec(json.loads(market), result) if state == 'settled' else None
            if weights is None:
                outcomes[market] = None
            else:
                win, loss = weights
                outcomes[market] = dict(win=win, loss=loss, roi=win * (pick['odd'] - 1) - loss)
        fixtures[fid] = dict(forecast_sha256=snapshot['sha256'], kickoff=snapshot['kickoff'],
                             captured_at=snapshot['captured_at'], observed_at=observed_at,
                             status=state, result=result, outcomes=outcomes,
                             pattern_proposals=pattern_proposals(snapshot,outcomes),
                             kickoff_conflict=len(kickoffs[fid]) > 1)
        if measured:
            fixtures[fid].update(measurement=snapshot['measurement'], score_periods=score_periods(result))
        if 'triad' in snapshot:
            fixtures[fid]['no_bet_slots'] = {role: dict(market_id=p['market_id'],reason=p.get('no_bet_reason'),
                outcome=outcomes.get(p['market_id'])) for role,p in snapshot['triad'].items() if p and p.get('tier')=='NO_BET'}
            fixtures[fid].update({key: snapshot.get(key) for key in ('triad', 'tier', 'badge', 'horizon', 'niche_id')})
            if commitments is not None:
                from official_selections import archived_choice
                fixtures[fid]['triad'] = {role: archived_choice(commitments[role], snapshot)
                    if commitments.get(role) else (snapshot['triad'].get(role)
                        if (snapshot['triad'].get(role) or {}).get('choice_explanation') else None)
                    for role in SIGNAL_ROLES}
        if (snapshot.get('decision_shadow') or {}).get('version') == V7_VERSION:
            if len(kickoffs[fid]) > 1:
                fixtures[fid]['decision_shadow'] = {'status': 'kickoff_conflict'}
            else:
                score = result if state == 'settled' else {}
                fixtures[fid]['decision_shadow'] = {
                    'latest': settle_v7(snapshot, score),
                    'before_hour': settle_v7(before_hour[fid][1], score) if fid in before_hour else None}
                if measured:
                    # Read-only audit grid, also forwarded by the existing
                    # compact learning report. Never a training benchmark.
                    gg_ft = market_id(specification('btts', 'ft', 'yes'))
                    fixtures[fid]['decision_shadow']['latest']['research_weight_grid'] = {
                        r['market']: {k: r.get(k) for k in ('variants', 'fair', 'outcome', 'captured_at', 'forecast_sha256')}
                        for r in samples if r['fixture_id'] == fid and r['market'] == gg_ft
                        and r.get('audit_weight_benchmark') is True}
    return dict(version=VERSION, date=str(day), generated_at=utc(at),
                counts=dict(progress), rejected_forecasts=invalid, fixtures=fixtures, samples=samples)


def archive_day(root, store, day, at, fetched=None, *, incomplete_fixtures=None):
    path = day_path(root, day)
    previous = read_store(path, {})
    by_id = {str(m.get('fixture', {}).get('fixture_id')): m.get('fixture', {}).get('result')
             for d in (fetched or {}).get('days', []) for m in d.get('matches', [])}
    output = results_for_day(store, day, at, by_id, previous)
    if incomplete_fixtures is not None:
        output['incomplete_fixtures'] = len(incomplete_fixtures)
    if output['fixtures'] or output['rejected_forecasts'] or not path.is_file():
        write_store(path, output)
    elif previous:
        return previous
    return output
