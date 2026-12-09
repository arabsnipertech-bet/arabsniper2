"""Freeze and evaluate the experimental Gold report without affecting selection."""

from collections import Counter, defaultdict
import json
from random import Random

from adaptive_calibration import MIN_N_MACRO
from lateral_matrix import market_id, settle_spec
from market_scope import core_market
from matrix_quotes import partition
from quote_sources import fresh
from v7_archive import ROME, checked_score
from v7_decision import canonical, fingerprint
from v7_shortlist import REASONS, binary_market, lower_hit_rate, observed_partition, probability
from v7_probability import finite, stamp, utc
from v7_shadow_metrics import paired_metrics


VERSION = 'gold-shortlist-shadow-v1'
MODELS = ('campo', 'fair', 'v7', 'experimental')


def spec_for(value):
    try:
        spec = json.loads(value)
        if not isinstance(spec, dict) or not all(k in spec for k in ('kind', 'period', 'side')):
            return None
        return canonical(spec) if core_market(spec) else None
    except (ValueError, TypeError):
        return None


def freeze_reports(reports):
    """Keep accepted, excluded and unpriced slots, including an explicit empty observation."""
    rows = []
    for report in sorted(reports.values(), key=lambda r: r['date']):
        proposals, excluded = report['proposals'], report['excluded']
        for selected, items in ((True, proposals), (False, excluded)):
            for item in items:
                fixture = str(item['fixture_id'])
                spec = spec_for(item.get('market'))
                contract = market_id(spec) if spec else None
                history = item.get('historical_evidence') or {}
                quote = item.get('quote') or {}
                source = {'report': report['sha256'], 'forecast': item.get('forecast_sha256'),
                          'configuration': item.get('model_configuration'), 'algorithm': report['protocol']}
                identity = fingerprint([fixture, contract or item.get('role')])
                rows.append(dict(id=fingerprint([identity, source, selected, item.get('role')]),
                    identity=identity, fixture_id=fixture, kickoff=item.get('kickoff'), date=report['date'],
                    decision_at=report['as_of'], forecast_at=item.get('captured_at'),
                    forecast_published_at=item.get('published_at'), source=source,
                    selected=selected, role=item.get('role'), market=contract, spec=spec,
                    probability=dict(campo=item.get('field_probability'), fair=item.get('market_probability'),
                                     v7=item.get('model_probability'), experimental=history.get('shadow_probability')),
                    quote={**quote, 'odd': item.get('odd')}, history=history,
                    fields=item.get('field_evidence'), movement=item.get('movement'),
                    reason=item.get('reason'), counter_signals=item.get('contra_signals', []), badges=item.get('badges', [])))
        if not proposals and not excluded:
            rows.append({'id': fingerprint([report['sha256'], 'empty']), 'identity': None, 'selected': False,
                         'fixture_id': None, 'date': report['date'], 'decision_at': report['as_of'],
                         'source': {'report': report['sha256'], 'algorithm': report['protocol']},
                         'reason': 'no_usable_publication'})
    return rows


def executable(row, at):
    quote = row.get('quote') or {}
    updated, observed, kickoff = map(stamp, (quote.get('provider_updated_at'), quote.get('quote_observed_at'),
                                            row.get('kickoff')))
    return bool(quote.get('quote_executable') is True and quote.get('bookmaker_id') is not None
                and finite(quote.get('odd')) and quote['odd'] > 1
                and updated and observed and updated <= observed <= at
                and fresh(updated, at, kickoff))


def close_value(row, item, published, kickoff):
    # A later snapshot's own complete bookmaker partition is usable as a
    # closing comparison only with a matching contract and native market.
    quote = row['quote']
    if not executable(row, published):
        return None
    markets = ((item.get('measurement') or {}).get('markets') or {})
    trace = markets.get(row['market']) or {}
    pair = trace.get('partitions') or {}
    if (trace.get('quote_usable') is not True or quote.get('bet_id') is None
            or str(pair.get('bookmaker_id')) != str(quote.get('bookmaker_id'))
            or str(pair.get('bet_id')) != str(quote['bet_id'])
            or not pair.get('spec') or market_id(canonical(pair['spec'])) != row['market']):
        return None
    captured = stamp(item.get('captured_at'))
    point = observed_partition(pair.get('current') or {}, row['spec'], captured, kickoff)
    if not point:
        return None
    later, seen = stamp(point['at']), stamp(point['seen_at'])
    if (not published < seen <= captured < kickoff or later <= stamp(quote['provider_updated_at'])
            or (kickoff-later).total_seconds() > 10800):
        return None
    return {'value': quote['odd']/point['odd']-1, 'bookmaker_id': quote['bookmaker_id'],
            'market': row['market'], 'provider_updated_at': point['at'], 'observed_at': point['seen_at'],
            'odd': point['odd']}


PENDING = {
    'future_publication': 'Pubblicazione successiva al cutoff',
    'invalid_prematch': 'Identità o orario prematch incompleto',
    'ambiguous_kickoff': 'Orari di inizio discordanti',
    'awaiting_result': 'Esito ufficiale in attesa',
    'result_timing': 'Orario di osservazione dell’esito non verificabile',
    'unresolved_contract': 'Dati insufficienti per liquidare il contratto',
}


def outcome(row, source, cutoff, conflicting=False):
    kickoff, decision, published = map(stamp, (row.get('kickoff'), row.get('decision_at'), row.get('published_at')))
    pending = lambda reason: {'status': 'pending', 'reason': reason}
    if published and published > cutoff:
        return pending('future_publication')
    if not (row.get('spec') and decision and published and kickoff and decision <= published < kickoff):
        return pending('invalid_prematch')
    fixture = (source.get('fixtures') or {}).get(row['fixture_id']) or {}
    result = checked_score(fixture.get('result') or {})
    if (conflicting or fixture.get('kickoff_conflict')
            or fixture and stamp(fixture.get('kickoff')) != kickoff
            or result.get('provider_kickoff') and stamp(result['provider_kickoff']) != kickoff):
        return pending('ambiguous_kickoff')
    if fixture.get('status') != 'settled':
        return pending('awaiting_result')
    observed = stamp(fixture.get('observed_at'))
    provider_at = stamp(result.get('provider_observed_at')) if result.get('provider_observed_at') else observed
    if not (provider_at and observed and kickoff < provider_at <= observed <= cutoff):
        return pending('result_timing')
    payout = settle_spec(row['spec'], result)
    if payout is None:
        return pending('unresolved_contract')
    win, loss = payout
    net = win * (row['quote']['odd']-1) - loss if executable(row, published) else None
    return {'status': 'closed', 'win': win, 'loss': loss, 'roi': net,
            'observed_at': utc(observed), 'archive_sha256': source.get('sha256'),
            'clv': close_value(row, fixture, published, kickoff)}


def first_occurrences(rows):
    """One displayed observation and one never-selected control per exact contract."""
    selected, excluded = {}, {}
    for row in sorted(rows, key=lambda r: (r['published_at'], r['decision_at'], r['id'])):
        collection = selected if row['selected'] else excluded
        collection.setdefault(row['identity'] or row['id'], row)
    return list(selected.values()), [r for key, r in excluded.items() if key not in selected]


def cluster_intervals(rows, value, draws=400):
    output = {}
    for by in ('fixture_id', 'date'):
        groups = defaultdict(list)
        for r in rows:
            if finite(r.get(value)):
                groups[r[by]].append(r[value])
        clusters = [(sum(groups[k]), len(groups[k])) for k in sorted(groups)]
        estimates = []
        if len(clusters) >= 2:
            rng = Random(20261209)
            for _ in range(draws):
                drawn = rng.choices(clusters, k=len(clusters))
                estimates.append(sum(v for v, _ in drawn)/sum(n for _, n in drawn))
        estimates.sort()
        output[by] = dict(clusters=len(clusters), interval=[estimates[int(p*(len(estimates)-1))]
                           for p in (.025, .975)] if estimates else None)
    return output


def paired_results(rows):
    # Within one population, complementary outcomes share one complete
    # partition and one realised event. Retain its first published contract.
    contracts = {}
    for row in sorted(rows, key=lambda r: (r['published_at'], r['id'])):
        spec, p = row.get('spec'), row.get('probability') or {}
        if (row['status'] != 'closed' or not spec or not binary_market(spec)
                or (row['win'], row['loss']) not in ((1, 0), (0, 1))
                or not all(probability(p.get(name)) for name in MODELS) or not 0 < p['fair'] < 1):
            continue
        contracts.setdefault((row['fixture_id'], partition(spec)[0]), row)
    paired = list(contracts.values())
    models = {}
    for name in MODELS:
        evaluation = paired_metrics([dict(r, probability=r['probability'][name],
                                          fair=r['probability']['fair'], outcome=int(r['win'])) for r in paired])
        models[name] = {k: evaluation[k] for k in ('brier', 'log_loss', 'calibration_bins',
                                                  'brier_delta', 'log_loss_delta', 'bootstrap')}
    fixtures = len({r['fixture_id'] for r in paired})
    return dict(n=len(paired), fixtures=fixtures, models=models,
                evidence='available' if fixtures >= MIN_N_MACRO else 'insufficient')


def summarize(rows, sources, now):
    from gold_triad_reserves import PROTOCOL as RESERVE_PROTOCOL

    shortlist, reserves = [], []
    for row in rows:
        (reserves if (row.get('source') or {}).get('algorithm') == RESERVE_PROTOCOL else shortlist).append(row)
    result = summarize_variant(shortlist, sources, now)
    if reserves:
        result['reserves'] = summarize_variant(reserves, sources, now)
    return result


def summarize_variant(rows, sources, now):
    eligible = [r for r in rows if stamp(r.get('published_at')) and stamp(r['published_at']) <= now]
    chosen, skipped = first_occurrences(eligible)
    schedules = defaultdict(set)
    for row in eligible:
        if row.get('fixture_id') and stamp(row.get('kickoff')):
            schedules[row['fixture_id']].add(stamp(row['kickoff']))

    def evaluated(records):
        return [{**r, **outcome(r, sources.get(r['date'], {}), now, len(schedules[r['fixture_id']]) > 1)} for r in records]

    rows, controls = evaluated(chosen), evaluated(skipped)
    closed = [r for r in rows if r['status'] == 'closed']
    pending = [r for r in rows if r['status'] == 'pending']
    wins = sum(r['win'] == 1 for r in closed)
    losses = sum(r['loss'] == 1 for r in closed)
    binary = wins + losses
    priced = [r for r in closed if finite(r['roi'])]
    closes = [{**r, 'clv_value': r['clv']['value']} for r in rows if r.get('clv')]
    details = dict(proposals=len(rows), fixtures=len({r['fixture_id'] for r in rows}),
        pending=dict(n=len(pending), fixtures=len({r['fixture_id'] for r in pending}),
                     reasons=dict(Counter(PENDING[r['reason']] for r in pending))),
        closed=dict(n=len(closed), fixtures=len({r['fixture_id'] for r in closed}), won=wins, lost=losses,
                    half_wins=sum(r['win'] == .5 and r['loss'] == 0 for r in closed),
                    half_losses=sum(r['loss'] == .5 and r['win'] == 0 for r in closed),
                    refunded=sum(r['loss'] == r['win'] == 0 for r in closed),
                    evidence='available' if len({r['fixture_id'] for r in closed}) >= MIN_N_MACRO else 'insufficient'),
        hit_rate=dict(n=binary, value=wins/binary if binary else None,
                      interval=[lower_hit_rate(binary, wins), 1-lower_hit_rate(binary, losses)] if binary else None),
        roi=dict(n=len(priced), value=sum(r['roi'] for r in priced)/len(priced) if priced else None,
                 intervals=cluster_intervals(priced, 'roi')),
        clv=dict(n=len(closes), value=sum(r['clv_value'] for r in closes)/len(closes) if closes else None,
                 intervals=cluster_intervals(closes, 'clv_value')),
        matched=paired_results(rows), excluded_matched=paired_results(controls),
        exclusions=dict(Counter(REASONS.get(r.get('reason') or '', r.get('reason') or 'Motivo non disponibile')
                   if r.get('reason') != 'no_usable_publication' else 'Giornata senza fotografia utile' for r in skipped)),
        missing_quotes=sum(not finite((r.get('quote') or {}).get('odd')) for r in [*chosen,*skipped]),
        stale_quotes=sum(r.get('reason') == 'stale_quote' or (r['selected'] and not executable(r, stamp(r['published_at'])))
                         for r in [*chosen,*skipped]),
        incomparable=sum((r.get('movement') or {}).get('status') != 'verified' for r in [*chosen,*skipped]))
    details.update(protocol=VERSION, as_of=utc(now), observations=len(eligible))
    return details
