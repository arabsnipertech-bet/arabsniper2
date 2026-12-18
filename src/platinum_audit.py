"""Prospective Platinum audit; frozen choices, saved results, zero provider calls."""
from collections import defaultdict
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from audit_storage import read_store, write_store
from gold_competitions import output_allowed
from gold_policy_audit import attach_result, settle_saved_archives, valid_result
from lateral_matrix import MODEL_ID, settle_spec
from multimarket_model import stamp
from platinum_policy import POLICY_ID, LEGACY_POLICY_ID, evaluate
from selected_qualification import POLICY_ID as SELECTED_POLICY_ID, evaluate_selected
from v7_patterns import POLICY as EMPIRICAL_POLICY, certify_triad

FIELDS = ('id', 'label', 'spec', 'odd', 'first_odd', 'quote_status', 'bookmaker',
          'bookmaker_id', 'provider_updated_at', 'quote_observed_at', 'cache_source_at',
          'cache_expires_at', 'oci', 'delta_pct', 'selected_margin_pct', 'paired_books',
          'agreeing_books', 'selected_movement', 'movement_confirmed', 'fair_direction_coherent',
          'statistical_pct', 'ev_pct', 'ev_low_pct', 'quality', 'platinum', 'opportunity')


def selected_snapshot(match, observed_at):
    """Validate the sealed election under the exact policy which awarded it.

    The legacy flow audit remains a separate cohort. No qualification is
    inferred from the label alone, and no price or observation is renewed.
    """
    from v7_archive import valid_snapshot
    from v7_decision import TRIAD_LIMITS, compatible
    assessment, meta = match['multimarket'], match['fixture']
    matrix = assessment['matrix']; saved = matrix['v7']
    at = saved.get('captured_at')
    policy_id = saved.get('selected_badge_policy')
    if not valid_snapshot(saved,meta,observed_at):
        raise ValueError('Selected Platinum snapshot mismatch; refusing publication')
    sources = {row['id']:row for row in matrix.get('rows',[])}
    choices = []
    for role,pick in (saved.get('triad') or {}).items():
        if not pick or pick.get('tier') != 'PLATINUM':
            continue
        key = pick['market_id']; record = (saved.get('markets') or {}).get(key) or {}
        source = sources.get(pick.get('source_market_id')) or {}
        if not record or not source or source.get('id') != record.get('source_market_id'):
            raise ValueError('Selected Platinum source mismatch; refusing publication')
        saved_proof = pick.get('selected_qualification') or {}
        if saved_proof.get('policy_id') != policy_id or stamp(saved_proof.get('evaluated_at')) != stamp(at):
            raise ValueError('Selected Platinum decision clock mismatch; refusing publication')
        held = [other['market_id'] for name,other in saved['triad'].items()
                if name != role and other and not other.get('study_only') and not other.get('observation_only')]
        if policy_id == EMPIRICAL_POLICY:
            explanation = pick.get('choice_explanation') or {}
            if (explanation != record.get('choice_explanation') or explanation.get('price_basis') != 'bookmaker'
                    or pick.get('odd') != source.get('odd') or pick.get('odd') != record.get('odd')):
                raise ValueError('Empirical Platinum contract mismatch')
            certification = explanation['certification']
            history = {k:certification.get(k) for k in (
                'pattern_sample_n','pattern_wins','pattern_avg_odd','pattern_hit_rate_pct',
                'pattern_break_even_pct','pattern_hit_margin_pp')}
            origin = explanation.get('decision_origin') or saved_proof.get('decision_origin')
            decision = dict(decision_basis=explanation.get('decision_basis'),
                            two_engines=record.get('two_engines'),
                            independent_tracks=explanation.get('independent_tracks'))
            proof = {**history, **certify_triad(record,source,history,origin,decision)}
            proof.update({k:saved_proof.get(k) for k in ('evaluated_at','gold_valid_until','platinum_valid_until')},
                         decision_origin=origin)
        else:
            proof = evaluate_selected(role,pick,record,source,saved_proof['evaluated_at'],meta['kickoff'],
                                      saved.get('sensitivity') or {},TRIAD_LIMITS,compatible(key,*held))
        if (proof.get('tier') != 'PLATINUM' or pick.get('study_only') or pick.get('observation_only')
                or pick.get('selected_qualification') != proof
                or record.get('selected_qualification') != proof):
            raise ValueError('Selected Platinum evidence mismatch; refusing publication')
        choice = {k:deepcopy(source.get(k)) for k in FIELDS if k != 'platinum'}
        choice.update(role=role,market_id=key,source_market_id=source['id'],
            probability=record['calibrated'],statistics=record.get('statistics'),
            statistical_pct=100*record['calibrated'],ev_pct=100*record['ev'],ev_low_pct=100*record['ev_low'] if record.get('ev_low') is not None else None,
            selected_qualification=deepcopy(proof),
            price_observation_evidence=deepcopy(source.get('price_observation_evidence')),
            audit_partitions=deepcopy(source.get('audit_partitions')),
            sensitivity_weights=deepcopy(source.get('sensitivity_weights')))
        if policy_id == EMPIRICAL_POLICY:
            choice['choice_explanation'] = deepcopy(pick['choice_explanation'])
        choices.append(choice)
    primary = choices[0]['source_market_id'] if choices else None
    signal = (saved.get('signals') or {}).get('platinum') or {}
    policy = matrix.get('platinum_policy') or {}
    if (primary != signal.get('source_market_id') or primary != policy.get('published_market_id')
            or primary and signal != saved['triad'][choices[0]['role']]):
        raise ValueError('Selected Platinum published choice mismatch; refusing publication')
    return dict(policy_id=policy_id,decision_at=at,kickoff=meta['kickoff'],
                statistics_captured_at=assessment.get('captured_at'),forecast_sha256=saved['sha256'],
                choice=choices[0] if choices else None,selected_choices=choices,
                legacy_flow_policy_id=policy.get('id'))


def save_snapshot(store,meta,snapshot,observed_at):
    digest = sha256(json.dumps(snapshot, sort_keys=True, allow_nan=False).encode()).hexdigest()
    fid = str(meta['fixture_id'])
    fixture = store.setdefault('fixtures', {}).setdefault(fid, {'fixture': deepcopy(meta),
        'date': stamp(meta['kickoff']).astimezone(ZoneInfo('Europe/Rome')).date().isoformat(), 'snapshots': []})
    if any(s['sha256'] == digest for s in fixture['snapshots']): return False
    snapshot.update(sha256=digest, observed_at=observed_at)
    fixture['snapshots'].append(snapshot)
    fixture['snapshots'].sort(key=lambda s: stamp(s['decision_at']))
    return True


def capture(store, match, observed_at):
    meta, assessment = match.get('fixture') or {}, match.get('multimarket') or {}
    matrix = assessment.get('matrix') or {}; policy = matrix.get('platinum_policy') or {}
    now, kickoff, decision = stamp(observed_at), stamp(meta.get('kickoff')), stamp(policy.get('evaluated_at'))
    if (assessment.get('model_id') != MODEL_ID or policy.get('id') not in (POLICY_ID,EMPIRICAL_POLICY)
            or not output_allowed(match) or not now or not kickoff or not decision
            or not decision <= now < kickoff or meta.get('result')
            or meta.get('status_short') not in ('NS', 'TBD')): return False
    if (matrix.get('v7') or {}).get('selected_badge_policy') in (SELECTED_POLICY_ID,EMPIRICAL_POLICY):
        return save_snapshot(store,meta,selected_snapshot(match,observed_at),observed_at)
    primary = policy.get('published_market_id', policy.get('best_market_id'))
    chosen = next((r for r in matrix.get('rows', []) if r['id'] == primary), None)
    if primary and (not chosen or not evaluate(chosen, policy['evaluated_at'])['eligible']
                    or chosen.get('platinum', {}).get('policy_id') != POLICY_ID
                    or chosen['platinum'].get('eligible') is not True
                    or ('published_market_id' not in policy and chosen['platinum'].get('rank') != 1)):
        raise ValueError('Platinum audit choice mismatch; refusing publication')
    snapshot = {'policy_id': POLICY_ID, 'decision_at': policy['evaluated_at'],
                'kickoff': meta['kickoff'], 'statistics_captured_at': assessment.get('captured_at'),
                'gold_best_market_id': matrix.get('opportunity_policy', {}).get('best_market_id'),
                'choice': {k: deepcopy(chosen.get(k)) for k in FIELDS} if chosen else None}
    return save_snapshot(store,meta,snapshot,observed_at)


def report(store, observed_at):
    groups = defaultdict(lambda: {'proposals': 0, 'settled': 0, 'won': 0, 'lost': 0,
                                  'pending': 0, 'odds_sum': 0., 'net_units': 0.})
    for fixture in store.get('fixtures', {}).values():
        snapshots = fixture.get('snapshots') or []
        if not snapshots: continue
        result = fixture.get('settlement', {}).get('result') or {}
        for horizon, snapshot in (('first', snapshots[0]), ('latest', snapshots[-1])):
            row = snapshot.get('choice')
            if not row: continue
            group = groups[(fixture['date'], snapshot['policy_id'], horizon)]
            group['proposals'] += 1
            outcome = settle_spec(row['spec'], result) if valid_result(result) else None
            if outcome is None: group['pending'] += 1; continue
            win, loss = outcome
            group['settled'] += 1; group['won'] += win == 1; group['lost'] += loss == 1
            group['odds_sum'] += row['odd']; group['net_units'] += win*(row['odd']-1)-loss
    rows = []
    for (date, policy, horizon), group in sorted(groups.items()):
        n = group['settled']; total = group.pop('odds_sum')
        rows.append({'date': date, 'policy_id': policy, 'snapshot': horizon, **group,
            'strike_rate_pct': round(100*group['won']/n, 4) if n else None,
            'mean_odd': round(total/n, 4) if n else None,
            'paper_roi_pct': round(100*group['net_units']/n, 4) if n else None})
    return {'policy_id': POLICY_ID, 'generated_at': observed_at, 'api_calls': 0,
        'snapshot_policy_ids': sorted({s['policy_id'] for f in store.get('fixtures',{}).values()
                                      for s in f.get('snapshots',[])}),
        'frozen_fixtures': len(store.get('fixtures', {})), 'groups': rows,
        'notes': ['One primary Platinum per fixture and horizon; first/latest are separate.',
                  'Selected-value and legacy-flow policy IDs identify separate cohorts; all selected Platinum contracts are preserved.',
                  'No retrospective classification. Gold remains a separate cohort; overlaps must not be added.',
                  'Frozen before publication; this is not a record of executed bets.',
                  'Returns use 90-minute/half-time results and one hypothetical unit at the saved bookmaker price.',
                  'Missing results remain pending. High odds and quote flows do not establish calibrated confidence.']}


def main(root, observed_at):
    root = Path(root); path = root/'data/arab_quote_platinum_audit.json'
    store = read_store(path, {'schema_version': 1, 'policy_id': POLICY_ID, 'fixtures': {}})
    if store.get('schema_version') != 1 or store.get('policy_id') not in (POLICY_ID, LEGACY_POLICY_ID):
        raise ValueError('Platinum audit identity mismatch')
    # Advance the ledger's active policy without rewriting frozen v1 choices.
    # Each snapshot retains its policy ID, so reports keep the cohorts separate.
    store['policy_id'] = POLICY_ID
    settle_saved_archives(store, root, observed_at)
    added, seen = 0, set()
    for day_path in sorted((root/'data').glob('arab_quote_day[1-5].json')):
        for match in read_store(day_path, {}).get('matches', []):
            fid = str((match.get('fixture') or {}).get('fixture_id'))
            if fid in seen: continue
            seen.add(fid)
            added += capture(store, match, observed_at)
            attach_result(store, fid, match.get('fixture', {}).get('result'), observed_at, day_path.name)
    store['updated_at'] = observed_at
    summary = report(store, observed_at)
    write_store(path, store)
    write_store(root/'data/arab_quote_platinum_report.json', summary)
    print('PLATINUM_AUDIT_SUMMARY='+json.dumps({**summary, 'snapshots_added': added}, separators=(',', ':')), flush=True)
    return summary
