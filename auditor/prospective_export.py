"""Compact prospective audit export from frozen V7 publication snapshots.

This exporter reads validated prematch publications and never rewrites them.
"""
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from gold_half_study import summarize_half
from triad_studies import session_studies, session_summaries, settlement, studies, summaries
from v7_ranked import POLICY as RANKED_POLICY

from audit_storage import atomic_bytes
from candidate_evidence import movement_fields, observation_flags
from v7_archive import valid_snapshot
from v7_decision import TRIAD_MARKETS, compatible
from v7_probability import finite, VERSION


REASON_CODES = ('prezzo_assente', 'paletto', 'veto_scenario',
                'incompatibilita_slot', 'ranking_finale')


def _stamp(value):
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return parsed if parsed.tzinfo else None
    except (TypeError, ValueError):
        return None


def _records(ledger):
    if hasattr(ledger, 'records'):
        return ledger.records()
    return iter(ledger)


def _published(ledger, day, result_fixtures=None, kickoff_exclusions=None):
    latest = {}
    for collection, key, record in _records(ledger):
        if collection != 'analysis_updates' or record.get('publication_snapshot') is not True:
            continue
        if record.get('retrospective'):
            continue
        fixture = record.get('fixture') or {}
        matrix = (record.get('multimarket') or {}).get('matrix') or {}
        snapshot = matrix.get('v7') or {}
        fid = str(fixture.get('fixture_id') or snapshot.get('fixture_id') or '')
        kickoff = _stamp(snapshot.get('kickoff') or fixture.get('kickoff'))
        published_at = _stamp(record.get('captured_at'))
        if not fid or not kickoff or kickoff.astimezone(ZoneInfo('Europe/Rome')).date().isoformat() != str(day) or not published_at:
            continue
        if not valid_snapshot(snapshot, fixture, record.get('captured_at')):
            continue
        archive = (result_fixtures or {}).get(fid) or {}
        result = archive.get('result') or {}
        actual = _stamp(result.get('provider_kickoff'))
        if result.get('status') == 'PST':
            actual = _stamp(result.get('rescheduled_to')) or actual
        reason = ('different_official_kickoff' if actual and actual != kickoff else
                  'unresolved_kickoff_conflict' if not actual and archive.get('kickoff_conflict') else None)
        if reason:
            if kickoff_exclusions is not None:
                kickoff_exclusions.add((fid, kickoff.isoformat(), reason))
            continue
        order = (published_at, _stamp(snapshot.get('captured_at')) or published_at)
        if fid not in latest or order > latest[fid][0]:
            latest[fid] = (order, record, snapshot)
    return {fid: value[1:] for fid, value in sorted(latest.items())}


def _quote(row, captured_at):
    source = row.get('quote') if isinstance(row.get('quote'), dict) else {}
    bookmaker = source.get('bookmaker') or row.get('bookmaker')
    bookmaker_id = source.get('bookmaker_id') or row.get('bookmaker_id')
    first_book = source.get('first_bookmaker_id') or row.get('first_bookmaker_id') or bookmaker_id
    last_book = source.get('last_bookmaker_id') or row.get('last_bookmaker_id') or bookmaker_id
    contract = (source.get('contract_id') or source.get('bet_id') or source.get('provider_market_id')
                or source.get('market_id') or row.get('contract_id') or row.get('bet_id')
                or row.get('provider_market_id') or row.get('market_id') or row.get('source_market_id'))
    first_contract = source.get('first_contract_id') or row.get('first_contract_id') or contract
    last_contract = source.get('last_contract_id') or row.get('last_contract_id') or contract
    opening = source.get('first_odd')
    if opening is None:
        opening = row.get('first_odd', row.get('opening_odd'))
    opening_at = source.get('first_observed_at') or row.get('first_observed_at') or row.get('opening_at')
    last = source.get('odd')
    if last is None:
        last = row.get('odd', row.get('last_odd'))
    last_at = source.get('quote_observed_at') or row.get('quote_observed_at') or row.get('last_at')
    if not finite(opening) or opening <= 1:
        opening = None
    if not finite(last) or last <= 1:
        last = None
    first_at, last_time, captured = _stamp(opening_at), _stamp(last_at), _stamp(captured_at)
    homologous = bool(opening is not None and last is not None and first_at and last_time
                     and first_at < last_time and first_book is not None and last_book is not None
                     and str(first_book) == str(last_book) and first_contract is not None
                     and last_contract is not None and str(first_contract) == str(last_contract))
    if homologous:
        state = 'verified_homologous'
    elif opening is None and last is not None:
        state = 'missing_first_homologous_quote'
    elif last is None:
        state = 'missing_second_homologous_quote'
    elif not first_at or not last_time or first_at == last_time:
        state = 'single_observation'
    elif first_book is None or last_book is None:
        state = 'missing_bookmaker_identity'
    else:
        state = 'different_contract_or_bookmaker'
    age = None
    verified = _stamp(source.get('quote_verified_at')) if 'quote_verified_at' in source else last_time
    if captured and verified and verified <= captured:
        age = int((captured - verified).total_seconds() // 60)
    return {
        'bookmaker': bookmaker, 'bookmaker_id': bookmaker_id,
        'contract_id': contract, 'opening_odd': opening, 'opening_at': opening_at,
        'opening_observation_type': 'first_observed_not_bookmaker_opening' if opening is not None else None,
        'official_opening_odd': source.get('opening_odd'),
        'last_odd': last, 'last_at': last_at, 'quote_age_minutes': age,
        'verified_at': verified.isoformat() if verified else None, 'changed_at': source.get('quote_changed_at'),
        'attempted_at': source.get('quote_attempted_at'), 'confirmation': source.get('confirmation'),
        'confirmation_status': state, 'second_homologous_quote_missing': not homologous,
    }


# Recording-only quote windows (minutes before kickoff, tolerance minutes).
QUOTE_WINDOWS = ((-120, 25), (-60, 20), (-15, 12))


def _quote_windows(quote, kickoff):
    """Derive -120/-60/-15 quote photos from observations already collected.

    This is a pure derivation from the first/last observations the Fast /
    maintenance scans already gathered: zero extra provider calls in this
    phase.  An active recording-only pass that *takes* the photos near
    kickoff is a separate phase 2 and is deliberately not implemented here.
    A window with no observation inside its tolerance records explicit
    nulls plus ``no_observation_in_window`` instead of a carried price.
    """
    kickoff_at = _stamp(kickoff)
    observations = []
    for source, odd, at in (('first', quote.get('opening_odd'), quote.get('opening_at')),
                            ('last', quote.get('last_odd'), quote.get('last_at'))):
        observed = _stamp(at)
        if kickoff_at and observed and finite(odd) and odd > 1:
            observations.append((source, odd, at, (kickoff_at - observed).total_seconds() / 60))
    windows = []
    for window, tolerance in QUOTE_WINDOWS:
        target = -window
        inside = [item for item in observations if abs(item[3] - target) <= tolerance]
        if not inside:
            windows.append({'window': window, 'tolerance_minutes': tolerance,
                            'observed_at': None, 'minutes_to_kickoff': None,
                            'odd': None, 'source': None,
                            'reason': 'no_observation_in_window'})
            continue
        # Closest to the window centre; on a tie prefer the last observation.
        source, odd, at, minutes = min(
            inside, key=lambda item: (abs(item[3] - target), item[0] != 'last'))
        windows.append({'window': window, 'tolerance_minutes': tolerance,
                        'observed_at': at, 'minutes_to_kickoff': round(minutes, 3),
                        'odd': odd, 'source': source, 'reason': None})
    return windows


_H2H_INPUT_FIELDS = ('fixture_id', 'kickoff', 'home_id', 'away_id',
                     'total_ft', 'total_ht', 'halftime_available')


def _h2h_isolated(source_record):
    """Copy the isolated-H2H evidence from the multimarket assessment.

    Recording only, no recomputation: ``h2h`` counters/effects, the compact
    ``inputs.h2h`` matches actually used, and each base market's already
    computed ``probabilities.without_h2h``.  When the assessment does not
    carry them the block declares itself unavailable instead of guessing.
    """
    assessment = source_record.get('multimarket') or {}
    if not isinstance(assessment, dict):
        assessment = {}
    h2h = assessment.get('h2h') if isinstance(assessment.get('h2h'), dict) else None
    inputs = assessment.get('inputs') if isinstance(assessment.get('inputs'), dict) else {}
    inputs_h2h = inputs.get('h2h') if isinstance(inputs.get('h2h'), list) else None
    without = []
    for row in assessment.get('markets') or []:
        if not isinstance(row, dict):
            continue
        probabilities = row.get('probabilities') if isinstance(row.get('probabilities'), dict) else {}
        if 'without_h2h' in probabilities:
            value = probabilities.get('without_h2h')
            without.append({'market': row.get('market'), 'selection': row.get('selection'),
                            'without_h2h': value if finite(value) else None})
    if h2h is None and inputs_h2h is None and not without:
        return {'available': False, 'reason': 'h2h_assessment_unavailable',
                'h2h': None, 'inputs_h2h': None, 'probabilities_without_h2h': None}
    return {
        'available': True, 'reason': None,
        'h2h': ({'used': h2h.get('used'),
                 'overlapping_excluded': h2h.get('overlapping_excluded'),
                 'effects': h2h.get('effects')} if h2h is not None else None),
        'inputs_h2h': ([{field: match[field] for field in _H2H_INPUT_FIELDS if field in match}
                        for match in inputs_h2h if isinstance(match, dict)]
                       if inputs_h2h is not None else None),
        'probabilities_without_h2h': without or None,
    }


def _reason(row, market_id, selected, other_selected):
    if selected == market_id:
        return None
    quote = _quote(row, row.get('quote', {}).get('quote_observed_at')
                   if isinstance(row.get('quote'), dict) else None)
    if (row.get('odd') is None or quote['last_odd'] is None or row.get('quote_executable') is False
            or (row.get('quote') or {}).get('quote_executable') is False):
        return 'prezzo_assente'
    exclusions = []
    for field in ('edge_exclusions', 'policy_exclusions', 'platinum_exclusions'):
        value = row.get(field)
        if isinstance(value, (list, tuple, set)):
            exclusions.extend(str(item) for item in value)
        elif value:
            exclusions.append(str(value))
    scenario = row.get('opposite_conflict_flag') is True or any(
        any(word in reason.casefold() for word in ('scenario', 'veto', 'opposite_conflict', 'incompatib'))
        for reason in exclusions)
    if scenario:
        return 'veto_scenario'
    if exclusions:
        return 'paletto'
    if other_selected:
        try:
            if not compatible(market_id, *other_selected):
                return 'incompatibilita_slot'
        except (TypeError, ValueError, KeyError):
            return 'incompatibilita_slot'
    return 'ranking_finale'


def _policy(snapshot, pick, row):
    explanation = (pick or {}).get('choice_explanation') or row.get('choice_explanation') or {}
    explanation = explanation if isinstance(explanation, dict) else {}
    selection_policy = (pick or {}).get('selection_policy') or {}
    selection_policy = selection_policy if isinstance(selection_policy, dict) else {}
    return (explanation.get('policy_id') or selection_policy.get('id')
            or snapshot.get('decision_quality_policy') or snapshot.get('selected_badge_policy')
            or 'policy_non_serializzata')


def segment(snapshot, key, role):
    row = (snapshot.get('markets') or {}).get(key) or {}
    track = (row.get('triad_rank') or {}).get(role) or {}
    period = json.loads(key).get('period') if key else None
    sides = (snapshot.get('unused_field_signals') or {}).get('ht' if period == 'sh' else period) or {}
    samples = [(sides.get(s) or {}).get('sample') for s in ('home','away')]
    age = (row.get('quote') or {}).get('quote_age_minutes')
    return {'market': track.get('market'), 'field': snapshot.get('statistics_basis'),
            'sample': min(samples) if all(finite(v) for v in samples) else None,
            'quote_age': ('0-60' if age <= 60 else '61-240' if age <= 240 else '241+') if finite(age) else None}


def build_records(ledger, v7_archive, day, commit_sha=None, *, kickoff_exclusions=None):
    """Return one row per (fixture_id, role) from the latest validated publication."""
    result_fixtures = (v7_archive or {}).get('fixtures') or {}
    exports = []
    for fid, (source_record, snapshot) in _published(ledger, day, result_fixtures, kickoff_exclusions).items():
        fixture = source_record.get('fixture') or {}
        result = (result_fixtures.get(fid) or {}).get('result') or {}
        triad = snapshot.get('triad') or {}
        selected_ids = {role: (pick or {}).get('market_id') for role, pick in triad.items()}
        analysis = studies(snapshot, result)
        session_evidence = session_studies(snapshot, result)
        market_rows = snapshot.get('markets') or {}
        ordered = snapshot.get('ranked_policy') == RANKED_POLICY
        for role, legacy in TRIAD_MARKETS.items():
            universe = ({key for key, row in market_rows.items() if role in (row.get('triad_evaluation') or {})}
                        if ordered else legacy & market_rows.keys())
            if selected_ids.get(role) in market_rows:
                universe = set(universe) | {selected_ids[role]}
            selected = selected_ids.get(role)
            other_selected = [market for other_role, market in selected_ids.items()
                              if other_role != role and market]
            candidates = []
            for market_id in sorted(universe):
                row = market_rows.get(market_id) or {}
                quote = _quote(row, snapshot.get('captured_at'))
                odd = row.get('odd') if finite(row.get('odd')) and row.get('odd') > 1 else None
                p = row.get('calibrated')
                fair = row.get('fair')
                features = row.get('features') or {}
                ev = row.get('ev')
                ev_pct = 100 * ev if finite(ev) else row.get('ev_pct')
                candidates.append({
                    'market_id': market_id, 'label': row.get('label'),
                    'selected': market_id == selected,
                    'exclusion_reason': (None if market_id == selected else (row.get('triad_evaluation') or {}).get(role)
                                         or _reason(row, market_id, selected, other_selected)),
                    'documented_rejection': ordered and (row.get('triad_evaluation') or {}).get(role)
                                            not in (None, 'pubblicata', 'alternativa', 'prodotto_escluso', 'fuori_fascia',
                                                    'probabilita_assente', 'prezzo_assente'),
                    'outcome': settlement({'market_id': market_id, 'odd': odd}, result),
                    'rank_input': (row.get('triad_rank') or {}).get(role),
                    'two_engines': ((row.get('triad_rank') or {}).get(role) or {}).get('two_engines'),
                    'P_v7': p if finite(p) else None, 'P_fair': fair if finite(fair) else None,
                    'P_campo': row.get('statistics') if finite(row.get('statistics')) else None,
                    'P_raw': row.get('raw') if finite(row.get('raw')) else None,
                    'P_corrected': row.get('corrected') if finite(row.get('corrected')) else None,
                    'ev_campo_pct': (100 * (row['statistics'] * odd - 1)
                                     if odd and finite(row.get('statistics')) else None),
                    'lambda_profile': row.get('lambda_profile'),
                    'break_even_pct': 100 / odd if odd else None,
                    'ev_pct': ev_pct if finite(ev_pct) else None,
                    'margin_pct': features.get('margin_pct') if finite(features.get('margin_pct')) else None,
                    'oci': features.get('oci') if finite(features.get('oci')) else None,
                    'oci_state': features.get('oci_state'), 'quote': quote,
                    # Recording-only evidence: flags/movement/windows describe
                    # the candidate; they never change selection or ranking.
                    'observation_flags': observation_flags(features),
                    'movement': movement_fields(features),
                    'quote_windows': _quote_windows(quote, snapshot.get('kickoff')),
                    'exclusion_evidence': {
                        'edge_exclusions': row.get('edge_exclusions') or [],
                        'policy_exclusions': row.get('policy_exclusions') or [],
                        'opposite_conflict_flag': row.get('opposite_conflict_flag') is True,
                    },
                })
            comparable = sum(1 for candidate in candidates
                            if candidate['P_v7'] is not None and candidate['quote']['last_odd'] is not None)
            pick = triad.get(role) or {}
            policy_id = _policy(snapshot, pick, market_rows.get(selected) or {})
            exports.append({
                'schema_version': 1, 'date': str(day), 'fixture_id': fid, 'role': role,
                'fixture': {
                    'home': fixture.get('home'), 'away': fixture.get('away'),
                    'league': fixture.get('league'), 'kickoff': snapshot.get('kickoff'),
                    'captured_at': snapshot.get('captured_at'), 'forecast_sha256': snapshot.get('sha256'),
                },
                'selection': {'market_id': selected, 'tier': pick.get('tier'),
                              'no_bet_reason': pick.get('no_bet_reason'), 'policy_id': policy_id},
                'candidate_count': len(candidates), 'comparable_count': comparable,
                'fixture_updated_at': fixture.get('fixture_updated_at'), 'scan_attempted_at': fixture.get('scan_attempted_at'),
                'preserved_reason': fixture.get('preserved_reason'), 'publication_at': source_record.get('captured_at'),
                'studies': analysis[role], 'session': session_evidence, 'unused_field_signals': snapshot.get('unused_field_signals'),
                'field_signal_at': snapshot.get('statistics_at'), 'field_signal_source': snapshot.get('statistics_basis'),
                'home_price_group': snapshot.get('home_price_group'), 'replacement': pick.get('replacement'),
                'segment': segment(snapshot, selected, role),
                'campo': {
                    'rates': snapshot.get('statistics'), 'raw_rates': snapshot.get('raw_rates'),
                    'market_projection': snapshot.get('market_projection'),
                    'weight': snapshot.get('weight') if finite(snapshot.get('weight')) else None,
                    'statistics_basis': snapshot.get('statistics_basis'),
                    'statistics_basis_reason': snapshot.get('statistics_basis_reason'),
                    'statistics_at': snapshot.get('statistics_at'),
                },
                'candidates': candidates,
                'h2h_isolated': _h2h_isolated(source_record),
                'outcome': {
                    'status': result.get('status'),
                    'pt': {'home': result.get('home_ht'), 'away': result.get('away_ht'),
                           'available': all(type(result.get(k)) is int for k in ('home_ht', 'away_ht'))},
                    'ft': {'home': result.get('home_ft'), 'away': result.get('away_ft'),
                           'available': all(type(result.get(k)) is int for k in ('home_ft', 'away_ft'))},
                },
                'commit_sha': snapshot.get('commit_sha') or source_record.get('commit_sha') or commit_sha,
                'commit_sha_source': ('forecast_snapshot' if snapshot.get('commit_sha')
                                      else 'publication_record' if source_record.get('commit_sha')
                                      else 'audit_run'),
                'audit_run_commit_sha': commit_sha or os.getenv('GITHUB_SHA'),
                'forecast_commit_sha': snapshot.get('commit_sha') or source_record.get('commit_sha'),
                'config_sha256': (snapshot.get('measurement') or {}).get('config_sha256'),
                'policy_id': policy_id, 'model_version': snapshot.get('version') or VERSION,
            })
    unique = {}
    for item in exports:
        unique[(item['fixture_id'], item['role'])] = item
    return [unique[key] for key in sorted(unique)]


def write_prospective_export(root, day, ledger, v7_archive, commit_sha=None):
    exclusions = set()
    rows = build_records(ledger, v7_archive, day, commit_sha or os.getenv('GITHUB_SHA'), kickoff_exclusions=exclusions)
    path = Path(root) / f'auditarchive/prematch_{day}_prospective.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = ''.join(json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(',', ':')) + '\n'
                  for row in rows).encode('utf-8')
    atomic_bytes(path, raw)
    return {
        'schema_version': 1, 'path': path.relative_to(root).as_posix(),
        'sha256': hashlib.sha256(raw).hexdigest(), 'row_count': len(rows),
        'dedupe_key': ['fixture_id', 'role'], 'studies': summaries(rows),
        'session_studies': session_summaries(rows),
        'excluded_kickoffs': [{'fixture_id':fid,'scheduled_kickoff':ko,'reason':reason} for fid,ko,reason in sorted(exclusions)],
        'prospective_policy': RANKED_POLICY, 'first_half_study': summarize_half(rows, day),
        'snapshot_policy': 'latest_validated_publication_snapshot_before_kickoff',
        'commit_sha': commit_sha or os.getenv('GITHUB_SHA'),
        'policy_ids': sorted({row['policy_id'] for row in rows}),
    }
