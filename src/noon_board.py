"""Recording-only noon board: an immutable 12:00 snapshot of the Gold board.

Built purely from the day dicts a Fast publication already produced.  It
records, per fixture and Triad role, the official pick (or NO_BET + reason),
the published alternatives and every evaluated candidate with its exclusion
reason and price/probability/movement evidence, so the midday board can be
studied later exactly as it stood.  Nothing here feeds selection: no V7
weight, Triad threshold, tier criterion, market or choice rule reads it,
and the Gold presentation is untouched.

The board is written once per Rome date under
``state/boards/noon-v1/YYYY-MM-DD.json`` with ``IfNoneMatch='*'``; a
conflict reads the existing object back and logs it, never overwriting.
"""
from copy import deepcopy
from datetime import datetime
import hashlib
import json
import math
from zoneinfo import ZoneInfo

from candidate_evidence import movement_fields, observation_flags

ROME = ZoneInfo('Europe/Rome')
ROLES = ('most_probable', 'recommended_alternative', 'high_odds_shot')
KEY_PREFIX = 'state/boards/noon-v1'


def _number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def _stamp(value):
    if isinstance(value, datetime):
        return value if value.tzinfo else None
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo else None


def _iso(value):
    stamp = _stamp(value)
    return stamp.isoformat() if stamp else (str(value) if value is not None else None)


def _candidate(market_id, row, role, selected_id):
    row = row if isinstance(row, dict) else {}
    features = row.get('features') if isinstance(row.get('features'), dict) else {}
    quote = row.get('quote') if isinstance(row.get('quote'), dict) else {}
    evaluation = row.get('triad_evaluation') if isinstance(row.get('triad_evaluation'), dict) else {}
    movement = movement_fields(features)
    return {
        'market_id': market_id,
        'label': row.get('label'),
        'selected': market_id == selected_id,
        # Verbatim Triad evaluation; the official pick has no exclusion.
        'exclusion_reason': None if market_id == selected_id else evaluation.get(role),
        'odd': _number(row.get('odd')),
        'bookmaker': quote.get('bookmaker') or row.get('bookmaker'),
        'bookmaker_id': quote.get('bookmaker_id') or row.get('bookmaker_id'),
        'P_campo': _number(row.get('statistics')),
        'P_fair': _number(row.get('fair')),
        'P_v7': _number(row.get('calibrated')),
        'ev': _number(row.get('ev')),
        'ev_pct': (100 * row['ev'] if _number(row.get('ev')) is not None
                   else _number(row.get('ev_pct'))),
        'margin_pct': _number(features.get('margin_pct')),
        'oci': _number(features.get('oci')),
        'oci_state': features.get('oci_state'),
        'delta_pct': movement['delta_pct'],
        'net_delta_pct': movement['net_delta_pct'],
        'opening_delta_pct': movement['opening_delta_pct'],
        'movement': movement,
        'observation_flags': observation_flags(features),
        'two_engines': ((row.get('triad_rank') or {}).get(role) or {}).get('two_engines')
                       if isinstance(row.get('triad_rank'), dict) else None,
    }


def _pick_summary(pick, markets, role, selected_id):
    """Official/alternative summary: pick identity merged with candidate evidence."""
    if not isinstance(pick, dict) or not pick.get('market_id'):
        return None
    market_id = pick['market_id']
    summary = _candidate(market_id, markets.get(market_id) or {}, role, selected_id)
    summary.update({
        'label': pick.get('label') or summary['label'],
        'tier': pick.get('tier'),
        'odd': _number(pick.get('odd')) if _number(pick.get('odd')) is not None else summary['odd'],
        'P_v7': (_number(pick.get('probability')) if _number(pick.get('probability')) is not None
                 else summary['P_v7']),
        'ev': _number(pick.get('ev')) if _number(pick.get('ev')) is not None else summary['ev'],
    })
    return summary


def _role_board(role, pick, markets):
    pick = pick if isinstance(pick, dict) else None
    selected_id = pick.get('market_id') if pick else None
    official = _pick_summary(pick, markets, role, selected_id)
    raw_alternatives = (pick.get('alternatives') or []) if pick else []
    alternatives = [summary for summary in
                    (_pick_summary(alt, markets, role, selected_id)
                     for alt in raw_alternatives)
                    if summary is not None]
    evaluated = {market_id for market_id, row in markets.items()
                 if isinstance(row, dict)
                 and role in (row.get('triad_evaluation') or {})}
    has_evaluation = any(isinstance(row, dict) and row.get('triad_evaluation')
                         for row in markets.values())
    # Legacy snapshots without any triad_evaluation: record every market row.
    universe = evaluated if has_evaluation else set(markets)
    if selected_id in markets:
        universe = universe | {selected_id}
    universe |= {alt['market_id'] for alt in alternatives if alt['market_id'] in markets}
    candidates = [_candidate(market_id, markets.get(market_id) or {}, role, selected_id)
                  for market_id in sorted(universe, key=str)]
    if official is None:
        reason = None
        if pick:
            reason = pick.get('no_bet_reason') or pick.get('motivation') or pick.get('label')
        return {'status': 'NO_BET', 'official': None, 'no_bet_reason': reason,
                'alternatives': alternatives, 'candidates': candidates}
    return {'status': 'OFFICIAL', 'official': official, 'no_bet_reason': None,
            'alternatives': alternatives, 'candidates': candidates}


def _fixture_board(match):
    match = match if isinstance(match, dict) else {}
    fixture = match.get('fixture') if isinstance(match.get('fixture'), dict) else {}
    snapshot = (((match.get('multimarket') or {}).get('matrix') or {}).get('v7')
                if isinstance(match.get('multimarket'), dict) else None) or {}
    triad = snapshot.get('triad') if isinstance(snapshot.get('triad'), dict) else {}
    markets = snapshot.get('markets') if isinstance(snapshot.get('markets'), dict) else {}
    roles = [role for role in ROLES if role in triad] + \
            [role for role in triad if role not in ROLES]
    if not roles:
        roles = list(ROLES)
    decision_paths = snapshot.get('decision_paths') if isinstance(snapshot.get('decision_paths'), dict) else {}
    interceptor = decision_paths.get('interceptor') or snapshot.get('interceptor')
    session = decision_paths.get('session') or snapshot.get('session')
    return {
        'fixture_id': (str(fixture['fixture_id']) if fixture.get('fixture_id') is not None
                       else snapshot.get('fixture_id')),
        'home': fixture.get('home'), 'away': fixture.get('away'),
        'league': fixture.get('league'),
        'kickoff': snapshot.get('kickoff') or fixture.get('kickoff'),
        'forecast_sha256': snapshot.get('sha256'),
        'roles': {role: _role_board(role, triad.get(role), markets) for role in roles},
        # Weekend shadow measurement: chosen vs alternatives vs NO BET,
        # with market/proofs/families exactly as judged at noon.
        'interceptor': deepcopy(interceptor) if isinstance(interceptor, dict) else None,
        # Sessione giornaliera: selections/alternatives/discarded exactly
        # as judged at noon, for prospective measurement of the new policy.
        'session': deepcopy(session) if isinstance(session, dict) else None,
        # Display/audit evidence: trimmed observed means, drought and peak.
        'means': deepcopy(snapshot.get('means')) if isinstance(snapshot.get('means'), dict) else None,
    }


def build_board(days, slot_at, generated_at, commit_sha, *,
                shortlists=None, reserves=None, shadow=None):
    """Pure builder: Gold day dicts -> noon board dict with sha256 fingerprint.

    ``days`` are the active Gold day dicts (matches with fixture +
    multimarket.matrix.v7 triad/markets).  Optional studio sections
    (shortlists/reserves/shadow) are copied verbatim only when supplied.
    The fingerprint covers the canonical JSON of the board without the
    fingerprint field itself.
    """
    slot = _stamp(slot_at)
    board_days = []
    counts = {'days': 0, 'fixtures': 0, 'official': 0, 'no_bet': 0, 'candidates': 0,
              'interceptor': {'forte': 0, 'intercettata': 0, 'osservata': 0,
                              'no_bet': 0, 'alternatives': 0, 'missing': 0, 'policies': {}},
              'session': {'PLATINUM': 0, 'GOLD': 0, 'BLU': 0, 'NO_BET': 0,
                          'selections': 0, 'gold_selections': 0,
                          'platinum_selections': 0, 'blu_selections': 0,
                          'alternatives': 0, 'studio_alternatives': 0,
                          'osservazione_alternatives': 0,
                          # Shadow evidence 21/12/2026, recording only.
                          'shadow_a_selections': 0, 'shadow_a_differs': 0,
                          'shadow_b_fixtures': 0,
                          'shadow_b_visible_alternative': 0,
                          # Old rule in shadow (22/12 B): price+movement
                          # promoted; counted here, never shown Gold.
                          'shadow_old_gold_selections': 0,
                          'shadow_old_platinum_selections': 0,
                          'shadow_old_blu_selections': 0,
                          'shadow_old_gold_alternatives': 0,
                          'shadow_old_platinum_alternatives': 0,
                          'shadow_old_differs': 0,
                          # Shadow arms 27/12/2026, recording only.
                          'shadow_arms': {},
                          # Visible-rule guards: combo main only as sole
                          # sensible quote; Gold needs a true relation.
                          'combo_05_main_selections': 0,
                          'gold_without_true_relation': 0,
                          'shadow_versions': {},
                          'tags': {'prezzo_movimento': 0, 'pt_volatilita': 0},
                          'favorita_vulnerabile_fixtures': 0,
                          'missing': 0, 'policies': {}, 'markets': {}}}
    for day in days or []:
        day = day if isinstance(day, dict) else {}
        fixtures = [_fixture_board(match) for match in day.get('matches') or []]
        counts['days'] += 1
        counts['fixtures'] += len(fixtures)
        for fixture in fixtures:
            for role in fixture['roles'].values():
                counts['official' if role['status'] == 'OFFICIAL' else 'no_bet'] += 1
                counts['candidates'] += len(role['candidates'])
            interceptor = fixture.get('interceptor')
            if isinstance(interceptor, dict):
                level = interceptor.get('level')
                if level in counts['interceptor']:
                    counts['interceptor'][level] += 1
                counts['interceptor']['alternatives'] += len(interceptor.get('alternatives') or [])
                policy = interceptor.get('policy')
                if isinstance(policy, str) and policy:
                    policies = counts['interceptor']['policies']
                    policies[policy] = policies.get(policy, 0) + 1
            else:
                counts['interceptor']['missing'] += 1
            session = fixture.get('session')
            if isinstance(session, dict):
                level = session.get('level')
                if level in counts['session']:
                    counts['session'][level] += 1
                for selection in session.get('selections') or []:
                    counts['session']['selections'] += 1
                    tier = selection.get('level')
                    if tier == 'PLATINUM':
                        counts['session']['platinum_selections'] += 1
                    elif tier == 'GOLD':
                        counts['session']['gold_selections'] += 1
                    elif tier == 'BLU':
                        counts['session']['blu_selections'] += 1
                    label = selection.get('label')
                    if isinstance(label, str) and label:
                        markets = counts['session']['markets']
                        markets[label] = markets.get(label, 0) + 1
                counts['session']['alternatives'] += len(session.get('alternatives') or [])
                for alternative in session.get('alternatives') or []:
                    if isinstance(alternative, dict):
                        if alternative.get('level') == 'STUDIO':
                            counts['session']['studio_alternatives'] += 1
                        elif alternative.get('level') == 'OSSERVAZIONE':
                            counts['session']['osservazione_alternatives'] += 1
                policy = session.get('policy')
                if isinstance(policy, str) and policy:
                    policies = counts['session']['policies']
                    policies[policy] = policies.get(policy, 0) + 1
                # Shadow/tag evidence counts: recording only, they never
                # change a visible level or selection above.
                shadow = session.get('shadow') if isinstance(
                    session.get('shadow'), dict) else {}
                version = shadow.get('version')
                if isinstance(version, str) and version:
                    versions = counts['session']['shadow_versions']
                    versions[version] = versions.get(version, 0) + 1
                shadow_a = shadow.get('shadow_a') or {}
                counts['session']['shadow_a_selections'] += len(
                    shadow_a.get('selections') or [])
                counts['session']['shadow_a_differs'] += bool(
                    shadow_a.get('differs_from_visible'))
                shadow_old = shadow.get('shadow_old') or {}
                for entry in shadow_old.get('selections') or []:
                    if isinstance(entry, dict):
                        key = ('shadow_old_' + str(entry.get('level', '')).lower()
                               + '_selections')
                        if key in counts['session']:
                            counts['session'][key] += 1
                for entry in shadow_old.get('alternatives') or []:
                    if isinstance(entry, dict):
                        key = ('shadow_old_' + str(entry.get('level', '')).lower()
                               + '_alternatives')
                        if key in counts['session']:
                            counts['session'][key] += 1
                shadow_b = shadow.get('shadow_b') or {}
                if isinstance(shadow_b.get('selection'), dict):
                    counts['session']['shadow_b_fixtures'] += 1
                    counts['session']['shadow_b_visible_alternative'] += (
                        shadow_b.get('visible_slot') == 'alternative')
                counts['session']['shadow_old_differs'] += bool(
                    shadow_old.get('differs_from_visible'))
                for arm in shadow.get('arms') or []:
                    if (isinstance(arm, dict) and arm.get('arm')
                            and isinstance(arm.get('selection'), dict)):
                        arms = counts['session']['shadow_arms']
                        arms[arm['arm']] = arms.get(arm['arm'], 0) + 1
                for selection in session.get('selections') or []:
                    if not isinstance(selection, dict):
                        continue
                    market_key = str(selection.get('market_id') or '').replace(' ', '')
                    if 'Over 0,5 PT + Over 0,5 ST' in str(
                            selection.get('label') or '') or (
                            'halves_total' in market_key
                            and '"line":0.5' in market_key
                            and '"extra":0.5' in market_key):
                        counts['session']['combo_05_main_selections'] += 1
                    if (selection.get('level') in ('GOLD', 'PLATINUM')
                            and not selection.get('relations')):
                        counts['session']['gold_without_true_relation'] += 1
                visible = [e for e in (session.get('selections') or [])
                           + (session.get('alternatives') or [])
                           if isinstance(e, dict)]
                for entry in visible:
                    for tag in entry.get('tags') or []:
                        if tag in counts['session']['tags']:
                            counts['session']['tags'][tag] += 1
                # Favorita vulnerabile counts unique fixtures, not the
                # correlated slots of one match.
                counts['session']['favorita_vulnerabile_fixtures'] += any(
                    'favorita_vulnerabile' in (e.get('relations') or [])
                    for e in visible)
            else:
                counts['session']['missing'] += 1
        board_days.append({'date': day.get('date'), 'fixtures': fixtures})
    board = {
        'schema_version': 1,
        'kind': 'noon_board_v1',
        'date': slot.astimezone(ROME).date().isoformat() if slot else None,
        'slot_at': _iso(slot_at),
        'generated_at': _iso(generated_at),
        'commit_sha': commit_sha,
        'days': board_days,
        'counts': counts,
    }
    studio = {}
    if shortlists is not None:
        studio['shortlists'] = deepcopy(shortlists)
    if reserves is not None:
        studio['reserves'] = deepcopy(reserves)
    if shadow is not None:
        studio['shadow'] = deepcopy(shadow)
    if studio:
        board['studio'] = studio
    board['fingerprint'] = fingerprint(board)
    return board


def fingerprint(board):
    payload = {key: value for key, value in board.items() if key != 'fingerprint'}
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                     separators=(',', ':'), allow_nan=False).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()


def gate_reason(env):
    """None when the noon board may be written, else the blocking reason.

    Only the ordinary Fast scope at the explicit 12:00 Europe/Rome slot,
    from a scheduled run or a manual dispatch carrying that slot; never
    from a push.
    """
    env = env or {}
    if env.get('FAST_SCOPE') != 'ordinary':
        return 'fast_scope_not_ordinary'
    event = env.get('EVENT_NAME')
    if event == 'push':
        return 'push_event'
    if event not in ('schedule', 'workflow_dispatch'):
        return 'event_not_schedule_or_dispatch'
    slot = _stamp(env.get('FAST_SLOT'))
    if slot is None:
        return 'fast_slot_missing_or_invalid'
    local = slot.astimezone(ROME)
    if (local.hour, local.minute, local.second) != (12, 0, 0):
        return 'fast_slot_not_noon_rome'
    return None


def should_write(env):
    return gate_reason(env) is None


def noon_env(root, environ, now=None):
    """Gate env from explicit variables, else today's verified Fast receipt.

    The publish step does not receive FAST_SLOT/FAST_SCOPE unless the
    workflow passes them; the receipt recorded minutes earlier by
    fast_scan_guard carries the same slot/scope and is already validated.
    A stale receipt (another Rome date) never opens the gate, and a push
    event stays blocked via GITHUB_EVENT_NAME.
    """
    env = dict(environ or {})
    env.setdefault('EVENT_NAME', env.get('GITHUB_EVENT_NAME'))
    if env.get('FAST_SLOT') and env.get('FAST_SCOPE'):
        return env
    try:
        from pathlib import Path
        marker = json.loads((Path(root) / 'data/arab_quote_fast_status.json')
                            .read_text(encoding='utf-8'))
        receipt = (marker.get('receipts') or {}).get('ordinary') or {}
        slot, completed = _stamp(receipt.get('slot')), _stamp(receipt.get('completed_at'))
        moment = _stamp(now) or datetime.now(ROME)
        if (receipt.get('scope') == 'ordinary' and slot and completed
                and slot.astimezone(ROME).date() == moment.astimezone(ROME).date()
                and completed.astimezone(ROME).date() == moment.astimezone(ROME).date()
                and slot <= completed <= moment):
            env['FAST_SLOT'] = receipt['slot']
            env['FAST_SCOPE'] = 'ordinary'
    except Exception:
        pass
    return env


def board_key(board):
    date = board.get('date')
    if not date:
        slot = _stamp(board.get('slot_at'))
        date = slot.astimezone(ROME).date().isoformat() if slot else None
    if not date:
        raise ValueError('Noon board has no slot date')
    return f'{KEY_PREFIX}/{date}.json'


def _is_conflict(error):
    code = str(getattr(error, 'response', {}).get('Error', {}).get('Code') or '')
    status = getattr(error, 'response', {}).get('ResponseMetadata', {}).get('HTTPStatusCode')
    return code in ('PreconditionFailed', 'ConditionalRequestConflict', '412') or status == 412


def write_board(s3, bucket, board):
    """Write the board immutably; on conflict read back and keep the original."""
    key = board_key(board)
    body = json.dumps(board, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False).encode('utf-8')
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=body,
                      ContentType='application/json', IfNoneMatch='*')
    except Exception as error:
        if not _is_conflict(error):
            raise
        existing = None
        try:
            raw = s3.get_object(Bucket=bucket, Key=key)['Body'].read()
            existing = json.loads(raw)
        except Exception as read_error:  # readback is evidence, not a rewrite
            print('Noon board exists but readback failed: '
                  + type(read_error).__name__, flush=True)
        existing_fingerprint = (existing or {}).get('fingerprint')
        print('Noon board already present, kept original: ' + json.dumps(
            {'key': key, 'existing_fingerprint': existing_fingerprint,
             'attempted_fingerprint': board.get('fingerprint')}, sort_keys=True), flush=True)
        return {'status': 'exists', 'key': key,
                'sha256': existing_fingerprint, 'fingerprint': existing_fingerprint,
                'attempted_fingerprint': board.get('fingerprint')}
    return {'status': 'written', 'key': key,
            'sha256': board.get('fingerprint'), 'fingerprint': board.get('fingerprint'),
            'bytes': len(body)}
