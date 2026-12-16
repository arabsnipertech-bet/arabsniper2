"""Find compatible Gold study reserves from the exact published V7 snapshot."""

from collections import Counter, defaultdict
from itertools import product
import json
from math import isclose

from lateral_matrix import label, market_id
from market_scope import core_market
from quote_sources import fresh
from two_track_decision import classify_market
from v7_decision import (
    SIGNAL_ROLES, _fits_strong_market, _hard_safety_reasons, _market_coherent,
    _rising_at_least_four, _rising_exception_allowed, _role_in_band, _with_closure_sources,
    canonical, fingerprint, is_coherent_with_selected,
)
from v7_probability import finite, price_identity, price_usable, stamp, utc
from v7_shortlist import (
    binary_market, current_partition, evaluate_offer, forecast_candidates, historical_groups,
    paired_move, probability, same_frozen_quote,
)
from v7_triad import field_track, goal_balance_blocked, goal_priorities, market_first_active, market_first_band, market_track
import two_engines


PROTOCOL = 'gold-triad-reserves-v1'
CATALOG_FIELD = '_gold_triad_reserves'
ROLES = tuple(SIGNAL_ROLES)
FAIR_MOVE_PP = .5

# Outer limits of the «vs Mercato» badge. A studied reserve also needs
# a separate check of market compatibility on the same forecast.
GAP_LIMITS = {
    'most_probable': (-2.5, 7), 'recommended_alternative': (-1.5, 7.5), 'high_odds_shot': (0, 6.5),
}


def gap_in_range(role, p, fair, odd):
    low, high = GAP_LIMITS[role]
    if role == 'high_odds_shot' and (odd >= 8 or p < .18):
        high = 4
    return low <= round(100 * p - 100 * fair, 12) <= high


def compatible_board(board):
    picks = [row for row in board if row]
    events = [row['market'] for row in picks]
    if len(set(events)) != len(events) or any(a['model_probability'] < b['model_probability']
                                               for a, b in zip(picks, picks[1:])):
        return False
    # Check every direction and the entire set of winning scores at once.
    # Keep one line per direction and period for new total-goal alternatives.
    specs = [json.loads(event) for event in events]
    for i, (row, spec) in enumerate(zip(picks, specs)):
        if row.get('support') and spec['kind'] == 'total' and any(
                other['kind'] == 'total' and other['period'] == spec['period'] and other['side'] == spec['side']
                for other in specs[:i] + specs[i+1:]):
            return False
    return all(is_coherent_with_selected(event, events[:i] + events[i+1:]) for i, event in enumerate(events))


def fill_board(fixed, candidates, preferred=()):
    if not compatible_board(fixed):
        return fixed
    options = [[pick] if pick else [None, *choices] for pick, choices in zip(fixed, candidates)]

    def rank(board):
        added = [row for row, original in zip(board, fixed) if row and not original]
        return (len(added), sum(row['market'] in preferred for row in added), sum(row['price_supported'] for row in added),
                sum(row['support'] == 'same_contract' for row in added),
                tuple(row['model_probability'] if row else -1 for row in board),
                tuple(row['market'] if row else '' for row in board))

    return max((board for board in product(*options) if compatible_board(board)), key=rank)


def verified_offer(event, row, source, measurement, now, at, kickoff):
    spec = canonical(json.loads(event))
    p, statistics = row.get('calibrated'), row.get('statistics')
    if (spec['kind'] not in ('total', 'btts', 'result') or not core_market(spec) or not binary_market(spec)
            or not row.get('supported') or row.get('price_replaced_by')
            or (row.get('pricing_evidence') or {}).get('basis') != 'binary'
            or not probability(p) or not probability(statistics) or p <= 0
            or not source.get('bookmaker') or source.get('bet_id') is None or not source.get('spec')
            or market_id(canonical(source['spec'])) != event or row.get('odd') != source.get('odd')
            or not price_usable(source, now, kickoff) or not fresh(source.get('provider_updated_at'), now, kickoff)
            or measurement.get('quote_usable') is not True or not same_frozen_quote(row, source)
            or not price_identity(source) or not probability(row.get('fair'))):
        return None
    partition = measurement.get('partitions') or {}
    if partition.get('bet_id') is None or not partition.get('spec'):
        return None
    end = current_partition(spec, source, measurement, at, kickoff)
    if end and end['margin_pct'] <= 8 and isclose(row['fair'], end['fair'], abs_tol=1e-8):
        return spec, end
    return None


def studied_fixture(record, snapshot, history, now):
    matrix, f = record['multimarket']['matrix'], record['fixture']
    at, kickoff, stats_at = map(stamp, (snapshot['captured_at'], f['kickoff'], snapshot.get('statistics_at')))
    triad, commitments = snapshot.get('triad') or {}, snapshot.get('triad_commitments') or {}
    basic = {'fixture_id': str(f['fixture_id']), 'kickoff': utc(kickoff), 'match': f.get('match'),
             'forecast_sha256': snapshot['sha256'], 'captured_at': snapshot['captured_at'],
             'published_at': record['captured_at'], 'model_configuration': (snapshot.get('measurement') or {}).get('config_sha256')}
    holes = [role for role in ROLES if (triad.get(role) or {}).get('tier') == 'NO_BET'
             and triad[role].get('quote_state') == 'no_offer' and not commitments.get(role)]

    def reject(roles, reason):
        return [{**basic, 'role': role, 'reason': reason} for role in roles]

    if not holes:
        return [], []
    if snapshot.get('status') != 'published' or not stats_at or stats_at > at:
        return [], reject(holes, 'unsupported_statistics')
    fixed = []
    for role in ROLES:
        pick = triad.get(role) or {}
        commitment = commitments.get(role) or {}
        if role in holes:
            fixed.append(None)
            continue
        event = pick.get('market_id') or commitment.get('market_id')
        p = pick.get('probability')
        if (not event or not core_market(json.loads(event)) or not probability(p)
                or commitment.get('market_id') not in (None, event)):
            return [], reject(holes, 'Triade ufficiale non confrontabile')
        fixed.append({'market': event, 'model_probability': p})
    if not compatible_board(fixed):
        return [], reject(holes, 'Ordine o coerenza delle selezioni già registrate')

    grouped = defaultdict(list)
    for source in matrix.get('rows', []):
        grouped[source.get('id')].append(source)
    rows = snapshot['markets']
    new_policy = market_first_active(now)
    primary, alternates = goal_priorities()
    allowed = set(primary + alternates)
    in_band = market_first_band if new_policy else _role_in_band
    traces = (snapshot.get('measurement') or {}).get('markets') or {}
    verified = {}
    for event, row in rows.items():
        sources = grouped.get(row.get('source_market_id')) or []
        if not sources or any(other != sources[0] for other in sources[1:]):
            continue
        source, trace = sources[0], traces.get(event) or {}
        offer = verified_offer(event, row, source, trace, now, at, kickoff)
        if offer is not None:
            spec, end = offer
            move = paired_move(spec, source, trace, end, record.get('v7_quote_evidence') or {}, at, kickoff)
            verified[event] = (spec, source, end, move)

    clock = {'captured_at': utc(at), 'kickoff': utc(kickoff)}
    verified_rows = {event: rows[event] for event in verified}
    market = _with_closure_sources({**classify_market(verified_rows), **clock}, verified_rows)
    decision = snapshot.get('decision_paths') or {}
    guard = _with_closure_sources({**(decision.get('market') or classify_market(rows)), **clock}, rows)
    field = decision.get('field') or {}
    active = (market.get('accreditation') or {}).get('grade') in ('MEDIO', 'FORTE')
    candidates = {role: [] for role in ROLES}
    for event, (spec, source, end, move) in verified.items():
        if new_policy and event not in allowed:
            continue
        row, odd = {**rows[event], 'vs_market_pp': 100 * (rows[event]['calibrated'] - end['fair'])}, end['odd']
        delta, leg = move.get('fair_change_pp'), (move.get('last_leg') or {}).get('fair_delta_pp')
        if new_policy:
            track_source = source if source.get('audit_partitions') else {
                **source, 'audit_partitions': (traces.get(event) or {}).get('partitions')}
            track = market_track(track_source, row, at, kickoff)
            if (not track or track['state'] in ('opposed', 'volatile')
                    or field_track(row, event, field, end['fair'])['state'] == 'opposed'):
                continue
            direct = track['state'] == 'confirmed'
        else:
            if ((finite(delta) and delta <= -FAIR_MOVE_PP) or (finite(leg) and leg <= -FAIR_MOVE_PP)
                    or move.get('reversal') is True or row.get('opposite_conflict_flag')):
                continue
            direct = finite(delta) and delta >= FAIR_MOVE_PP
        for role in holes:
            if not in_band(role, event, odd):
                continue
            if two_engines.active(now) and finite(odd) and odd < two_engines.MIN_ODD:
                continue
            protected = (goal_balance_blocked(role, event, row, field, guard) if new_policy else
                         _hard_safety_reasons(role, event, row, field, guard))
            if protected:
                continue
            if not new_policy and (not gap_in_range(role, row['calibrated'], end['fair'], odd)
                    or (row.get('confirmation') or {}).get('label') == 'Rialzo senza conferma'
                    or (role == 'most_probable' and spec['period'] == 'sh' and spec['side'] in ('under', 'no'))
                    or not _fits_strong_market(event, row, guard)
                    or (_rising_at_least_four(row) and not _rising_exception_allowed(role, event, row, guard))):
                continue
            if not direct and not (active and _market_coherent(role, event, row, market)):
                continue
            pick = {'market_id': event, 'odd': odd, 'probability': row['calibrated'],
                    'label': label(spec), 'tier': 'STUDIO'}
            item = evaluate_offer(role, pick, source, record, snapshot, history, now)
            price_supported = (finite(item.get('prudent_edge_pp')) and item['prudent_edge_pp'] > 0
                               and item['field_probability'] > item['break_even'])
            item.update(support='same_contract' if direct else 'market_scenario', price_supported=price_supported,
                        reason='Variazione fair favorevole sulla stessa linea' if direct else 'Scenario di mercato verificato')
            candidates[role].append(item)

    board = fill_board(fixed, [candidates[role] for role in ROLES], primary if new_policy else ())
    selected = [row for row, old in zip(board, fixed) if row and not old]
    selected_roles = {row['role'] for row in selected}
    rejected = []
    for role in holes:
        if role not in selected_roles:
            if not verified:
                reason = 'Nessuna quota aggiornata e confrontabile'
            else:
                reason = ('Nessuna riserva nella sequenza compatibile' if candidates[role] else
                          'Nessuna conferma di mercato compatibile con quota verificabile')
            rejected.extend(reject([role], reason))
    return selected, rejected


def build_report(records, historic, now, day):
    history = historical_groups(historic)
    selected, excluded = [], []
    for record, snapshot, invalid in forecast_candidates(records, now, day, all_markets=True):
        if invalid:
            excluded.append(invalid)
            continue
        proposals, rejected = studied_fixture(record, snapshot, history, now)
        selected.extend(proposals)
        excluded.extend(rejected)
    report = dict(protocol=PROTOCOL, date=day.isoformat(), as_of=utc(now), status='experimental',
                  proposals=selected, excluded=excluded)
    return {**report, 'sha256': fingerprint(report)}


def browser_report(report):
    choices = defaultdict(dict)
    for row in report['proposals']:
        movement, quote = row['movement'], row['quote']
        choices[row['fixture_id']][row['role']] = {
            **{key: row[key] for key in ('kickoff', 'forecast_sha256', 'market', 'label', 'odd', 'model_probability',
                                        'market_probability', 'break_even', 'prudent_edge_pp', 'price_supported', 'support')},
            'bookmaker': quote['bookmaker'], 'updated_at': quote['provider_updated_at'],
            'fair_move_pp': movement.get('fair_change_pp'),
            'historical_n': row['historical_evidence']['n'],
        }
    return {**{key: report[key] for key in ('protocol', 'date', 'as_of', 'sha256', 'status')},
            'selected': len(report['proposals']), 'fixtures': dict(choices),
            'prudent': sum(row['price_supported'] for row in report['proposals']),
            'exclusions': dict(Counter(row['reason'] for row in report['excluded']))}
