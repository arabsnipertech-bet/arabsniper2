"""Exact API-Football market adapters, comparable observations, OCI and value.

The overround is calculated only from a complete same-book, same-line snapshot.
Overlapping double-chance and range quotes never form a fictitious partition.
OCI is an odds index, not traded volume or proof of informed money.
"""
from collections import Counter, defaultdict
from copy import deepcopy
from statistics import median
import re

from multimarket_model import stamp, number, fair, normalized, SPECS
from context_analysis import movement
from lateral_matrix import specification, market_id, matrix_rows
from opportunity_policy import annotate
from market_scope import CORE_BET_IDS, STUDY_RESULT_TOTAL_IDS, canonical_market, core_market, trim_matrix
from quote_sources import (normalize_payload, synthetic_combo_groups, synthetic_margin,
                           synthetic_fair, direct_combo_groups, fresh, PREMATCH_WINDOW,
                           valid_prematch_quote, halfline_provenance)

# Verified API-Football prematch catalogue identities. Never identify a market
# by the presence of 'over' alone (corners/cards/team totals are different).
CATALOG = {
 1: ('Match Winner', 'result', 'ft'), 13: ('First Half Winner', 'result', 'ht'),
 3: ('Second Half Winner', 'result', 'sh'), 2: ('Home/Away', 'dnb', 'ft'),
 109: ('Draw No Bet (1st Half)', 'dnb', 'ht'), 182: ('Draw No Bet (2nd Half)', 'dnb', 'sh'),
 12: ('Double Chance', 'dc', 'ft'), 20: ('Double Chance - First Half', 'dc', 'ht'),
 33: ('Double Chance - Second Half', 'dc', 'sh'),
 5: ('Goals Over/Under', 'total', 'ft'), 6: ('Goals Over/Under First Half', 'total', 'ht'),
 26: ('Goals Over/Under - Second Half', 'total', 'sh'),
 50: ('Goal Line', 'asian_total', 'ft'), 72: ('Goal Line (1st Half)', 'asian_total', 'ht'),
 336: ('Goal Line', 'asian_total', 'ft'),
 8: ('Both Teams Score', 'btts', 'ft'), 34: ('Both Teams Score - First Half', 'btts', 'ht'),
 35: ('Both Teams To Score - Second Half', 'btts', 'sh'),
 16: ('Total - Home', 'team_total', 'ft'), 17: ('Total - Away', 'team_total', 'ft'),
 105: ('Home Team Total Goals(1st Half)', 'team_total', 'ht'),
 106: ('Away Team Total Goals(1st Half)', 'team_total', 'ht'),
 107: ('Home Team Total Goals(2nd Half)', 'team_total', 'sh'),
 108: ('Away Team Total Goals(2nd Half)', 'team_total', 'sh'),
 4: ('Asian Handicap', 'handicap', 'ft'), 19: ('Asian Handicap First Half', 'handicap', 'ht'),
 104: ('Asian Handicap (2nd Half)', 'handicap', 'sh'),
 25: ('Result/Total Goals', 'result_total', 'ft'), 51: ('Halftime Result/Total Goals', 'result_total', 'ht'),
 194: ('Result/Total Goals (2nd Half)', 'result_total', 'sh'),
 24: ('Results/Both Teams Score', 'result_btts', 'ft'),
 52: ('Halftime Result/Both Teams Score', 'result_btts', 'ht'),
 49: ('Total Goals/Both Teams To Score', 'btts_total', 'ft'),
 183: ('Double Chance/Total', 'dc_total', 'ft'),
 282: ('Double Chance/Both Teams To Score', 'dc_btts', 'ft'),
 7: ('HT/FT Double', 'htft', 'ft'),
 10: ('Exact Score', 'score', 'ft'), 31: ('Correct Score - First Half', 'score', 'ht'),
 62: ('Correct Score - Second Half', 'score', 'sh'),
 186: ('Total Goals Number By Ranges', 'range', 'ft'),
 187: ('Total Goals By Ranges (1st Half)', 'range', 'ht'),
 223: ('Number of Goals In Match (Range)', 'range', 'ft'),
}
SIDE = {'home': '1', '1': '1', 'draw': 'x', 'x': 'x', 'away': '2', '2': '2',
        'home draw': '1x', 'home or draw': '1x', '1x': '1x',
        'draw away': 'x2', 'draw or away': 'x2', 'x2': 'x2',
        'home away': '12', 'home or away': '12', '12': '12'}
HANDICAP_ADAPTER_VERSION = 2


def equivalent_event(spec):
    """Exact 90-minute, no-push contract identity, not similar probabilities."""
    if spec.get('period') != 'ft':
        return None
    if spec.get('kind') == 'result' and spec.get('side') in ('1', '2'):
        return 'regulation_90_winner_' + spec['side']
    # The verified adapter applies the handicap to the selected team's score.
    # +0.5 includes a draw, integers push, quarters have partial payouts.
    if spec.get('kind') == 'handicap' and spec.get('line') == -.5 and spec.get('side') in ('home', 'away'):
        return 'regulation_90_winner_' + ('1' if spec['side'] == 'home' else '2')
    return None


def equivalent_prices(records, sources, as_of, kickoff):
    """Passive, same-operator price comparison; official choices stay unchanged."""
    from v7_probability import finite, price_usable, MEASUREMENT_CONFIG
    from lateral_matrix import label
    groups = defaultdict(list)
    for key, row in records.items():
        source = sources.get(row.get('source_market_id')) or {}
        spec = source.get('spec') or {}
        event = equivalent_event(spec)
        expected_bid = 1 if spec.get('kind') == 'result' else 4
        # The catalogue is the verified settlement contract. Ambiguous provider
        # aliases and unknown bet identities fail closed.
        if (not event or source.get('bet_id') != expected_bid or
                not handicap_price_valid(source) or not finite(row.get('odd')) or row['odd'] <= 1 or
                row['odd'] != source.get('odd') or
                not price_usable(source, as_of, kickoff)):
            continue
        groups[(event, str(source.get('bookmaker_id')))].append((key, row, source))
    comparisons = []
    tolerance = MEASUREMENT_CONFIG['equivalent_update_tolerance_seconds']
    for (event, book), entries in sorted(groups.items()):
        results = [v for v in entries if v[2]['spec']['kind'] == 'result']
        handicaps = [v for v in entries if v[2]['spec']['kind'] == 'handicap']
        for key, control, original in results:
            for alt_key, alt, source in handicaps:
                times = [stamp(v.get(k)) for v in (original, source)
                         for k in ('quote_observed_at', 'provider_updated_at')]
                if (not all(times) or any(abs((times[i]-times[i+2]).total_seconds()) > tolerance for i in (0, 1))):
                    continue
                p, other_p = control.get('calibrated'), alt.get('calibrated')
                if not finite(p) or not finite(other_p) or p != other_p:
                    continue
                comparisons.append(dict(equivalence_group=event, settlement='regulation_90_minutes',
                    rules_verified_by='API-Football catalogue 1/4; selected-team handicap adapter v2',
                    bookmaker_id=book, probability=p, probability_difference=0.,
                    control=dict(market_id=key, label=label(original['spec']), odd=control['odd'],
                                 ev=p*control['odd']-1, quote=deepcopy(control.get('quote'))),
                    alternative=dict(market_id=alt_key, label=label(source['spec']),
                        provider_market=CATALOG[4][0], bet_id=4, odd=alt['odd'], ev=p*alt['odd']-1,
                        quote=deepcopy(alt.get('quote')), tier=alt.get('tier'),
                        edge_exclusions=deepcopy(alt.get('edge_exclusions')),
                        policy_exclusions=deepcopy(alt.get('policy_exclusions')),
                        platinum_exclusions=deepcopy(alt.get('platinum_exclusions'))),
                    odd_gain=alt['odd']-control['odd'], ev_gain=p*(alt['odd']-control['odd']),
                    shadow_only=True, applied_to_official=False))
    return comparisons


def upgrade_equivalent_prices(records, sources, as_of, kickoff):
    """Prefer a better executable AH -0.5 for the identical 90-minute event.

    Keep both genuine market IDs and quotes; routing transfers the role to the
    better contract. Same operator, aligned updates and exactly equal P are
    required by equivalent_prices. No push/quarter/integer line can enter.
    """
    from v7_probability import price_identity
    applied = []
    for comparison in equivalent_prices(records, sources, as_of, kickoff):
        control, alternative = (comparison[k]['market_id'] for k in ('control', 'alternative'))
        if comparison['odd_gain'] <= 0 or not all(price_identity(sources[records[k]['source_market_id']]) for k in (control, alternative)):
            continue
        original, better = records[control], records[alternative]
        better['label'] = ('Vittoria casa' if sources[better['source_market_id']]['spec']['side'] == 'home'
                           else 'Vittoria ospite') + ' · AH -0,5 FT'
        better.update(price_upgrade_source='AH-0.5', price_upgrade_control_market=control,
            price_upgrade_control_odd=original['odd'], price_upgrade_same_operator=True,
            price_upgrade_probability_difference=0., price_upgrade_ev_gain=comparison['ev_gain'])
        original['price_replaced_by'] = alternative
        applied.append({**comparison, 'shadow_only': False, 'applied_to_official': True})
    return applied


def parse_value(bid, raw):
    if bid not in CATALOG: return None
    _, kind, period = CATALOG[bid]
    raw = str(raw).strip().lower().replace(',', '.')
    norm = normalized(raw)
    side, line, extra = '', None, None
    if kind in ('result', 'dc', 'dnb'):
        side = SIDE.get(norm)
        if side not in ({'1', 'x', '2'} if kind == 'result' else {'1', '2'} if kind == 'dnb' else {'1x', 'x2', '12'}): return None
    elif kind == 'btts':
        side = raw if raw in ('yes', 'no') else None
        if side is None: return None
    elif kind in ('total', 'asian_total', 'team_total'):
        m = re.fullmatch(r'(over|under)\s+(\d+(?:\.\d+)?)', raw)
        if not m: return None
        side, line = m[1], float(m[2])
        if line > 15 or abs(line*4-round(line*4)) > 1e-8: return None
        if kind == 'total' and line % 1 != .5: kind = 'asian_total'
        if kind == 'team_total':
            # The standard team-total adapter only accepts non-push lines.
            if line % 1 != .5: return None
            extra = 'home' if bid in (16, 105, 107) else 'away'
    elif kind == 'handicap':
        m = re.fullmatch(r'(home|away)\s+([+-]?\d+(?:\.\d+)?)', raw)
        if not m: return None
        side, line = m[1], float(m[2])
        if abs(line) > 10 or abs(line*4-round(line*4)) > 1e-8: return None
        # Prematch /odds labels use the HOME handicap for both selections:
        # Home -1.5 and Away -1.5 are opposite sides of the same line.
        # Our settlement spec instead stores the selected team's handicap.
        if side == 'away': line = -line
        if line == 0: line = 0.0
    elif kind in ('result_total', 'dc_total', 'btts_total'):
        m = re.fullmatch(r'(.+?)\s*[/&,]\s*(over|under)\s+(\d+(?:\.\d+)?)', raw)
        if not m and kind == 'btts_total':
            rev = re.fullmatch(r'(over|under)\s+(\d+(?:\.\d+)?)\s*[/&,]\s*(yes|no)', raw)
            if rev: m = (None, rev[3], rev[1], rev[2])
        if not m: return None
        side = m[1] if kind == 'btts_total' else SIDE.get(normalized(m[1]))
        allowed = {'yes', 'no'} if kind == 'btts_total' else {'1x', 'x2', '12'} if kind == 'dc_total' else {'1', 'x', '2'}
        line, extra = float(m[3]), m[2]
        if side not in allowed or line % 1 != .5 or line > 15: return None
    elif kind in ('result_btts', 'dc_btts', 'htft'):
        m = re.fullmatch(r'(.+?)\s*/\s*([^/]+)', raw)
        if not m: return None
        side = SIDE.get(normalized(m[1]))
        extra = SIDE.get(normalized(m[2])) if kind == 'htft' else m[2].strip()
        if side not in ({'1x', 'x2', '12'} if kind == 'dc_btts' else {'1', 'x', '2'}): return None
        if extra not in ({'1', 'x', '2'} if kind == 'htft' else {'yes', 'no'}): return None
    elif kind in ('range', 'score'):
        m = re.fullmatch(r'(\d+)\s*[-:]\s*(\d+)', raw)
        if not m or max(int(m[1]), int(m[2])) > 20: return None
        if kind == 'score': side = f'{int(m[1])}:{int(m[2])}'
        else:
            line, extra = float(m[1]), int(m[2])
            if line > extra: return None
    else: return None
    return specification(kind, period, side, line, extra)


def partition(spec):
    k, p, side = spec['kind'], spec['period'], spec['side']
    line, extra = spec.get('line'), spec.get('extra')
    group, token, expected = [k, p], side, None
    if k in ('total', 'asian_total', 'team_total'):
        group += [line, extra]; expected = {'over', 'under'}
    elif k == 'result': expected = {'1', 'x', '2'}
    elif k == 'dnb': expected = {'1', '2'}
    elif k == 'btts': expected = {'yes', 'no'}
    elif k == 'handicap':
        group += [(line if side == 'home' else -line) or 0.0]; expected = {'home', 'away'}
    elif k in ('result_total', 'btts_total', 'dc_total'):
        group += [line]; token = side+':'+extra
        if k != 'dc_total': expected = {s+':'+d for s in (('yes', 'no') if k == 'btts_total' else ('1', 'x', '2')) for d in ('over', 'under')}
    elif k in ('result_btts', 'dc_btts', 'htft'):
        token = side+':'+extra
        if k != 'dc_btts': expected = {s+':'+d for s in ('1', 'x', '2') for d in (('1', 'x', '2') if k == 'htft' else ('yes', 'no'))}
    elif k == 'range': token = f'{line:g}:{extra}'
    return '|'.join(map(str, group)), token, expected


def collect(payload, fid, observed_at, ht_half=None):
    payload = normalize_payload(payload, observed_at)
    now = stamp(observed_at)
    groups, diagnostics = {}, Counter()
    ambiguous_snapshots=set()
    for record in (payload or {}).get('response', []):
        if str((record.get('fixture') or {}).get('id')) != str(fid): continue
        updated, kickoff = stamp(record.get('update')), stamp((record.get('fixture') or {}).get('date'))
        if not now or updated and (updated > now or now-updated > PREMATCH_WINDOW) or kickoff and now >= kickoff: continue
        actual_observation = stamp(record.get('_observed_at'))
        if actual_observation and (actual_observation > now or updated and updated > actual_observation): continue
        for book in record.get('bookmakers', []):
            if book.get('id') is None: continue
            for bet in book.get('bets', []):
                try: bid = int(bet.get('id'))
                except (ValueError, TypeError): continue
                discovered = bet.get('_market_discovery') or {}
                if bet.get('_discovery_rejected'):
                    diagnostics['discovery_rejected_markets'] += 1
                    diagnostics['out_of_scope_bet_types' if bid in CATALOG and bid not in CORE_BET_IDS else 'catalog_identity_mismatch' if bid in CATALOG else 'unmodeled_bet_types'] += 1
                    continue
                if discovered and discovered.get('source_bet_id') in CORE_BET_IDS and bid not in CORE_BET_IDS:
                    diagnostics['catalog_identity_mismatch'] += 1
                if bid not in CATALOG:
                    diagnostics['unmodeled_bet_types'] += 1; continue
                if bid not in CORE_BET_IDS:
                    diagnostics['out_of_scope_bet_types'] += 1; continue
                if normalized(bet.get('name')) != normalized(CATALOG[bid][0]):
                    diagnostics['catalog_identity_mismatch'] += 1; continue
                local = {}
                for value in bet.get('values', []):
                    odd = number(value.get('odd'))
                    spec = parse_value(bid, value.get('value'))
                    calibration_leg = ht_half is not None and spec and spec['kind'] in ('total', 'asian_total') and spec['period'] == 'ht' and spec.get('line') == .5
                    if spec and not calibration_leg and not core_market(spec):
                        diagnostics['out_of_scope_values'] += 1; continue
                    if not spec or odd is None or odd <= 1:
                        diagnostics['unmapped_or_invalid_values'] += 1; continue
                    group, token, expected = partition(spec)
                    item = local.setdefault(group, {'odds': {}, 'specs': {}, 'expected': expected, 'ambiguous': False})
                    if token in item['odds'] and item['odds'][token] != odd: item['ambiguous'] = True
                    item['odds'][token], item['specs'][token] = odd, spec
                for group, item in local.items():
                    if item['ambiguous']:
                        diagnostics['ambiguous_snapshots'] += 1; continue
                    key = ('ah2|' if CATALOG[bid][1] == 'handicap' else '') + f'{bid}|{group}|{book["id"]}'
                    source = bet.get('_quote_provenance') or {}
                    if source:
                        source_key=source.get('source_bet_id')
                        if source_key is None: source_key=(source.get('discovery') or {}).get('source_token','unknown')
                        key = f'asian{source_key}|' + key
                    elif discovered and str(discovered.get('source_bet_id')) != str(bid):
                        key = f'discovery1_{discovered["source_token"]}|' + key
                    complete = item['expected'] is not None and set(item['odds']) == item['expected']
                    candidate = {k: item[k] for k in ('odds', 'specs')}
                    candidate.update(bookmaker_id=str(book['id']), bookmaker=str(book.get('name') or book['id']),
                        bet_id=bid, observed_at=actual_observation.isoformat() if actual_observation else observed_at,
                        provider_updated_at=updated.isoformat() if updated else None,
                        complete=complete, group=f'{bid}|{group}')
                    candidate.update(quote_source='asian_halfline' if source else 'bookmaker',
                                     quote_executable=True, quote_provenance=deepcopy(source or discovered))
                    if discovered and (str(discovered.get('source_bet_id')) != str(bid) or normalized(discovered.get('source_bet_name')) != normalized(bet.get('name'))):
                        diagnostics['discovered_market_groups'] += 1
                    old = groups.get(key)
                    snapshot=(key,candidate['provider_updated_at'])
                    if snapshot in ambiguous_snapshots: continue
                    if old and old['complete'] != complete:
                        if old['complete']:
                            continue
                        groups[key] = candidate
                        continue
                    if old and old['provider_updated_at']==candidate['provider_updated_at'] and old['odds']!=candidate['odds']:
                        ambiguous_snapshots.add(snapshot);groups.pop(key)
                        diagnostics['ambiguous_snapshots']+=1
                        continue
                    if old and stamp(old['provider_updated_at']) and (not updated or updated < stamp(old['provider_updated_at'])): continue
                    groups[key] = candidate
    direct = direct_combo_groups(payload, fid, observed_at)
    groups.update(direct)
    starts = {str(r.get('fixture', {}).get('id')):r.get('fixture', {}).get('date') for r in payload.get('response', [])}
    has_direct = any(g['specs']['over']['kind'] == 'halves_total'
                     and fresh(g['provider_updated_at'], observed_at, starts.get(str(fid))) for g in direct.values())
    synthetic = {} if has_direct else synthetic_combo_groups(payload, fid, observed_at)
    groups.update(synthetic)
    if ht_half is not None:
        for key, item in list(groups.items()):
            sample = next(iter(item.get('specs', {}).values()), {})
            if sample.get('kind') in ('total', 'asian_total') and sample.get('period') == 'ht' and sample.get('line') == .5:
                ht_half.append(item)
    diagnostics['asian_halfline_fallbacks'] = sum(g.get('quote_source') == 'asian_halfline' for g in groups.values())
    diagnostics['synthetic_combos'] = len(synthetic)
    diagnostics['direct_combos'] = len(direct)
    return groups, dict(diagnostics)


def migrate_handicap_history(fixture):
    """Re-pair legacy raw prices only at identical provider/observation times.

    Keep the original ledger for traceability. The versioned keys prevent a
    formerly mixed pair from contributing to OCI or overround after repair.
    """
    if fixture.get('handicap_adapter_version') == HANDICAP_ADAPTER_VERSION: return
    rebuilt = defaultdict(dict)
    for key, points in list(fixture.get('groups', {}).items()):
        parts = key.split('|')
        if len(parts) != 5 or parts[1] != 'handicap': continue
        bid, _, period, anchor, book = parts
        if int(bid) not in (4, 19, 104): continue
        for point in points:
            for side, odd in point.get('odds', {}).items():
                if side not in ('home', 'away'): continue
                raw_line = float(anchor) * (1 if side == 'home' else -1)
                spec = parse_value(int(bid), f'{side} {raw_line:g}')
                if not spec: continue
                group, _, _ = partition(spec)
                target = f'ah2|{bid}|{group}|{book}'
                when = (point.get('provider_updated_at'), point.get('observed_at'))
                snapshot = rebuilt[target].setdefault(when, {
                    'odds': {}, 'provider_updated_at': when[0], 'observed_at': when[1]})
                if side in snapshot['odds'] and snapshot['odds'][side] != odd:
                    raise ValueError('Conflicting historical handicap prices')
                snapshot['odds'][side] = odd
    for key, snapshots in rebuilt.items():
        if key in fixture['groups']: continue
        points = sorted(snapshots.values(), key=lambda p: (p['provider_updated_at'] or '', p['observed_at'] or ''))
        for point in points: point['complete'] = set(point['odds']) == {'home', 'away'}
        fixture['groups'][key] = points if len(points) <= 48 else [points[0], *points[-47:]]
    fixture['handicap_adapter_version'] = HANDICAP_ADAPTER_VERSION


def handicap_price_valid(row):
    return (row.get('spec', {}).get('kind') != 'handicap' or
            row.get('quote_adapter_version') == HANDICAP_ADAPTER_VERSION)


def safe_price_row(row):
    if handicap_price_valid(row): return row
    # Preserve the original frozen record. Consumers must not evaluate or
    # promote prices produced by the former handicap adapter.
    clean = dict(row)
    for key in ('odd', 'first_odd', 'last_odd', 'ev_pct', 'ev_low_pct', 'ev_high_pct',
                'oci', 'oci_previous', 'margin_pct', 'margin_delta_pp', 'delta_pct', 'opening_delta_pct',
                'market_fair_pct', 'edge_pp', 'implied_pct', 'persistence',
                'speed_pp_per_hour', 'amplitude_pct', 'fair_delta_pp'):
        clean[key] = None
    clean.update(quote_status='invalid_adapter', category='no_quote', oci_state='missing',
                 category_reason='Quota handicap della versione precedente: associazione da aggiornare',
                 market_behavior='unavailable', margin_band='unavailable', margin_trend='unavailable',
                 theoretical_value=False, stable_value=False, paired_books=0, agreeing_books=0)
    return clean


def ledger_offers(state, fid, captured, observed_at, kickoff):
    now, start = stamp(observed_at), stamp(kickoff)
    if not now or not start or now >= start: return {}
    ledger = state.setdefault('matrix_quotes', {})
    for key in list(ledger):
        old_start = stamp(ledger[key].get('kickoff'))
        if old_start and (now-old_start).total_seconds() > 172800: del ledger[key]
    fixture = ledger.setdefault(str(fid), {'kickoff': kickoff, 'groups': {}})
    fixture['kickoff'] = kickoff
    migrate_handicap_history(fixture)
    offers = defaultdict(list)
    for key, group in captured.items():
        if not group.get('specs') or not all(core_market(s) for s in group['specs'].values()): continue
        at, seen = stamp(group.get('provider_updated_at')), stamp(group.get('observed_at'))
        if not seen or not seen <= now or at and at > seen:
            continue
        points = fixture['groups'].setdefault(key, [])
        provenance = group.get('quote_provenance') or {}
        same_source = provenance.get('kind') != 'market_discovery' or str(provenance.get('source_bet_id')) == str(group['bet_id'])
        if not points and group.get('quote_source', 'bookmaker') == 'bookmaker' and same_source:
            # Preserve valid operator histories already collected by V3/V4.
            # New markets start empty; no synthetic opening price is created.
            sample = next(iter(group['specs'].values()))
            for old_key, (bid, name, line, sides, _) in SPECS.items():
                if bid != group['bet_id'] or line != sample.get('line') or set(sides) != set(group['odds']): continue
                old_points = state.get('multimarket_quotes', {}).get(str(fid), {}).get(old_key, {}).get(group['bookmaker_id'], [])
                for point in old_points:
                    observed, updated = stamp(point.get('observed_at')), stamp(point.get('provider_updated_at'))
                    if not observed or not updated or not observed < start or observed > now or updated > now: continue
                    if set(point.get('odds', {})) != set(sides): continue
                    points.append({k: deepcopy(point.get(k)) for k in ('odds', 'observed_at', 'provider_updated_at')})
                    points[-1]['complete'] = True
                break
        incoming = group
        observations = fixture.setdefault('contract_observations', {}).setdefault(key, {})
        previous = points[-1] if points else None
        before = stamp(previous.get('provider_updated_at')) if previous else None
        upgrade = (previous and not previous['complete'] and group['complete']
                   and previous['odds'].items() <= group['odds'].items())
        older_or_partial = bool(previous and (at is None or before and (at < before or at == before and not upgrade)
                                or previous['complete'] and not group['complete']))
        if older_or_partial:
            # A replay or incomplete response cannot replace a confirmed snapshot.
            previous_seen = stamp(previous.get('observed_at'))
            reread = group.get('_reused_price') or previous_seen and stamp(group['observed_at']) > previous_seen
            if reread:
                previous['stable_tokens'] = list(previous['odds'])
            group = {**group, **previous}
        snap = {k: deepcopy(group[k]) for k in ('odds', 'observed_at', 'provider_updated_at', 'complete')}
        for field in ('quote_source', 'quote_executable', 'quote_provenance', 'specs', 'group', 'bet_id', 'bookmaker'):
            if field in group: snap[field] = deepcopy(group[field])
        if not older_or_partial:
            snap['stable_tokens'] = [token for token, odd in snap['odds'].items()
                                     if previous and previous['odds'].get(token) == odd]
            points.append(snap)
        # Each outcome has an immutable first observation, including outcomes
        # added to a partial group after its initial observation.
        openings = fixture.setdefault('openings', {}).setdefault(key, {})
        if not openings:
            for point in points:
                for token, odd in point['odds'].items():
                    openings.setdefault(token, {'odd': odd, 'observed_at': point['observed_at']})
        for token, odd in points[-1]['odds'].items():
            openings.setdefault(token, {'odd': odd, 'observed_at': points[-1]['observed_at']})
        if len(points) > 48: points[:] = [points[0], *points[-47:]]
        for token, spec in group['specs'].items():
            if token not in group['odds']:
                continue
            canonical = canonical_market(spec)
            source = {}
            if canonical is not spec:
                if not group['complete']:
                    continue
                source = {'quote_source': 'asian_halfline', 'quote_provenance': halfline_provenance(
                    spec, group['bet_id'], CATALOG.get(group['bet_id'], (None,))[0],
                    group.get('provider_updated_at'), group.get('quote_provenance'))}
            usable = [p for p in points if token in p['odds']]
            complete = [p for p in usable if p['complete'] and set(p['odds']) == set(group['odds'])]
            first = openings[token]
            observation = observations.get(token, {})
            old_seen = stamp(observation.get('verified_at'))
            direct = (not incoming.get('_reused_price') and not incoming.get('_no_new_observation')
                      and incoming.get('quote_source') != 'synthetic_combo'
                      and at is not None and (not before or at >= before)
                      and incoming['odds'].get(token) == group['odds'][token]
                      and (not old_seen or seen >= old_seen))
            if direct:
                changed = observation.get('changed_at') if observation.get('odd') == incoming['odds'][token] else None
                if not observation and usable:
                    changed = usable[0]['observed_at']
                    for left, right in zip(usable, usable[1:]):
                        if left['odds'][token] != right['odds'][token]:
                            changed = right['observed_at']
                observation = dict(odd=incoming['odds'][token], verified_at=seen.isoformat(),
                                   changed_at=changed or seen.isoformat())
                observations[token] = observation
            offers[market_id(canonical)].append({**group, **source, 'spec': canonical, 'token': token,
                'observed_at': points[-1]['observed_at'], 'quote_verified_at': observation.get('verified_at'),
                'quote_changed_at': observation.get('changed_at'), 'quote_confirmation': 'confirmed' if direct else 'unconfirmed',
                'odd': group['odds'][token], 'first_odd': first['odd'],
                'stable_price': token in points[-1].get('stable_tokens', ()),
                'first_at': first['observed_at'], 'trace': complete if group['complete'] else [],
                'raw_trace': usable})
    return offers


def value_profile(row, ev, low, strong, oci, synthetic):
    behavior = 'convergence' if ev > 0 and strong and oci > 0 else 'divergence' if ev > 0 and strong and oci < 0 else 'neutral' if oci is not None else 'unavailable'
    robust_value = ev > 0 and low > 0 and row['quality'] == 'supported'
    category = 'no_edge'
    reason = 'Il prezzo non supera la quota di equilibrio del modello'
    if ev > 0:
        category, reason = 'value_watch', 'Valore teorico positivo, conferma o stabilità ancora insufficienti'
        if row['quality'] != 'supported': category, reason = 'limited_data', 'Valore teorico con storico limitato: osservazione, non segnale consolidato'
        elif robust_value:
            if behavior == 'convergence': category, reason = 'mature', 'Valore statistico stabile e movimento concorde sullo stesso mercato'
            elif behavior == 'divergence': category, reason = 'contrarian', 'Valore statistico stabile, movimento contrario: ipotesi da verificare'
            elif row['family'] == 'combo': category, reason = 'lateral', ('Combo con quota sintetica PT × ST; valore teorico stimato, conferma diretta non disponibile' if synthetic else 'Combo con prezzo reale e valore teorico stabile; conferma diretta non disponibile')
    return behavior, robust_value, category, reason


def executable_offers(offers):
    prices = sorted(offer['odd'] for offer in offers)
    if len(prices) < 2:
        return offers
    middle = median(prices)
    # With exactly two books neither price has majority support. Use the
    # lower executable quote as the reference for a divergent pair.
    reference = prices[0] if len(prices) == 2 else middle
    if prices[-1] > reference * 1.20:
        return [offer for offer in offers if offer['odd'] <= middle * 1.15]
    return offers


def analyse_prices(row, offers, as_of, kickoff, allow_cached=False):
    if not core_market(row.get('spec')):
        raise ValueError('Price analysis outside the active market scope')
    from quote_cache import mark_stable, remember, restore, within_window
    remember(row)
    row['quote_adapter_version'] = HANDICAP_ADAPTER_VERSION
    row.update(speed_pp_per_hour=None, selected_margin_pct=None, selected_margin_delta_pp=None, selected_market_fair_pct=None,
               selected_movement=None, selected_market_odds=None, opening_market_odds=None, audit_partitions=None,
               price_observation_evidence=None,
               opening_delta_pct=None, delta_pct=None, delta_basis='last_leg', oci_state='missing',
               movement_confirmed=False, fair_direction_coherent=False, prematch_stable=False)
    now = stamp(as_of)
    offers = [o for o in offers if number(o.get('odd')) is not None and o['odd'] > 1 and
              (not stamp(o.get('observed_at')) or now and stamp(o['observed_at']) <= now) and
              (o.get('quote_source') != 'synthetic_combo' or synthetic_margin(o) is not None)]
    recent = [o for o in offers if fresh(o.get('provider_updated_at'), as_of, kickoff)]

    def complete_book(offer):
        return (offer['complete'] and offer.get('quote_source') != 'synthetic_combo'
                and 0 <= fair(offer['odds'])[1] <= 30)

    cached = False
    if allow_cached and not any(complete_book(o) for o in recent):
        retained = []
        for offer in offers:
            candidate = {**offer, 'quote_executable': offer.get('quote_executable', True),
                         'quote_observed_at': offer.get('observed_at')}
            if within_window(candidate, as_of, kickoff):
                retained.append(offer)
        complete_retained = [o for o in retained if complete_book(o)]
        if complete_retained or not recent:
            recent = complete_retained or retained
            cached = bool(recent)
    # Select the source after choosing the fresh or cached time window.
    # Direct and derived offers have different fair-price and margin inputs.
    direct = [o for o in recent if o.get('quote_source') != 'synthetic_combo']
    if direct:
        recent = direct
    # Multiple provider bet IDs for the same settlement do not count as more books.
    unique = {}
    for offer in sorted(recent, key=lambda o: (bool(o['complete']), o['odd'],
                       o.get('provider_updated_at') or o.get('observed_at') or '', -o['bet_id'])):
        unique[offer['bookmaker_id']] = offer
    recent = list(unique.values())
    if not recent:
        if restore(row, as_of, kickoff, allow_cached): return
        row.update(quote_status='stale' if offers else 'missing', category='no_quote',
                   category_reason='Quota scaduta' if offers else 'Quota non disponibile',
                   market_behavior='unavailable', odd=None, ev_pct=None, ev_low_pct=None)
        row.update(oci=None, oci_previous=None, margin_pct=None, margin_delta_pp=None,
                   margin_band='unavailable', margin_trend='unavailable', paired_books=0,
                   agreeing_books=0, stable_value=False, theoretical_value=False)
        if offers:
            old = max(offers, key=lambda o: o.get('provider_updated_at') or '')
            row.update(last_odd=old['odd'], provider_updated_at=old.get('provider_updated_at'),
                       first_odd=old.get('first_odd'), opening_odd=old.get('first_odd'),
                       first_observed_at=old.get('first_at'),
                       bookmaker=old.get('bookmaker'), bookmaker_id=old.get('bookmaker_id'),
                       quote_observed_at=old.get('observed_at'))
        restore(row, as_of, kickoff, allow_cached)
        return
    # A single bookmaker is enough for price and EV. A complete partition at
    # that bookmaker also gives its own fair probability and overround.
    acceptable = executable_offers(recent)
    pool = [offer for offer in acceptable if complete_book(offer)] or acceptable
    best = max(pool, key=lambda o: (o['odd'], o.get('provider_updated_at') or o.get('observed_at') or '', o['bookmaker_id']))
    synthetic = best.get('quote_source') == 'synthetic_combo'
    selected_fair, selected_margin = fair(best['odds']) if best['complete'] else ({}, None)
    if synthetic:
        selected_fair = {best['token']: synthetic_fair(best)}
        selected_margin = synthetic_margin(best)
    row.update(quote_source=best.get('quote_source', 'bookmaker'),
               quote_executable=not synthetic, quote_provenance=deepcopy(best.get('quote_provenance') or {}))
    compatible = [o for o in recent if o['complete'] and o['group'] == best['group']]
    # OCI is calculated separately per market partition: no mixed lines,
    # bookmakers, timestamps, partial markets or synthetic best-price overround.
    move = movement(compatible, best['token']) if best['complete'] else {}
    oci = move.get('oci')
    margins = [fair(o['odds'])[1] for o in compatible]
    book_p = median(fair(o['odds'])[0][best['token']] for o in compatible) if compatible else None
    margin = median(margins) if margins else None
    if synthetic:
        margin = median(synthetic_margin(o) for o in recent)
        book_p = median(synthetic_fair(o) for o in recent)
    odd = best['odd']
    ev = row['win_weight']*(odd-1)-row['loss_weight']
    evs = [w*(odd-1)-lost for w, lost in row.get('sensitivity_weights', [[row['win_weight'], row['loss_weight']]])]
    strong = bool(move.get('confirmed') and move.get('fair_direction_coherent') and oci is not None and abs(oci) >= 40)
    behavior, robust_value, category, reason = value_profile(row, ev, min(evs), strong, oci, synthetic)
    low_margin = 5 if row['family'] in ('1x2', 'totals') and row['period'] == 'ft' else 7
    margin_band = 'unavailable' if margin is None else 'low' if margin < low_margin else 'high' if margin > 9 else 'medium'
    margin_delta = move.get('median_overround_delta_pp')
    margin_trend = 'unavailable' if margin_delta is None else 'compressing' if margin_delta <= -1 else 'expanding' if margin_delta >= 1 else 'stable'
    row.update(quote_status='recent', quote_status_label='Quota recente', odd=odd, first_odd=best['first_odd'], opening_odd=best['first_odd'],
        bookmaker=best['bookmaker'], bookmaker_id=best['bookmaker_id'], bet_id=best['bet_id'],
        first_observed_at=best['first_at'], provider_updated_at=best['provider_updated_at'],
        quote_observed_at=best['observed_at'], bookmakers_count=len(recent),
        implied_pct=100/odd, market_fair_pct=100*book_p if book_p is not None else None,
        fair_basis='independent_disjoint_halves' if synthetic else 'settlement_weight' if row['spec']['kind'] in ('dnb', 'handicap', 'asian_total') else 'outcome',
        edge_pp=100*(row['win_weight']/(row['win_weight']+row['loss_weight'])-book_p) if book_p is not None and row['win_weight']+row['loss_weight'] else None,
        ev_pct=round(ev*100, 4), ev_low_pct=round(min(evs)*100, 4), ev_high_pct=round(max(evs)*100, 4),
        oci=oci, oci_method=move.get('oci_method'), oci_previous=move.get('oci_previous'), oci_direction=move.get('direction'),
        oci_unavailable_reason=move.get('reason') if oci is None else None,
        oci_observed_at=max((operator['observed_to'] for operator in move.get('operators', [])),
                            key=stamp, default=None) if oci is not None else None,
        paired_books=move.get('paired_books', 0), agreeing_books=move.get('agreeing_books', 0),
        delta_pct=100*(odd/best['first_odd']-1), opening_delta_pct=100*(odd/best['first_odd']-1), amplitude_pct=move.get('amplitude_pct'),
        margin_pct=margin, margin_band=margin_band, margin_delta_pp=margin_delta, margin_trend=margin_trend,
        margin_anomaly=bool(margin is not None and (margin < 0 or margin > 30)),
        fair_delta_pp=move.get('median_fair_delta_pp'), market_behavior=behavior,
        category=category, category_reason=reason, theoretical_value=ev > 0,
        stable_value=robust_value, is_lateral=row['family'] in ('combo', 'asian', 'ranges'),
        movement_volatile=bool(move.get('has_direction_reversal') or (move.get('amplitude_pct') or 0) >= 8))
    operators = move.get('operators') or []
    selected = next((o for o in operators if o.get('bookmaker_id') == best['bookmaker_id']), None)
    own_trace = best.get('trace') or []
    # Audit only: retain complete vectors for goals as well as 1X2. These do
    # not replace the price, opening definition or flow used by the selector.
    def audit_point(point):
        probabilities, overround = fair(point['odds'])
        return dict(odds=deepcopy(point['odds']), fair=probabilities,
                    margin_pct=overround, observed_at=point.get('observed_at'),
                    provider_updated_at=point.get('provider_updated_at'))
    row['audit_partitions'] = (dict(bookmaker_id=best['bookmaker_id'],
        bet_id=best['bet_id'], spec=deepcopy(row['spec']),
        opening_basis='first_complete_observed_same_operator',
        opening=audit_point(own_trace[0]), current=audit_point(own_trace[-1]))
        if best['complete'] and own_trace else None)
    # Distinct, actual provider observations only. No new observation timestamp
    # is assigned by a cached repricing, and no model-derived price is stored.
    if not synthetic and best['complete']:
        observations = []
        for offer in compatible:
            points = (offer.get('trace') or [])[-2:] if offer['bookmaker_id'] == best['bookmaker_id'] else (offer.get('trace') or [])[-1:]
            for point in points:
                if set(point.get('odds') or {}) != set(offer['odds']):
                    continue
                observations.append(dict(audit_point(point), bookmaker_id=offer['bookmaker_id'],
                    bet_id=offer['bet_id'], spec=deepcopy(row['spec']), complete=True))
        row['price_observation_evidence'] = dict(id='OBSERVED_COMPLETE_PRICE_POINTS_V1',
            source_market_id=row['id'], spec=deepcopy(row['spec']), observations=observations)
    if row['spec']['kind'] == 'result' and row['period'] == 'ft' and best['complete'] and own_trace:
        row['opening_market_odds'] = dict(own_trace[0]['odds'])
    own_margin_delta = (fair(own_trace[-1]['odds'])[1] - fair(own_trace[0]['odds'])[1]
                        if len(own_trace) >= 2 else None)
    row.update(selected_margin_pct=selected_margin,
               selected_market_fair_pct=100*selected_fair[best['token']] if selected_fair else None,
               selected_margin_delta_pp=own_margin_delta,
               selected_market_odds=deepcopy(best['odds']) if best['complete'] and row['spec']['kind'] == 'result' and row['period'] == 'ft' else None,
               movement_confirmed=bool(move.get('confirmed')),
               fair_direction_coherent=bool(move.get('fair_direction_coherent')),
               selected_movement={
                   'delta_pct': selected['delta_pct'], 'fair_delta_pp': selected['leg_fair_delta_pp'],
                   'persistence': selected['persistence'], 'reversal': selected['reversal'],
                   'observed_from': selected['observed_from'], 'observed_to': selected['observed_to'],
                   'delta_basis': 'last_leg', 'leg_observed_from': selected['leg_from'],
                   'leg_observed_to': selected['observed_to'],
                   # Retain an already computed, same-book complete-partition
                   # window. delta_pct above remains the post-reversal leg.
                   'price_reference': dict(basis='same_book_complete_partition',
                       bookmaker_id=selected['bookmaker_id'],
                       odd_from=selected['initial'], odd_to=selected['current'],
                       fair_from=selected['fair_initial_pct']/100,
                       fair_to=selected['fair_current_pct']/100,
                       margin_from_pct=selected['margin_initial_pct'],
                       margin_to_pct=selected['margin_current_pct'])
               } if selected else None)
    row['delta_pct'] = selected['delta_pct'] if selected else None
    row['oci_state'] = 'missing' if oci is None else 'neutral' if oci == 0 else 'current'
    if operators:
        row.update(movement_hours=median(o['hours'] for o in operators),
                   persistence=median(o['persistence'] for o in operators),
                   speed_pp_per_hour=median(abs(o['leg_fair_delta_pp'])/o['hours'] for o in operators))

    if cached or allow_cached and best.get('stable_price') and not synthetic:
        mark_stable(row, kickoff)
    else:
        row.pop('cache_source_at', None); row.pop('cache_expires_at', None)
    remember(row)


def study_combo_quotes(payload, meta, as_of):
    """Direct executable combo prices only, outside the official market universe."""
    offers = defaultdict(dict)
    for record in (payload or {}).get('response', []):
        fixture = record.get('fixture') or {}
        updated = record.get('update')
        if (str(fixture.get('id')) != str(meta['fixture_id']) or not valid_prematch_quote(
                updated, record.get('_observed_at') or as_of, as_of, meta['kickoff'])):
            continue
        for book in record.get('bookmakers', []):
            if book.get('id') is None:
                continue
            for bet in book.get('bets', []):
                bid = number(bet.get('id'))
                if bid not in STUDY_RESULT_TOTAL_IDS or normalized(bet.get('name')) != normalized(CATALOG[bid][0]):
                    continue
                for value in bet.get('values', []):
                    spec = parse_value(int(bid), value.get('value'))
                    odd = number(value.get('odd'))
                    if spec and spec.get('line') == 2.5 and spec.get('extra') == 'over' and odd and odd > 1:
                        prices = offers[market_id(spec)].setdefault((str(book['id']), updated), set())
                        prices.add(odd)
    result = {}
    for key, observations in offers.items():
        latest = {}
        for (book, updated), prices in observations.items():
            if book not in latest or stamp(updated) > stamp(latest[book][0]):
                latest[book] = (updated, prices)
        clean = [(next(iter(prices)), book, updated) for book, (updated, prices) in latest.items() if len(prices) == 1]
        if clean:
            odd, book, updated = max(clean)
            result[key] = dict(odd=odd, bookmaker_id=book, updated=updated, observed_at=as_of,
                               closes=[[b, u, as_of, o] for o, b, u in clean])
    return result


def preserve_confirmed_oci(row, history, as_of):
    """Retain confirmed evidence separately from the live quote and decision fields."""
    cutoff = stamp(as_of)
    if not cutoff or not handicap_price_valid(row):
        return
    market = row['id']
    saved = history.get(market)
    candidates = (saved, row.pop('last_confirmed_oci', None))
    observed = row.get('oci_observed_at') or row.get('quote_observed_at')
    if (row.get('quote_status') == 'recent' and row.get('movement_confirmed') is True
            and not row.get('historical_oci') and number(row.get('oci')) is not None and row['oci'] != 0):
        candidates += ({'value': row['oci'], 'observed_at': observed},)
    valid = [item for item in candidates if item and number(item.get('value')) is not None and item['value'] != 0
             and stamp(item.get('observed_at')) and stamp(item['observed_at']) <= cutoff]
    if valid:
        latest = max(valid, key=lambda item: stamp(item['observed_at']))
        row['last_confirmed_oci'] = latest
        if not saved or stamp(latest['observed_at']) >= stamp(saved['observed_at']):
            history[market] = latest


def attach(assessment, payload, state, meta, as_of):
    from gold_competitions import output_allowed
    from refresh_opportunities import captured_prices
    allowed = output_allowed({'fixture': meta})
    ht_half = []
    captured, diagnostics = collect(payload, meta['fixture_id'], as_of, ht_half)
    previous = state.get('matrix_quotes', {}).get(str(meta['fixture_id']))
    if previous and allowed:
        saved = captured_prices(previous, assessment.get('matrix', {}).get('rows', []))
        for key, prior in saved.items():
            fresh = captured.get(key)
            if not fresh:
                captured[key] = {**prior, '_reused_price': True}
    offers = ledger_offers(state, meta['fixture_id'], captured, as_of, meta['kickoff'])
    matrix = assessment['matrix']
    matrix['study_combo_quotes'] = study_combo_quotes(payload, meta, as_of)
    trim_matrix(matrix, as_of, meta['kickoff'])
    existing = {r['id'] for r in matrix['rows']}
    extra = {key: values[0]['spec'] for key, values in offers.items() if key not in existing}
    if extra: matrix['rows'].extend(matrix_rows(assessment, extra))
    from adaptive_calibration import closing_prices, market_of
    fixture = state.get('matrix_quotes', {}).get(str(meta['fixture_id']), {})
    history = fixture.setdefault('confirmed_oci', {}) if allowed else {}
    for row in matrix['rows']:
        prices = offers.get(row['id'], [])
        preserve_confirmed_oci(row, history, as_of)
        analyse_prices(row, prices, as_of, meta['kickoff'], allow_cached=allowed)
        matching = [p for p in prices if p.get('bookmaker_id') == row.get('bookmaker_id')
                    and p.get('bet_id') == row.get('bet_id') and p.get('odd') == row.get('odd')]
        observed = next((p for p in matching if p.get('quote_confirmation') == 'confirmed'), None)
        last = observed or next(iter(matching), {})
        row.update(quote_confirmation='confirmed' if observed else 'unconfirmed', quote_attempted_at=as_of,
                   quote_verified_at=last.get('quote_verified_at') or row.get('quote_verified_at'),
                   quote_changed_at=last.get('quote_changed_at') or row.get('quote_changed_at'))
        from v7_ranked import active as ranked_active
        if (ranked_active(as_of) and row.get('prematch_stable')
                and (not observed or not row.get('oci_observed_at'))):
            row.update(oci=None, oci_state='stale_cleared', delta_pct=None)
        preserve_confirmed_oci(row, history, as_of)
        if prices and market_of(row['spec']):
            closes = closing_prices(prices, prices[0]['token'], as_of, meta['kickoff'])
            if closes:
                row['calibration_closes'] = closes
    from adaptive_pricing import apply_matrix, ht_reference
    reference = ht_reference(assessment, ht_half, as_of, meta.get('kickoff'))
    if reference:
        matrix['calibration_reference'] = reference
    apply_matrix(assessment, meta, as_of)
    matrix['as_of'] = as_of
    matrix['coverage'] = {'modeled_markets': len(matrix['rows']),
        'priced_markets': sum(r['quote_status'] in ('recent', 'cached_stable') for r in matrix['rows']),
        'movement_markets': sum(r.get('oci') is not None and not r.get('prematch_stable') for r in matrix['rows']),
        'categories': dict(Counter(r['category'] for r in matrix['rows'])),
        'adapters': diagnostics}
    matrix['market_notes'] = [
        'Aggio basso: prezzi più competitivi nel campione osservato; liquidità e volumi non misurati.',
        'OCI da variazioni sugli stessi operatori: non prova smart money, disinteresse o informazioni privilegiate.',
        'Conferma e divergenza si riferiscono al mercato esatto; nessun trasferimento automatico alle combo.',
        'Aggio in calo non implica una direzione: servono le variazioni delle probabilità depurate dal margine.']
    annotate(matrix, as_of, assessment)
    return assessment


def expire(assessment, meta, as_of):
    from quote_cache import remember, restore
    from gold_competitions import output_allowed
    allowed = output_allowed({'fixture': meta})
    now, start = stamp(as_of), stamp(meta.get('kickoff'))
    if meta.get('result') or now and start and now >= start: return
    trim_matrix(assessment.setdefault('matrix', {}), as_of, meta.get('kickoff'))
    age = 1 if now and start and 0 < (start-now).total_seconds() <= 10800 else 6
    matrix = assessment.get('matrix', {})
    reference = matrix.get('calibration_reference')
    for row in [*matrix.get('rows', []), *([reference] if reference else [])]:
        at = stamp(row.get('provider_updated_at'))
        remember(row)
        if row.get('quote_status') in ('stale', 'missing', 'cached_stable') or row.get('quote_status') == 'recent' and (not at or not now or not 0 <= (now-at).total_seconds() <= age*3600):
            if restore(row, as_of, meta.get('kickoff'), allowed): continue
            if row.get('quote_status') == 'missing' and not row.get('last_odd') and not row.get('cached_quote'): continue
            row.update(last_odd=row.get('odd') or row.get('last_odd'), odd=None, quote_status='stale', category='no_quote',
                       category_reason='Quota non aggiornata', ev_pct=None, ev_low_pct=None,
                       ev_high_pct=None, oci=None, oci_previous=None, edge_pp=None,
                       margin_pct=None, margin_delta_pp=None, margin_band='unavailable',
                       margin_trend='unavailable', margin_anomaly=False, fair_delta_pp=None,
                       market_fair_pct=None, implied_pct=None, persistence=None,
                       speed_pp_per_hour=None, amplitude_pct=None, paired_books=0,
                       agreeing_books=0, theoretical_value=False,
                       selected_margin_pct=None, selected_margin_delta_pp=None, selected_market_fair_pct=None,
                       selected_movement=None, selected_market_odds=None,
                       movement_confirmed=False, fair_direction_coherent=False,
                       market_behavior='unavailable', stable_value=False)
    from adaptive_pricing import apply_matrix
    apply_matrix(assessment, meta, as_of)
    annotate(assessment.get('matrix', {}), as_of, assessment)

