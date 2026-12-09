"""Read-only weekend shortlist from sealed Gold publications and settled V7 audit data."""

import argparse
from collections import Counter, defaultdict
from datetime import timedelta
import json
from math import isclose, sqrt
from pathlib import Path

import ijson

from adaptive_calibration import MIN_N, MIN_N_MACRO, PRIOR, WINDOW, cohort
from audit_storage import open_verified_json, read_store
from lateral_matrix import market_id, settle_spec
from matrix_quotes import partition
from multimarket_model import fair, stamp
from quote_sources import fresh, prematch_observation
from v7_archive import ROME, checked_score, valid_snapshot
from v7_decision import GG, GOAL, SIGNAL_ROLES, canonical, fingerprint, stored_offers
from v7_probability import finite, movement_relation, price_identity, price_usable, utc


PROTOCOL = 'v7-weekend-shortlist-v1'
REASONS = {
    'ambiguous_kickoff': 'Orari di inizio discordanti',
    'conflicting_publications': 'Fotografie prematch discordanti allo stesso orario',
    'no_bet': 'La Triade non ha selezionato un contratto',
    'no_executable_offer': 'Proposta Studio oppure quota non verificabile al momento del report',
    'stale_quote': 'Aggiornamento del bookmaker fuori dalla finestra di freschezza',
    'unsupported_statistics': 'Statistiche del periodo insufficienti o senza data verificabile',
    'no_binary_same_book_price': 'Contratto o probabilità fair non confrontabili con la quota',
    'below_break_even': 'Probabilità del modello sotto o alla soglia della quota',
    'price_uncertainty': 'La stima prudente non supera la soglia della quota',
    'insufficient_history': 'Campione storico insufficiente per mercato e fascia quota',
    'historical_uncertainty': 'La frequenza storica prudente non supera la soglia media delle quote',
    'same_fixture': 'Una scelta con evidenza più forte copre già la partita',
    'shortlist_limit': 'Oltre le prime tre scelte della ricerca',
    'fair_falling': 'La probabilità fair del bookmaker è scesa nella finestra osservata',
    'market_reversal': 'Il movimento fair ha cambiato direzione',
}


def probability(value):
    return finite(value) and 0 <= value <= 1


def binary_market(spec):
    if spec['kind'] in ('result', 'btts'):
        return True
    line = spec.get('line')
    return spec['kind'] in ('total', 'asian_total') and finite(line) and line % 1 == .5


def observed_partition(point, spec, captured, kickoff):
    _, side, expected = partition(spec)
    odds = point.get('odds') or {}
    updated, seen = point.get('provider_updated_at'), point.get('observed_at')
    if (expected is None or odds.keys() != expected
            or not all(finite(value) and value > 1 for value in odds.values())
            or not prematch_observation(updated, seen, captured, kickoff)):
        return None
    probabilities, margin = fair(odds)
    if not finite(margin) or not 0 <= margin <= 30:
        return None
    return {'at': utc(updated), 'seen_at': utc(seen), 'odd': odds[side],
            'fair': probabilities[side], 'margin_pct': margin}


def current_partition(spec, source, measurement, captured, kickoff):
    pair = measurement.get('partitions') or {}
    if (pair.get('bookmaker_id') is None or str(pair['bookmaker_id']) != str(source.get('bookmaker_id'))
            or pair.get('bet_id') is not None and str(pair['bet_id']) != str(source.get('bet_id'))
            or pair.get('spec') and canonical(pair['spec']) != spec):
        return None
    end = observed_partition(pair.get('current') or {}, spec, captured, kickoff)
    if (end and end['odd'] == source.get('odd')
            and stamp(end['at']) == stamp(source.get('provider_updated_at'))
            and stamp(end['seen_at']) == stamp(source.get('quote_observed_at'))
            and isclose(end['fair'], source['selected_market_fair_pct'] / 100, abs_tol=1e-8)):
        return end
    return None


def paired_move(spec, source, measurement, end, evidence, captured, kickoff):
    """Compare two distinct provider updates from the same complete partition."""
    start = observed_partition((measurement.get('partitions') or {}).get('opening') or {},
                               spec, captured, kickoff)
    if (not start or not end or stamp(start['at']) >= stamp(end['at'])
            or stamp(start['seen_at']) > stamp(end['seen_at'])):
        return {'status': 'unavailable'}
    delta = end['fair'] - start['fair']
    movement = {'status': 'verified', 'bookmaker_id': source['bookmaker_id'],
                'from': start, 'to': end, 'fair_change_pp': 100 * delta,
                'margin_change_pp': end['margin_pct'] - start['margin_pct'],
                'direction': 'up' if delta > 1e-9 else 'down' if delta < -1e-9 else 'flat',
                'last_leg': None, 'comparable_books': None, 'agreeing_books': None,
                'persistence': None, 'reversal': None}
    leg = movement_relation(source, captured)
    if leg['status'] == 'verified':
        movement.update(last_leg=leg, comparable_books=source.get('paired_books'),
                        agreeing_books=source.get('agreeing_books'), persistence=source.get('persistence'))
        if type((source.get('selected_movement') or {}).get('reversal')) is bool:
            movement['reversal'] = source['selected_movement']['reversal']
    middle = archived_intermediate(source.get('spec') or spec, source, evidence, captured, kickoff)
    if middle and stamp(start['at']) < stamp(middle['at']) < stamp(end['at']):
        earlier, later = middle['fair'] - start['fair'], end['fair'] - middle['fair']
        if abs(earlier) > 1e-9 and abs(later) > 1e-9:
            movement['reversal'] = earlier * later < 0
        movement['intermediate'] = middle
    return movement


def archived_intermediate(spec, source, evidence, captured, kickoff):
    points = evidence.get('intermediate') or {}
    if not points or stamp(evidence.get('captured_at')) != captured:
        return None
    if fingerprint({k: v for k, v in evidence.items() if k != 'sha256'}) != evidence.get('sha256'):
        return None
    group, _, _ = partition(spec)
    suffix = f"{source.get('bet_id')}|{group}|{source['bookmaker_id']}"
    sources = [k for k in (evidence.get('groups') or {}) if k == suffix or k.endswith('|' + suffix)]
    if len(sources) != 1:
        return None
    point = points.get(sources[0]) or {}
    if point.get('complete') is True and point.get('executable') is True:
        return observed_partition({'odds': point.get('prices'), 'provider_updated_at': point.get('provider_at'),
                                   'observed_at': point.get('at')}, spec, captured, kickoff)
    return None


def odds_band(market, odd):
    return cohort(market, odd, 'all').rsplit('|', 2)[1]


def historical_samples(archives, cutoff):
    """Use only score observations dated before the shortlist cutoff and bound to the forecast."""
    possible, kickoffs, conflicts = defaultdict(list), defaultdict(set), set()
    today = cutoff.astimezone(ROME).date()
    for data in archives:
        for fid, fixture in (data.get('fixtures') or {}).items():
            if fixture.get('kickoff_conflict'):
                conflicts.add(str(fid))
        for sample in data.get('samples', []):
            fid = str(sample.get('fixture_id'))
            fixture = (data.get('fixtures') or {}).get(fid) or {}
            captured, kickoff, observed = map(stamp, (sample.get('captured_at'), sample.get('kickoff'),
                                                       sample.get('observed_at')))
            if not (captured and kickoff and observed and captured < kickoff < observed <= cutoff
                    and 0 < (today - kickoff.astimezone(ROME).date()).days <= WINDOW
                    and sample.get('date') == kickoff.astimezone(ROME).date().isoformat()):
                continue
            kickoffs[fid].add(kickoff)
            if not (sample.get('supported') is True
                    and fixture.get('status') == 'settled' and stamp(fixture.get('kickoff')) == kickoff
                    and stamp(fixture.get('captured_at')) == captured and sample.get('forecast_sha256')
                    and fixture.get('forecast_sha256') == sample['forecast_sha256']):
                continue
            price = sample.get('audit') or {}
            spec = canonical(json.loads(sample['market']))
            prices = price.get('partitions') or {}
            point = prices.get('current') or {}
            current = observed_partition(point, spec, captured, kickoff) if binary_market(spec) else None
            result = checked_score(fixture.get('result') or {})
            result_at = stamp(result.get('provider_observed_at')) if result.get('provider_observed_at') else observed
            weights = settle_spec(spec, result) if result.get('status') == 'FT' else None
            if (not current or prices.get('bookmaker_id') is None or price.get('quote_usable') is not True
                    or not fresh(current['at'], captured, kickoff)
                    or price.get('odd') != current['odd'] or stamp(fixture.get('observed_at')) != observed
                    or not result_at or not kickoff < result_at <= observed
                    or result.get('provider_kickoff') and stamp(result['provider_kickoff']) != kickoff
                    or not probability(sample.get('calibrated')) or not probability(sample.get('fair'))
                    or not isclose(current['fair'], sample['fair'], abs_tol=1e-8)
                    or weights not in ((0, 1), (1, 0)) or sample.get('outcome') != weights[0]):
                continue
            market = market_id(spec)
            possible[fid, market].append({'fixture_id': fid, 'market': market, 'date': sample['date'],
                 'captured_at': utc(captured), 'observed_at': utc(observed), 'forecast_sha256': sample['forecast_sha256'],
                 'outcome': int(weights[0]), 'calibrated': sample['calibrated'], 'fair': sample['fair'], 'odd': current['odd']})
    samples = []
    for (fid, _), group in possible.items():
        if fid in conflicts or len(kickoffs[fid]) != 1 or len({r['outcome'] for r in group}) != 1:
            continue
        newest = max(r['captured_at'] for r in group)
        last = [r for r in group if r['captured_at'] == newest]
        if len({(r['forecast_sha256'], r['odd'], r['calibrated'], r['fair']) for r in last}) == 1:
            samples.append(min(last, key=lambda r: r['observed_at']))
    return sorted(samples, key=lambda r: (r['fixture_id'], r['market']))


def lower_hit_rate(n, wins):
    share, z = wins / n, 1.959963984540054
    correction = 1 + z * z / n
    return (share + z * z / (2 * n) - z * sqrt((share * (1 - share) + z * z / (4 * n)) / n)) / correction


def historical_groups(samples):
    overall, specific = defaultdict(list), defaultdict(list)
    for r in samples:
        overall[r['market']].append(r)
        specific[r['market'], odds_band(r['market'], r['odd'])].append(r)
    return overall, specific


def history_for(groups, market, odd, model):
    overall, specific = groups
    band = odds_band(market, odd)
    parent, local = overall.get(market, []), specific.get((market, band), [])
    parent_n, n = len(parent), len(local)
    supported = parent_n >= MIN_N and n >= MIN_N_MACRO
    residual = lambda group: sum(r['outcome'] - r['calibrated'] for r in group)
    parent_offset = residual(parent) / (parent_n + PRIOR)
    offset = (residual(local) + PRIOR * parent_offset) / (n + PRIOR)
    wins = sum(r['outcome'] for r in local)
    return {'market': market, 'band': band, 'n': n, 'market_n': parent_n, 'wins': wins,
            'history_from': min((r['date'] for r in local), default=None),
            'history_to': max((r['date'] for r in local), default=None),
            'mean_break_even': sum(1 / r['odd'] for r in local) / n if n else None,
            'hit_rate_lower_95': lower_hit_rate(n, wins) if n else None,
            'minimum_band_n': MIN_N_MACRO, 'minimum_market_n': MIN_N, 'supported': supported,
            'shrinkage_prior': PRIOR, 'band_weight': n / (n + PRIOR),
            'shadow_probability': max(0., min(1., model + offset)) if parent else None}


def field_evidence(v7):
    samples = (v7.get('measurement') or {}).get('statistics_samples') or {}
    fields = ('sample', 'context_sample', 'mean', 'without_peak', 'xg_basis', 'xg_sample', 'xg_mean')
    form = {side: {key: {k: row.get(k) for k in fields} for key, row in (samples.get(side) or {}).items()}
            for side in ('home', 'away')}
    return {'statistics_at': v7.get('statistics_at'), 'form': form,
            'opponent_strength': 'unavailable', 'opponent_strength_adjusted': False}


def publication_fingerprint(record, snapshot, *, all_markets=False):
    """Compare only prematch evidence used by the report when publications tie."""
    matrix = record['multimarket']['matrix']
    targets = {market.get('source_market_id') for key, market in (snapshot.get('markets') or {}).items()
               if key in (GOAL['over15_ht'], GG)}
    targets.update(pick.get('source_market_id') for pick in (snapshot.get('triad') or {}).values() if pick)
    fields = ('id', 'spec', 'bet_id', 'odd', 'bookmaker', 'bookmaker_id', 'quote_status',
              'quote_executable', 'quote_observed_at', 'provider_updated_at', 'selected_margin_pct',
              'selected_market_fair_pct', 'probability_model', 'prematch_stable', 'selected_movement',
              'paired_books', 'agreeing_books', 'persistence')
    source_rows = [{key: row.get(key) for key in fields} for row in matrix.get('rows', [])
                   if all_markets or row['id'] in targets]
    return fingerprint({'forecast': snapshot['sha256'], 'fixture': record['fixture'],
                        'sources': sorted(fingerprint(row) for row in source_rows),
                        'observations': record.get('v7_quote_evidence')})


def forecast_candidates(records, now, day, *, all_markets=False):
    eligible, kickoffs = defaultdict(list), defaultdict(set)
    for record in records:
        if not record.get('publication_snapshot') or record.get('retrospective'):
            continue
        f = record.get('fixture') or {}
        at, kickoff = stamp(record.get('captured_at')), stamp(f.get('kickoff'))
        if not (at and kickoff and at <= now and at < kickoff and f.get('fixture_id') is not None):
            continue
        assessment = record.get('multimarket') or {}
        snapshot = (assessment.get('matrix') or {}).get('v7') or {}
        if not valid_snapshot(snapshot, f, at):
            continue
        fid = str(f['fixture_id'])
        kickoffs[fid].add(kickoff)
        if now < kickoff and kickoff.astimezone(ROME).date() == day:
            eligible[fid].append((at, stamp(snapshot['captured_at']), record, snapshot))
    for fid, group in sorted(eligible.items()):
        at, captured = max((a, c) for a, c, _, _ in group)
        newest = [(r, s) for a, c, r, s in group if (a, c) == (at, captured)]
        record, snapshot = newest[0]
        if len(kickoffs[fid]) != 1 or (len(newest) > 1 and len({publication_fingerprint(r, s, all_markets=all_markets)
                                                            for r, s in newest}) != 1):
            reason = 'ambiguous_kickoff' if len(kickoffs[fid]) != 1 else 'conflicting_publications'
            match = min((r['fixture'].get('match') or '' for r, _ in newest))
            yield None, None, {'fixture_id': fid, 'match': match, 'reason': reason}
        else:
            yield record, snapshot, None


def evaluate_offer(role, pick, source, record, snapshot, history, now):
    f = record['fixture']
    row = snapshot['markets'][pick['market_id']]
    spec = canonical(json.loads(pick['market_id']))
    event, odd, p = market_id(spec), pick['odd'], pick['probability']
    basis = (row.get('pricing_evidence') or {}).get('basis')
    at, kickoff = stamp(snapshot['captured_at']), stamp(f['kickoff'])
    basic = {'fixture_id': str(f['fixture_id']), 'match': f.get('match') or f"{f.get('home')} – {f.get('away')}",
             'league': f.get('league'), 'kickoff': utc(f['kickoff']), 'role': role, 'market': event,
             'label': pick.get('label'), 'tier': pick.get('tier'), 'odd': odd, 'model_probability': p,
             'quote': {k: source.get(k) for k in ('bookmaker', 'bookmaker_id', 'bet_id', 'quote_status',
                                                 'quote_executable', 'provider_updated_at', 'quote_observed_at')},
             'model_configuration': ((snapshot.get('measurement') or {}).get('config_sha256')),
             'forecast_sha256': snapshot['sha256'], 'captured_at': snapshot['captured_at'], 'published_at': record['captured_at']}
    if not (binary_market(spec) and basis == 'binary' and probability(p)
            and same_frozen_quote(row, source) and price_identity(source)
            and source.get('spec') and market_id(canonical(source['spec'])) == event
            and probability(row.get('fair')) and isclose(row['fair'], source['selected_market_fair_pct'] / 100, abs_tol=1e-8)):
        return {**basic, 'reason': 'no_binary_same_book_price', 'badges': ['Non confrontabile']}
    measurement = ((snapshot.get('measurement') or {}).get('markets') or {}).get(pick['market_id']) or {}
    end = current_partition(spec, source, measurement, at, kickoff)
    if not end:
        return {**basic, 'reason': 'no_binary_same_book_price', 'badges': ['Non confrontabile']}
    move = paired_move(spec, source, measurement, end, record.get('v7_quote_evidence') or {}, at, kickoff)
    if move.get('last_leg') and finite(source.get('oci')):
        oci_at = stamp(source.get('oci_observed_at'))
        if oci_at and oci_at <= at:
            move.update(oci=source['oci'], oci_observed_at=utc(oci_at))
    recent = fresh(source['provider_updated_at'], now, kickoff)
    when = stamp(snapshot.get('statistics_at'))
    field = field_evidence(snapshot) if when and when <= at else field_evidence({})
    band = history_for(history, event, odd, p)
    needed = 1 / odd
    low = (1 + row['ev_low']) / odd if finite(row.get('ev_low')) else None
    low = min(p, low) if probability(low) else None
    challenges = []
    if not recent:
        challenges.append('stale_quote')
    if not row.get('supported') or not field['statistics_at'] or not probability(row.get('statistics')):
        challenges.append('unsupported_statistics')
    if p <= needed:
        challenges.append('below_break_even')
    elif low is None or low <= needed:
        challenges.append('price_uncertainty')
    if not band['supported']:
        challenges.append('insufficient_history')
    elif band['hit_rate_lower_95'] <= band['mean_break_even']:
        challenges.append('historical_uncertainty')
    badges = ['Quote stantie'] if not recent else []
    if move['status'] == 'unavailable':
        badges.append('Movimento non confrontabile')
    if not band['supported'] or 'unsupported_statistics' in challenges:
        badges.append('Dati incompleti')
    warnings = []
    if move.get('direction') == 'down':
        warnings.append('fair_falling')
    if move.get('reversal') is True:
        warnings.append('market_reversal')
    return {**basic, 'market_probability': row['fair'], 'break_even': needed, 'estimated_edge_pp': 100 * (p - needed),
            'vs_fair_pp': 100 * (p - row['fair']), 'prudent_probability': low,
            'prudent_edge_pp': 100 * (low - needed) if low is not None else None,
            'field_probability': row.get('statistics') if field['statistics_at'] else None,
            'historical_evidence': band, 'field_evidence': field,
            'movement': move, 'badges': badges, 'contra_signals': challenges + warnings,
            'reason': challenges[0] if challenges else None}


def same_frozen_quote(row, source):
    quote = row.get('quote') or {}
    return bool(quote.get('bookmaker_id') is not None and str(quote['bookmaker_id']) == str(source.get('bookmaker_id'))
                and all(stamp(quote.get(key)) is not None and stamp(quote[key]) == stamp(source.get(key))
                        for key in ('provider_updated_at', 'quote_observed_at')))


def first_half_observations(record, snapshot):
    """Freeze both target markets even when the official Triade skipped them."""
    matrix, f = record['multimarket']['matrix'], record['fixture']
    sources = {row['id']: row for row in matrix.get('rows', [])}
    traces = (snapshot.get('measurement') or {}).get('markets') or {}
    at, kickoff = stamp(snapshot['captured_at']), stamp(f['kickoff'])
    statistics_at = stamp(snapshot.get('statistics_at'))
    prices = {}
    for event in (GOAL['over15_ht'], GG):
        row = (snapshot.get('markets') or {}).get(event) or {}
        source = sources.get(row.get('source_market_id')) or {}
        spec, measurement = json.loads(event), traces.get(event) or {}
        if source and not (price_usable(source, at, kickoff) and same_frozen_quote(row, source) and price_identity(source)):
            prices[event] = {'status': 'unavailable'}
            continue
        if not source:
            # Reduced Gold exports keep only selected matrix rows. The
            # checksum-sealed V7 measurement is sufficient for observation.
            if measurement.get('quote_usable') is not True or not probability(row.get('fair')):
                prices[event] = {'status': 'unavailable'}
                continue
            source = {**(row.get('quote') or {}), 'odd': row.get('odd'), 'spec': spec,
                      'selected_market_fair_pct': 100 * row['fair'],
                      'bet_id': (measurement.get('partitions') or {}).get('bet_id')}
            prices_source = 'archived_v7_partition'
        else:
            prices_source = 'verified_matrix'
        end = current_partition(spec, source, measurement, at, kickoff)
        if not end or not probability(row.get('fair')) or not isclose(end['fair'], row['fair'], abs_tol=1e-8):
            prices[event] = {'status': 'non_comparable'}
            continue
        move = paired_move(spec, source, measurement, end, record.get('v7_quote_evidence') or {}, at, kickoff)
        prices[event] = {'status': 'captured', 'source': prices_source, 'bookmaker': source.get('bookmaker'), 'odd': source['odd'],
                         'updated': source['provider_updated_at'], 'fresh': fresh(source['provider_updated_at'], at, kickoff),
                         'model_probability': row.get('calibrated'),
                         'field_probability': row.get('statistics') if statistics_at and statistics_at <= at else None,
                         'fair': end['fair'], 'break_even': 1 / source['odd'], 'movement': move}
    moves = [price.get('movement') or {} for price in prices.values()]
    joined = all(move.get('status') == 'verified' for move in moves)
    return {'fixture_id': str(f['fixture_id']), 'forecast_sha256': snapshot['sha256'],
            'kickoff': utc(kickoff), 'captured_at': utc(at), 'markets': prices,
            'both_pt_probabilities_up': all(m['fair_change_pp'] >= .5 for m in moves) if joined else None}


def shortlist(records, archives, as_of, day):
    now = stamp(as_of)
    if now is None:
        raise ValueError('The shortlist requires a timezone-aware cutoff')
    return shortlist_from_history(records, historical_samples(archives, now), now, day)


def shortlist_from_history(records, historic, now, day):
    """Apply the same rules to a previously verified historical sample."""
    history = historical_groups(historic)
    proposals, excluded, eligible, monitored = [], [], [], []
    for record, snapshot, invalid in forecast_candidates(records, now, day):
        if invalid:
            excluded.append(invalid)
            continue
        f, assessment = record['fixture'], record['multimarket']
        monitored.append(first_half_observations(record, snapshot))
        offers = {role: (pick, source) for role, pick, source in stored_offers(assessment, f, utc(now))}
        published = {role: source for role, _, source in stored_offers(assessment, f, record['captured_at'])}
        for role in SIGNAL_ROLES:
            if role in offers:
                candidate = evaluate_offer(role, *offers[role], record, snapshot, history, now)
                (excluded if candidate['reason'] else eligible).append(candidate)
            else:
                saved = (snapshot.get('triad') or {}).get(role) or {}
                modeled = snapshot['markets'].get(saved.get('market_id')) or {}
                reason = 'no_bet' if not saved.get('market_id') or saved.get('tier') == 'NO_BET' else 'no_executable_offer'
                badges = ['Quota da verificare'] if reason == 'no_executable_offer' else []
                original = published.get(role)
                if original and not fresh(original['provider_updated_at'], now, f['kickoff']):
                    reason, badges = 'stale_quote', ['Quote stantie']
                stats_at = stamp(snapshot.get('statistics_at'))
                field = field_evidence(snapshot) if stats_at and stats_at <= stamp(snapshot['captured_at']) else None
                excluded.append({'fixture_id': str(f['fixture_id']), 'match': f.get('match'), 'role': role,
                                 'label': saved.get('label'), 'market': saved.get('market_id'),
                                 'model_probability': modeled.get('calibrated'),
                                 'field_probability': modeled.get('statistics') if field else None, 'field_evidence': field,
                                 'model_configuration': ((snapshot.get('measurement') or {}).get('config_sha256')),
                                 'kickoff': utc(f['kickoff']), 'captured_at': snapshot['captured_at'],
                                 'published_at': record['captured_at'],
                                 'reason': reason, 'gold_reason': saved.get('no_bet_reason'), 'badges': badges,
                                 'odd': original.get('odd') if original else None,
                                 'quote': {k: original.get(k) for k in ('bookmaker', 'bookmaker_id', 'bet_id', 'quote_status',
                                           'quote_executable', 'provider_updated_at', 'quote_observed_at')} if original else {},
                                 'forecast_sha256': snapshot['sha256']})
    ranked = sorted(eligible, key=lambda r: (-r['prudent_edge_pp'], -r['historical_evidence']['n'],
                                            r['kickoff'], r['fixture_id'], r['market']))
    used = set()
    for row in ranked:
        if row['fixture_id'] in used or len(proposals) >= 3:
            excluded.append({**row, 'reason': 'same_fixture' if row['fixture_id'] in used else 'shortlist_limit'})
            continue
        used.add(row['fixture_id'])
        proposals.append({**row, 'reason': 'Stima prudente sopra la soglia e frequenza storica compatibile con la fascia.'})
    counts = dict(sorted(Counter(r['reason'] for r in excluded).items()))
    result = {'protocol': PROTOCOL, 'status': 'experimental', 'as_of': utc(now), 'date': day.isoformat(),
              'historical_contracts': len(historic), 'historical_fixtures': len({r['fixture_id'] for r in historic}),
              'first_half_observations': monitored,
              'proposals': proposals, 'excluded': excluded, 'excluded_by_reason': counts,
              'empty_reason': (None if proposals else
                               'Nessuna candidata supera tutti i criteri con evidenza prematch disponibile.' if excluded else
                               'Nessuna fotografia prematch utilizzabile per questa giornata.')}
    return {**result, 'sha256': fingerprint(result)}


def markdown(report):
    def pct(p):
        return 'n.d.' if p is None else f'{100*p:.2f}%'.replace('.', ',')

    lines = [f"# Shortlist sperimentale Gold · {report['date']}", '',
             f"Rilevazione {stamp(report['as_of']).astimezone(ROME):%d/%m/%Y %H:%M} · {report['historical_fixtures']} gare storiche confrontabili.", '']
    for r in report['proposals']:
        book, band, form, move = (r[k] for k in ('quote', 'historical_evidence', 'field_evidence', 'movement'))
        lines += [f"## {r['match']} · {r['label']}", '',
                  f"{r['league']} · {stamp(r['kickoff']).astimezone(ROME):%H:%M} · {book['bookmaker']} {r['odd']:.2f} · aggiornamento {stamp(book['provider_updated_at']).astimezone(ROME):%d/%m %H:%M}.", '',
                  f"V7 {pct(r['model_probability'])}. Campo {pct(r['field_probability'])}. Fair {pct(r['market_probability'])}. Pareggio {pct(r['break_even'])}. Vantaggio stimato {r['estimated_edge_pp']:+.2f} punti.", '',
                  f"Scenario prudente V7 {pct(r['prudent_probability'])}, vantaggio {r['prudent_edge_pp']:+.2f} punti.", '',
                  f"Fascia {band['band']} · {band['n']} gare, {band['wins']} esiti centrati · limite inferiore al 95% {pct(band['hit_rate_lower_95'])} · dal {band['history_from']} al {band['history_to']}.", '']
        for side, name in (('home', 'Casa'), ('away', 'Trasferta')):
            stats = form['form'][side].get('for_ft') or {}
            limited = stats.get('xg_mean')
            xg = f"{limited:.2f} su {stats.get('xg_sample')} gare" if finite(limited) else 'n.d.'
            goals = stats.get('without_peak')
            attack = f"{goals:.2f}" if finite(goals) else 'n.d.'
            lines.append(f"- {name} · {stats.get('sample', 0)} precedenti, media gol FT depurata dei picchi {attack}, xG {xg}.")
        lines += ['', 'Forza dei precedenti avversari priva di stima prematch verificabile.', '']
        if move['status'] == 'verified':
            start, end = [stamp(move[k]['at']).astimezone(ROME) for k in ('from', 'to')]
            operators = move['comparable_books'] if move['comparable_books'] is not None else 'n.d.'
            agree = move['agreeing_books'] if move['agreeing_books'] is not None else 'n.d.'
            inversion = 'sì' if move['reversal'] is True else 'assente' if move['reversal'] is False else 'n.d.'
            lines += [f"Fair {move['fair_change_pp']:+.2f} punti dal {start:%d/%m %H:%M} al {end:%d/%m %H:%M}. Aggio {move['margin_change_pp']:+.2f} punti. Ultima finestra multi-book {operators} comparabili, {agree} concordi. Inversione {inversion}.", '']
        if r['contra_signals']:
            lines += ['. '.join(REASONS[code] for code in r['contra_signals']) + '.', '']
        if r['badges']:
            lines += [' · '.join(r['badges']), '']
        lines += [r['reason'], f"Fotografia `{r['forecast_sha256']}`.", '']
    if report['empty_reason']:
        lines += [report['empty_reason'], '']
    lines += ['## Esclusioni', '']
    lines.extend(f'- {REASONS.get(code, code)} · {n}' for code, n in report['excluded_by_reason'].items())
    return '\n'.join(lines) + '\n'


def read_publications(paths):
    for path in paths:
        with open_verified_json(path) as stream:
            for _, record in ijson.kvitems(stream, 'analysis_updates', use_float=True):
                yield record


def main():
    from datetime import date

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--journal', type=Path, action='append', required=True)
    parser.add_argument('--history', type=Path, required=True)
    parser.add_argument('--as-of', required=True)
    parser.add_argument('--date', type=date.fromisoformat, required=True)
    parser.add_argument('--format', choices=('json', 'markdown'), default='json')
    args = parser.parse_args()
    now = stamp(args.as_of)
    if now is None:
        parser.error('--as-of must include a timezone')
    today = now.astimezone(ROME).date()
    archives = (read_store(args.history / f'prematch_{today-timedelta(days=days)}_v7.json', {})
                for days in range(1, WINDOW + 1))
    report = shortlist(read_publications(args.journal), archives, args.as_of, args.date)
    print(markdown(report) if args.format == 'markdown' else json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
