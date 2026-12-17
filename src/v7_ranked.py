"""Published choices and replayable candidate evidence for the Gold triad."""
import json
from functools import lru_cache
from itertools import product

from lateral_matrix import market_id, specification
from market_scope import COMBO_SPECS, TOTAL_LINES
from v7_probability import finite, stamp

POLICY = 'V7_TRIAD_RANKED_20261214'
START = stamp('2026-12-14T15:24:00Z')
BANDS = {'most_probable': (1.45, 2.15), 'recommended_alternative': (1.85, 3.50),
         'high_odds_shot': (3.00, float('inf'))}
CATALOG = tuple(dict.fromkeys(market_id(s) for s in (
    [specification('total', p, side, line) for p, lines in TOTAL_LINES.items()
     for line in lines for side in ('over', 'under')] +
    [specification('btts', p, side) for p in TOTAL_LINES for side in ('yes', 'no')] +
    [specification('result', 'ft', side) for side in ('1', 'x', '2')] + list(COMBO_SPECS))))


def active(as_of):
    at = stamp(as_of)
    return at is not None and at >= START


def band(role, event, odd):
    if role not in BANDS or event not in CATALOG or not finite(odd):
        return False
    spec = json.loads(event)
    low, high = BANDS[role]
    if spec['kind'] == 'result' and spec['side'] in ('1', '2'):
        high = min(high, 5.)
    # Bruno 17/12/2026: visible Triade below interceptor is goals/sign only.
    if spec['period'] == 'sh' or spec['side'] in ('under', 'no', 'x'):
        return False
    if role == 'high_odds_shot' and spec['period'] == 'ht':
        if spec['kind'] == 'btts' and spec['side'] == 'yes':
            high = 6.50
        elif spec['kind'] == 'total' and spec['side'] == 'over' and spec.get('line') == 2.5:
            high = 7.50
    return low <= odd <= high


def display_status(tier, ev):
    if not finite(ev):
        return 'EV_NON_DISPONIBILE'
    if ev == 0:
        return 'EV_NEUTRO'
    if tier == 'BLU':
        return 'BLU_VALORE' if ev > 0 else 'BLU_OSSERVAZIONE_EV_NEG'
    return 'EV_POSITIVO' if ev > 0 else 'EV_NEGATIVO'


def sort_key(item):
    spec = json.loads(item['event'])
    goal = spec['side'] == 'over' or spec['kind'] == 'btts' and spec['side'] == 'yes'
    # Two-engines arbiter first: true validations decide, the blended
    # probability only breaks ties inside the same validation score.
    arbiter = (item.get('two_engines') or {}).get('score', 0)
    return (-arbiter, -item['probability'], not goal, item['priority'], item['key'])


@lru_cache(maxsize=16384)
def compatible_events(events):
    from v7_decision import is_coherent_with_selected
    specs = [json.loads(e) for e in events]
    # Only 0-0 HT and exactly two second-half goals could satisfy both.
    totals = {(s['period'], s['side'], s.get('line')) for s in specs if s['kind'] == 'total'}
    if ('ft', 'under', 2.5) in totals and ('sh', 'over', 1.5) in totals:
        return False
    return all(is_coherent_with_selected(e, list(events[:i] + events[i+1:])) for i, e in enumerate(events))


def favorite_gap(paths):
    """Diagnostic only. A short 1X2 price does not predict total goals."""
    field = paths.get('field') or {}
    favorite = (paths.get('market') or {}).get('favorite') or {}
    odd, side = favorite.get('odd'), favorite.get('side')
    home = (field.get('lambda_home') or {}).get('ft')
    away = (field.get('lambda_away') or {}).get('ft')
    if not (side in ('1', '2') and all(finite(v) for v in (odd, home, away))
            and 1 < odd <= 1.30 and min(home, away) >= 0 and home + away > 0):
        return False
    return (home if side == '1' else away) <= .55 * (home + away)


@lru_cache(maxsize=4096)
def under_period(event):
    spec = json.loads(event)
    return spec['period'] if spec['kind'] == 'total' and spec['side'] == 'under' else None


def repeated_under(entries):
    periods = [p for c in entries if (p := under_period(c['event']))]
    return (len(periods) != len(set(periods)) or len(periods) >= 3 or
            len(periods) > 1 and any(c.get('favorite_gap') for c in entries))


def coherent(items, *, ordered=True):
    entries = [item for item in items if item]
    events = [item['event'] for item in entries]
    return (not (ordered and repeated_under(entries)) and len(set(events)) == len(events)
            and (not ordered or all(a['probability'] >= b['probability'] for a, b in zip(entries, entries[1:])))
            and compatible_events(tuple(sorted(events))))


def assess_periods(pool):
    """FT convergence is context. Each half still needs its own support."""
    items = [c for group in pool.values() for c in group]
    opened = any(c['market'] == 'confirmed' and c['field'] == 'price'
                 and (s := json.loads(c['event']))['period'] == 'ft'
                 and s['kind'] == 'total' and s['side'] == 'over'
                 and s.get('line') in (2.5, 3.5) for c in items)
    signal = any((c['market'] == 'confirmed' or c['field'] == 'price')
                 and (s := json.loads(c['event']))['period'] == 'ft'
                 and ((s['kind'] == 'total' and s['side'] == 'over' and s.get('line') in (2.5, 3.5))
                      or (s['kind'] == 'btts' and s['side'] == 'yes')) for c in items)
    for c in items:
        s = json.loads(c['event'])
        c.pop('period_support', None)
        c.pop('against_open', None)
        c.pop('pt_focus', None)
        if s['kind'] == 'total' and s['side'] == 'over':
            c['over_period'] = s['period']
        if s['period'] not in ('ht', 'sh') or s['kind'] not in ('total', 'btts'):
            continue
        supported = c['field'] in ('price', 'fair') or c['market'] == 'confirmed'
        if s['side'] in ('under', 'no'):
            c['against_open'] = opened and not (c['field'] == 'price' and c['market'] == 'confirmed')
        elif supported and (signal or c['field'] == 'price' or c['market'] == 'confirmed'):
            c['pt_focus'] = (s['period'] == 'ht' and (s['kind'] == 'btts' or s.get('line') == 1.5)
                             and (signal or (c['field'] == 'price' and c['market'] == 'confirmed'))
                             and not (c.get('two_engines') or {}).get('penalties'))
            c['period_support'] = s['period']
            tracks = c.get('decision', {}).get('independent_tracks')
            if tracks is not None:
                tracks['scenario_note'] = ('Valutazione dei due tempi. '
                                           'La scelta ha anche sostegno specifico ' +
                                           ('nel primo tempo.' if s['period'] == 'ht' else 'nella ripresa.'))


def elect_pool(pool, promotions=None):
    """The same ranking is used before and after the Shadow price filter."""
    pool = {r: [c for c in group if not c.get('against_open')] for r, group in pool.items()}
    def rank(board):
        real = [c for c in board if c]
        prior = [(promotions or {}).get(role, {}) for role in BANDS]
        promoted = [order[c['event']] for c, order in zip(board, prior) if c and c['event'] in order]
        overs = [c['over_period'] for c in real if c.get('over_period') in ('ht', 'sh')]
        repeat = len(overs) - len(set(overs))
        score = sum((c.get('two_engines') or {}).get('score', 0) for c in real)
        # One point at most for a supported early goal scenario, never per slot.
        focus = int(any(c.get('pt_focus') for c in real))
        return (-len(real), -score + repeat - focus, repeat, -focus,
                -len(promoted), sum(promoted),
                -len({c['period_support'] for c in real if c.get('period_support')}),
                -int(any(c.get('period_support') == 'ht' for c in real)),
                -sum(c['market'] == 'confirmed' for c in real),
                -sum(c['field'] == 'price' for c in real), -sum(c['field'] == 'fair' for c in real),
                tuple(sort_key(c) if c else (1, 1, True, 999, '') for c in board))
    return dict(zip(BANDS, min((b for b in product(*([None, *pool.get(r, [])] for r in BANDS))
                                if coherent(b)), key=rank)))


def alternatives(pool, board):
    ranked = {r: [c] if c else [] for r, c in board.items()}
    def fits(role, candidate):
        if not coherent([*ranked[role], candidate], ordered=False):
            return False
        groups = [[candidate] if r == role else ranked[r] or [None] for r in BANDS]
        return all(coherent(b) for b in product(*groups))

    for role, first in board.items():
        if not first:
            # NO BET official: gated candidates stay visible as alternatives
            # with their label, judged and measured instead of hidden.
            for c in sorted(pool[role], key=sort_key):
                if fits(role, c):
                    ranked[role].append(c)
                    if len(ranked[role]) == 2:
                        break
            continue
        for c in sorted(pool[role], key=sort_key):
            if c['probability'] > first['probability'] or any(p['event'] == c['event'] for p in ranked[role]):
                continue
            # Any combination visible through the three independent controls must be coherent.
            if fits(role, c):
                ranked[role].append(c)
                if len(ranked[role]) == 3:
                    break
    return ranked


def observed_quote(source):
    return (source.get('quote_source') not in ('asian_halfline', 'synthetic_combo')
            and (source.get('spec') or {}).get('kind') not in ('asian_total', 'handicap', 'dnb')
            and source.get('quote_confirmation') == 'confirmed')


def home_price_group(row, kickoff):
    """Two reads of the same home 1X2 contract before kickoff, from one operator."""
    q = (row or {}).get('quote') or {}
    start, end, ko = (stamp(x) for x in (q.get('first_observed_at'), q.get('quote_verified_at') or q.get('quote_observed_at'), kickoff))
    first, last = q.get('first_odd'), (row or {}).get('odd')
    book = q.get('bookmaker_id')
    if str(q.get('first_bookmaker_id', book)) != str(book):
        return None
    partition = q.get('odds_1x2') or {}
    if set(partition) != {'1','x','2'} or not all(finite(v) for v in partition.values()) or last != partition['1'] or last >= min(partition['x'], partition['2']):
        return None
    if (not start or not end or not ko or not start < end < ko or book is None
            or q.get('confirmation') != 'confirmed' or not finite(first) or not finite(last) or last <= 1):
        return None
    if not 1.50 <= first <= 1.70 and not 1.50 <= last <= 1.70:
        return None
    group = 'down' if last <= .98 * first + 1e-10 else 'up' if last >= 1.02 * first - 1e-10 else 'stable'
    return dict(group=group, opening_in_range=1.50 <= first <= 1.70, final_in_range=1.50 <= last <= 1.70,
                first=first, last=last, first_at=q['first_observed_at'], last_at=end.isoformat(),
                bookmaker_id=book, bookmaker=q.get('bookmaker'), contract=q.get('bet_id'))


def field_signals(assessment):
    from context_analysis import field_lambdas_without_peak
    profiles = assessment.get('profiles') or {}
    peaks = field_lambdas_without_peak(profiles)
    rates = assessment.get('rates') or {}
    signals = {}
    for period in ('ft', 'ht', 'st'):
        teams = {}
        for side in ('home', 'away'):
            profile = (profiles.get(side) or {}).get('for_' + period) or {}
            key = side + '_' + period
            full, cut = rates.get(key), peaks.get(key)
            mean, without = profile.get('mean'), profile.get('without_peak')
            teams[side] = {**{k: profile.get(k) for k in ('sample', 'drought', 'pressure', 'shots_mean', 'under_conversion')},
                           'lambda_statistics_first': full, 'field_lambdas_without_peak': cut,
                           'lambda_difference': full-cut if finite(full) and finite(cut) else None,
                           'without_peak_ratio': without/mean if finite(mean) and mean > 0 and finite(without) else None}
        signals[period] = teams
    return signals
