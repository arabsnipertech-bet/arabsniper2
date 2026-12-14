"""Settlement and prospective controls on the published candidate evidence."""
import json
from collections import defaultdict

from lateral_matrix import settle_spec
from market_scope import JOINT_KINDS
from v7_probability import finite
from v7_ranked import BANDS, POLICY, elect_pool

PROFILES = {'base': (240, 6.5), 'entro_60_min': (60, 6.5), 'margine_8': (240, 8.)}


def settlement(pick, result):
    key, price = pick.get('market_id'), pick.get('odd')
    state, pnl = 'no_bet', 0.
    if key:
        state, pnl = 'pending', None
        if not finite(price) or price <= 1:
            state = 'unpriced'
        elif result.get('status') in ('CANC', 'ABD', 'AWD', 'WO'):
            state, pnl = 'void', 0.
        elif result.get('status') in ('FT', 'AET', 'PEN'):
            weights = settle_spec(json.loads(key), result)
            if weights is None:
                state = 'ungradable'
            else:
                win, loss = weights
                pnl = win*(price-1)-loss
                state = 'won' if pnl > 0 else 'lost' if pnl < 0 else 'void'
    return {'market_id': key, 'odd': price, 'status': state, 'net_units': pnl}


def sample(snapshot, key):
    spec = json.loads(key)
    periods = ('ft', 'ht') if spec['kind'] in JOINT_KINDS else (spec['period'],)
    signals = snapshot.get('unused_field_signals') or {}
    for period in periods:
        required_period = 'ht' if period == 'sh' else period
        n = [(signals.get(required_period, {}).get(side) or {}).get('sample') for side in ('home', 'away')]
        if any(not finite(v) for v in n):
            return None
        if min(n) < (6 if required_period == 'ft' else 4):
            return False
    return True


def qualifies(snapshot, key, age_limit, margin_limit):
    row = snapshot['markets'].get(key) or {}
    price = row.get('quote') or {}
    age, margin, ev = price.get('quote_age_minutes'), (row.get('features') or {}).get('margin_pct'), row.get('ev')
    if not all(finite(v) for v in (age, margin, ev)) or sample(snapshot, key) is None:
        return None
    return (price.get('confirmation') == 'confirmed' and 0 <= age <= age_limit and 0 <= margin <= margin_limit
            and ev >= 0 and sample(snapshot, key))


def studies(snapshot, result):
    triad = snapshot.get('triad') or {}
    markets = snapshot.get('markets') or {}
    provenance = snapshot.get('ranked_policy') == POLICY
    data = {}
    for role in BANDS:
        pick = triad.get(role) or {}
        data[role] = {'official': settlement(pick, result), 'ranked_alternatives': [
            dict(rank=i, **settlement(alt, result)) for i, alt in enumerate(pick.get('alternatives', []), 2)],
            'alternatives_recorded': 'alternatives' in pick, 'strict_price_fresh': {}}
    for profile, limits in PROFILES.items():
        pools = {r: [] for r in BANDS}
        if provenance:
            for k, row in markets.items():
                if qualifies(snapshot, k, *limits):
                    for role, option in (row.get('triad_rank') or {}).items():
                        pools[role].append(option)
        promotions = {role:{o['event']:o['prior_alternative_rank'] for o in offers if 'prior_alternative_rank' in o}
                      for role,offers in pools.items()}
        chosen = elect_pool(pools, promotions) if provenance else {}
        for role in BANDS:
            official = triad.get(role) or {}
            key = official.get('market_id')
            passes = qualifies(snapshot, key, *limits) if key else False
            alternative = chosen.get(role) or {}
            alt_key = alternative.get('key')
            reelect = {'market_id': alt_key, 'odd': (markets.get(alt_key) or {}).get('odd')}
            data[role]['strict_price_fresh'][profile] = {
                'skip': settlement(official if passes else {}, result) if passes is not None else None,
                'reelect': settlement(reelect, result) if provenance else None,
                'replaced': alt_key != key and bool(alt_key) if provenance else None}
    return data


def summaries(rows):
    acc = defaultdict(lambda: dict(slots=0, bets=0, settled=0, net_units=0., replacements=0,
                                   unavailable=0, won=0, lost=0, void=0, pending=0, unpriced=0, ungradable=0))
    fixtures = defaultdict(set)
    def add(label, item, replaced=False):
        fixtures[label].add(row['fixture_id'])
        a = acc[label]
        a['slots'] += 1
        if item is None:
            a['unavailable'] += 1
            return
        if item['status'] != 'no_bet':
            a['bets'] += 1
            a[item['status']] += 1
            if item['net_units'] is not None:
                a['settled'] += 1
                a['net_units'] += item['net_units']
        a['replacements'] += bool(replaced)
    for row in rows:
        role = row['role']
        study = row['studies']
        official = study['official']
        add('official', official)
        add(role + '/official', official)
        for alt in study['ranked_alternatives']:
            label = f"{role}/rank_{alt['rank']}"
            add(label, alt)
            add(label + '/official_same_slots', official)
        for profile, arms in study['strict_price_fresh'].items():
            for arm in ('skip', 'reelect'):
                add(role+'/'+profile+'/'+arm, arms[arm], arm == 'reelect' and arms['replaced'])
        for c in row['candidates']:
            if c.get('selected') or not c.get('documented_rejection'):
                continue
            add(role+'/unused_field_signals/rejected', c['outcome'])
        segment = row.get('segment') or {}
        for dim, value in segment.items():
            add(role+'/'+dim+'/'+str(value or 'unknown'), official)
    for label, a in acc.items():
        a['fixtures'] = len(fixtures[label])
        a['roi_pct'] = 100*a['net_units']/a['settled'] if a['settled'] else None
        a['coverage_pct'] = 100*a['bets']/a['slots'] if a['slots'] else None
    return dict(acc)
