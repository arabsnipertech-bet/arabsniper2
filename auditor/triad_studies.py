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


# --- Sessione giornaliera evidence (recording only, 21/12/2026) ---
# Gold/Platinum/Blu levels and their relations are settled prospectively
# here so a promotion can one day be judged on settled cases. Nothing in
# this section feeds back into selection: no relation, level or combo is
# promoted, demoted or re-weighted from these numbers automatically.
SESSION_LEVELS = ('PLATINUM', 'GOLD', 'BLU', 'STUDIO', 'OSSERVAZIONE')
SESSION_RELATIONS = ('favorita_vulnerabile', 'pt_volatilita', 'prezzo_movimento')
# Prospective tags settle on their own, even when a veto kept the level
# Blu: tag evidence is not promotion evidence until two halves settle.
SESSION_TAGS = ('prezzo_movimento', 'pt_volatilita')


def _session_entry(pick, result, slot):
    spec = {}
    try:
        spec = json.loads(pick.get('market_id') or '{}')
    except (TypeError, ValueError):
        spec = {}
    relations = [r for r in (pick.get('relations') or []) if r in SESSION_RELATIONS]
    tags = [t for t in (pick.get('tags') or relations) if t in SESSION_TAGS]
    return {
        'slot': slot,
        'level': pick.get('level') if pick.get('level') in SESSION_LEVELS else 'BLU',
        'relations': relations,
        'tags': tags,
        'relation_count': len(set(relations)),
        'group': pick.get('group'),
        'combo': spec.get('kind') in JOINT_KINDS,
        'combo_05': (spec.get('kind') == 'halves_total' and spec.get('line') == .5
                     and spec.get('extra') == .5),
        'label': pick.get('label'),
        'fair': pick.get('fair') if finite(pick.get('fair')) else None,
        'outcome': settlement(pick, result),
    }


def session_studies(snapshot, result):
    """Settle the frozen session selections/alternatives of one fixture."""
    session = ((snapshot.get('decision_paths') or {}).get('session') or {})
    if not isinstance(session, dict) or not session:
        return None
    shadow = session.get('shadow') if isinstance(session.get('shadow'), dict) else {}
    shadow_a = shadow.get('shadow_a') if isinstance(shadow.get('shadow_a'), dict) else {}
    shadow_b = shadow.get('shadow_b') if isinstance(shadow.get('shadow_b'), dict) else {}
    shadow_old = shadow.get('shadow_old') if isinstance(shadow.get('shadow_old'), dict) else {}
    # Shadow arms 27/12/2026: versioned recording only. Each fired arm
    # settles beside the visible picks; an arm that did not fire has
    # selection None in the board record and settles nothing here.
    shadow_arms = []
    for arm in shadow.get('arms') or []:
        if not isinstance(arm, dict) or not isinstance(arm.get('selection'), dict):
            continue
        entry = _session_entry(arm['selection'], result, 'shadow_arm')
        entry['arm'] = arm.get('arm')
        entry['arm_version'] = arm.get('version')
        entry['campo_minus_fair_pp'] = arm.get('campo_minus_fair_pp')
        shadow_arms.append(entry)
    return {
        'policy': session.get('policy'),
        'level': session.get('level'),
        'selections': [_session_entry(p, result, 'selection')
                       for p in session.get('selections') or [] if isinstance(p, dict)],
        'alternatives': [_session_entry(p, result, 'alternative')
                         for p in session.get('alternatives') or [] if isinstance(p, dict)],
        # Shadow arms settle beside the visible ones, never instead of
        # them: A fair-first/relation tie-break 2pp, B combo fair>=48%
        # odd<=1.95. Recording only, no Gold promotion from either arm.
        'shadow_version': shadow.get('version'),
        'shadow_a': [_session_entry(p, result, 'shadow_a')
                     for p in shadow_a.get('selections') or [] if isinstance(p, dict)],
        'shadow_a_differs': shadow_a.get('differs_from_visible'),
        'shadow_b': ([_session_entry(shadow_b['selection'], result, 'shadow_b')]
                     if isinstance(shadow_b.get('selection'), dict) else []),
        'shadow_b_visible_slot': shadow_b.get('visible_slot'),
        # Old rule (22/12 B): price+movement promoted. Settled in
        # shadow for the Boxing Day comparison, never shown as Gold.
        'shadow_old_level': shadow_old.get('level'),
        'shadow_old_selections': [_session_entry(p, result, 'shadow_old_selection')
                                  for p in shadow_old.get('selections') or []
                                  if isinstance(p, dict)],
        'shadow_old_alternatives': [_session_entry(p, result, 'shadow_old_alternative')
                                    for p in shadow_old.get('alternatives') or []
                                    if isinstance(p, dict)],
        'shadow_old_differs': shadow_old.get('differs_from_visible'),
        'shadow_arms': shadow_arms,
        'discarded_counts': session.get('discarded_counts') or {},
    }


def session_summaries(rows):
    """Aggregate settled session evidence, once per fixture.

    Labels: session/<slot> (selection/alternative/shadow_a/shadow_b/
    shadow_old_selection/shadow_old_alternative),
    session/<slot>/level/<LEVEL>, session/<slot>/relation/<id>,
    session/<slot>/tag/<id>, session/<slot>/relations/<n>,
    session/<slot>/combo, session/<slot>/combo_05, plus
    session/relation/favorita_vulnerabile/partite_uniche counted once
    per fixture (the relation fires on correlated slots of one match,
    so slot counts alone would fake proof). Each carries slots,
    settled, won/lost, fixtures and roi_pct (descriptive only: the session
    product is judged on the played single/double/multiple, and unplayed
    Blu/Studio/Osservazione stay out of any promotion count).
    """
    acc = defaultdict(lambda: dict(slots=0, settled=0, won=0, lost=0, void=0,
                                   pending=0, net_units=0.))
    fixtures = defaultdict(set)
    seen = set()

    def add(label, fixture_id, entry):
        fixtures[label].add(fixture_id)
        a = acc[label]
        a['slots'] += 1
        outcome = entry['outcome']
        if outcome['status'] in a:
            a[outcome['status']] += 1
        if outcome['net_units'] is not None:
            a['settled'] += 1
            a['net_units'] += outcome['net_units']

    for row in rows:
        fixture_id = row.get('fixture_id')
        session = row.get('session')
        if not session or fixture_id in seen:
            continue
        seen.add(fixture_id)
        entries = (session['selections'] + session['alternatives']
                   + session.get('shadow_a', []) + session.get('shadow_b', [])
                   + session.get('shadow_old_selections', [])
                   + session.get('shadow_old_alternatives', [])
                   + session.get('shadow_arms', []))
        for entry in entries:
            slot = entry['slot']
            labels = [f'session/{slot}', f"session/{slot}/level/{entry['level']}",
                      f"session/{slot}/relations/{entry['relation_count']}"]
            if slot == 'shadow_arm' and entry.get('arm'):
                labels.append(f"session/shadow_arm/{entry['arm']}")
            labels += [f'session/{slot}/relation/{r}' for r in entry['relations']]
            labels += [f'session/{slot}/tag/{t}' for t in entry.get('tags') or []]
            if entry['combo']:
                labels.append(f'session/{slot}/combo')
            if entry['combo_05']:
                labels.append(f'session/{slot}/combo_05')
            for label in labels:
                add(label, fixture_id, entry)
        # Favorita vulnerabile: one count per unique fixture, first
        # visible entry carrying it (selection before alternative;
        # shadow only when nothing visible carries it).
        favorita = next((e for e in entries
                         if 'favorita_vulnerabile' in e['relations']), None)
        if favorita is not None:
            add('session/relation/favorita_vulnerabile/partite_uniche',
                fixture_id, favorita)
    for label, a in acc.items():
        a['fixtures'] = len(fixtures[label])
        a['roi_pct'] = 100 * a['net_units'] / a['settled'] if a['settled'] else None
        a['hit_pct'] = 100 * a['won'] / a['settled'] if a['settled'] else None
    return dict(acc)
