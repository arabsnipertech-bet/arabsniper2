"""Elect the three public slots from an immutable V7 snapshot."""
import json

from v7_probability import finite
from v7_patterns import POLICY, cell, certify, pattern, relation


def priorities():
    from v7_decision import BOTH_GOALS, GG, GG_BOTH, GG_FT, GG_SH, GOAL, RESULTS
    return {
        'most_probable': (GOAL['over25_ft'], GOAL['over15_sh'], GG_FT, BOTH_GOALS, RESULTS['1'], RESULTS['2']),
        'recommended_alternative': (GOAL['over15_ht'], GOAL['over35_ft'], GOAL['over25_ft'], GOAL['over15_sh']),
        'high_odds_shot': (GG, RESULTS['2'], RESULTS['1'], GOAL['over25_ht'], GOAL['over25_sh'], GG_BOTH)}


def in_band(role, odd):
    if role == 'most_probable':
        return 1.50 <= odd <= 2.20
    return odd > (2 if role == 'recommended_alternative' else 3.50)


def peak_pct(assessment, period):
    teams = assessment.get('profiles') or {}
    if period == 'sh':
        means = (assessment.get('observed_goal_means') or {}).get('teams') or {}
        values = [(means.get(s) or {}).get('st') or {} for s in ('home','away')]
        mean = 'scored'
    else:
        values = [(teams.get(s) or {}).get('for_'+period) or {} for s in ('home','away')]
        mean = 'mean'
    if not all(finite(v.get('sample')) and v['sample'] >= 2 and finite(v.get(mean))
               and finite(v.get('without_peak')) and 0 <= v['without_peak'] <= v[mean]+1e-9 for v in values):
        return None
    total = sum(v[mean] for v in values)
    return min(100., 100*sum(v['without_peak'] for v in values)/total) if total > 0 else None


def favorite_price(fair_rows):
    valid = [r for r in fair_rows if r['spec']['kind'] == 'result' and r['spec']['period'] == 'ft'
             and set(r.get('selected_market_odds') or {}) == {'1','x','2'}
             and all(finite(v) and v > 1 for v in r['selected_market_odds'].values())]
    if valid:
        ref = min(valid,key=lambda r:(r.get('quote_status') != 'recent', r['selected_margin_pct'],
                                      str(r.get('bookmaker_id'))))
        return min(ref['selected_market_odds'][s] for s in ('1','2'))


def admissible(role, spec, event, row, priority):
    from market_scope import JOINT_KINDS
    from v7_decision import GG
    if row.get('price_replaced_by') or not finite(row.get('calibrated')) or not 0 < row['calibrated'] <= 1:
        return False
    kind, period, side, line = (spec.get(k) for k in ('kind','period','side','line'))
    if kind not in ('total','result','btts') and not row.get('price_upgrade_source') and event not in priority:
        return False
    if role == 'most_probable' and period == 'sh' and (kind == 'total' and side == 'under' and line in (.5,1.5)
                                                       or kind == 'btts' and side == 'no'):
        return False
    if role == 'recommended_alternative' and kind in JOINT_KINDS:
        return False
    return not (role == 'high_odds_shot' and event == GG and row['calibrated'] < .21)


def selection_options(role, priority, records):
    from v7_decision import GG_SH, RESULTS
    options = []
    for key, row in records.items():
        event = row.get('price_upgrade_control_market', key)
        spec = json.loads(key)
        if not admissible(role,spec,event,row,priority):
            continue
        f, odd, p = row['features'], row.get('odd'), row['calibrated']
        real = finite(odd) and in_band(role,odd)
        price = odd if real else row.get('model_fair_odd')
        if not finite(price) or price <= 1:
            continue
        peak, margin, ev = f.get('without_peak_pct'), f.get('margin_pct'), row.get('ev')
        good_peak = finite(peak) and peak >= 80
        conflict = bool(row.get('opposite_conflict_flag'))
        clear = (row.get('supported') and good_peak and finite(margin) and 0 <= margin <= 7.5
                 and finite(row.get('fair')) and finite(row.get('statistics'))
                 and row['statistics'] >= row['fair'] and not conflict)
        level = 1 if real and event in priority and clear else 2 if real else 3
        # EV and margin affect ranking only. They are never fed back into P.
        score = p + .10*(min(peak,100)/100 if finite(peak) else 0)
        if real:
            score += .04 if finite(margin) and 0 <= margin <= 6.5 else 0
            score += .15*max(-.5,min(.5,ev)) if finite(ev) else 0
        score -= .40*conflict + .05*bool((row.get('lambda_profile') or {}).get('weak_side'))
        saturated = ((finite(f.get('oci')) and f['oci'] >= 50) or row['ft_over_drop'] or f.get('persistence') == 1)
        if role == 'recommended_alternative':
            if 2.05 <= price <= 3.49:
                score += .025
            if row['ft_over'] and saturated:
                score -= .20
        reserve = role == 'recommended_alternative' and event in (GG_SH,RESULTS['1'],RESULTS['2'])
        if role == 'high_odds_shot':
            reserve = event in priority[3:]
        if level == 3 and not in_band(role,price):
            lo, hi = (1.50,2.20) if role == 'most_probable' else (2.00,3.49) if role == 'recommended_alternative' else (3.50,float('inf'))
            distance = max(lo-price,0.,price-hi)
        else:
            distance = 0.
        rank = (level, not in_band(role,price), distance, reserve, -score,
                priority.index(event) if event in priority else len(priority),
                role == 'recommended_alternative' and not 2.05 <= price <= 3.49, key)
        options.append((rank,key,event))
    return sorted(options)


def elect(records, sources, assessment, rates, favorite, table, as_of, kickoff):
    from v7_decision import BADGES, SIGNAL_ROLES, compatible, signal
    from selected_qualification import premium_until
    from v7_probability import movement_relation, utc
    priorities_by_role = priorities()
    for key, row in records.items():
        source = sources[row['source_market_id']]
        spec = json.loads(key)
        f = row['features']
        observed = movement_relation(source, as_of) if row['quote'] else {}
        f.update(fair_log_move=observed.get('fair_log_move'), margin_log_move=observed.get('margin_log_move'),
                 without_peak_pct=peak_pct(assessment,spec['period']),
                 bookmakers_count=source.get('bookmakers_count', 1 if row['quote'] else 0))
        if source.get('historical_oci') or f.get('oci') is None and finite(source.get('last_confirmed_oci')):
            f.update(oci_state='historical', oci=None)
        f.setdefault('oci_state','missing')
        row['ft_over'] = (spec['kind']=='total' and spec['period']=='ft' and spec['side']=='over' and spec.get('line') in (2.5,3.5))
        row['ft_over_drop'] = row['ft_over'] and any(finite(f.get(k)) and f[k] <= -5+1e-9
                                                     for k in ('opening_delta_pct','delta_pct'))
        row['pattern_id'], row['factors_triggered'] = pattern(spec,rates,{**f,
            'opposite_ev':row.get('opposite_ev'),'opposite_conflict_flag':row.get('opposite_conflict_flag')},favorite)
        row['tier'] = 'BLU'
    options = [selection_options(role, priority, records) for role,priority in priorities_by_role.items()]
    # Only three slots. Two alternatives per occupied event suffice for uniqueness,
    # but keep the full lists for joint scoreline coherence on thin boards.
    best, selected = None, None
    for a in options[0]:
        if best and a[0][0] == 3 and best[0] == 0:
            break
        for b in options[1]:
            if b[2] == a[2]:
                continue
            levels = (a[0][0], b[0][0])
            if best and levels.count(3) > best[0]:
                break
            for c in options[2]:
                if c[2] in (a[2],b[2]):
                    continue
                tiers = (*levels,c[0][0])
                head = (tiers.count(3), tiers.count(2))
                if best and head > best[:2]:
                    if tiers.count(3) > best[0]:
                        break
                    continue
                choices = (a,b,c)
                ranks = tuple(v[0] for v in choices)
                if best and (*head,False,ranks) >= best:
                    continue
                joint = compatible(*(v[1] for v in choices))
                order = (*head,not joint,ranks)
                if best is None or order < best:
                    best, selected = order, choices
                if joint:
                    break
    triad = {}
    for role, (rank, key, event) in zip(priorities_by_role,selected or ()):
        row = records[key]
        level = rank[0]
        estimate = level == 3
        history = table.get(event, {}).get(row['pattern_id'], cell())
        proof = certify(row, sources[row['source_market_id']],history,estimate)
        source = sources[row['source_market_id']]
        until = utc(source.get('cache_expires_at') if source.get('quote_status') == 'cached_stable'
                    and source.get('cache_expires_at') else premium_until(source.get('provider_updated_at'),kickoff))
        proof.update(evaluated_at=as_of,gold_valid_until=until,platinum_valid_until=until)
        tier = proof['tier']
        explanation = dict(policy_id=POLICY, role=role, fallback_level=level, pattern_id=row['pattern_id'],
            factors_triggered=row['factors_triggered'], mathematics_market=relation(row,estimate),
            certification={**history,**proof}, price_basis='model_fair' if estimate else 'bookmaker')
        row.update(tier=tier, choice_explanation=explanation, selected_qualification=proof)
        view = dict(row, odd=None, ev=None, ev_low=None, quote_state='model_estimate') if estimate else row
        pick = signal(key, view, 'stima_modello' if estimate else role)
        pick.update(study_only=tier=='BLU', observation_only=tier=='BLU', fallback_level=level,
                    choice_explanation=explanation, selected_qualification=proof,
                    pattern_id=row['pattern_id'], factors_triggered=row['factors_triggered'],
                    price_label='[Quota Equa V7]' if estimate else 'Quota bookmaker',
                    selection_policy=dict(id=POLICY), badge=BADGES[tier])
        triad[role] = pick
    return triad, {name:triad[role] if role in triad and triad[role]['tier'] != 'BLU' else None
                   for role,name in SIGNAL_ROLES.items()}
