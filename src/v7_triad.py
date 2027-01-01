"""Elect the three public slots from an immutable V7 snapshot."""
import json
from itertools import product
from math import isclose

from v7_probability import finite, movement_relation, price_identity, price_usable, stamp
from v7_patterns import POLICY, cell, certify, pattern, relation
import two_engines
import session_policy
import v7_ranked as ranked


MARKET_FIRST_POLICY = 'V7_TRIAD_MARKET_FIRST_20261209_V2'
MARKET_FIRST_FROM = stamp('2026-12-09T12:00:00+01:00')
FAIR_MOVE_PP = .5


def market_first_active(as_of):
    at = stamp(as_of)
    return at is not None and at >= MARKET_FIRST_FROM


def goal_priorities():
    from lateral_matrix import market_id, specification
    from v7_decision import GG, GG_FT, GG_SH, GOAL, RESULTS
    priority = (GOAL['over15_ht'], GOAL['over25_ht'], GOAL['over25_ft'], GOAL['over35_ft'],
                GG, RESULTS['1'], RESULTS['2'])
    return priority, (GG_FT, market_id(specification('total', 'ft', 'over', 1.5)), GOAL['over15_sh'],
                      GG_SH, GOAL['over25_sh'], market_id(specification('total', 'ht', 'over', .5)))


def market_first_band(role, event, odd):
    from v7_decision import GG, GOAL, RESULTS, _role_in_band
    if not finite(odd) or odd <= 1:
        return False
    if event in (RESULTS['1'], RESULTS['2']):
        return 3 <= odd <= 5 and _role_in_band(role, event, odd)
    if role == 'high_odds_shot' and event in (GG, GOAL['over25_ht']):
        return 3 <= odd <= (6.50 if event == GG else 7.50)
    return _role_in_band(role, event, odd)


def goal_balance_blocked(role, event, row, field, market):
    from v7_decision import _hard_safety_reasons
    return (json.loads(event)['kind'] == 'btts' and any(r.startswith('gg_favorita_')
            for r in _hard_safety_reasons(role, event, row, field, market)))


def market_track(source, row, as_of, kickoff):
    """Use the executable operator's own fair price and comparable updates."""
    if (not price_usable(source, as_of, kickoff) or not price_identity(source)
            or source['odd'] != row.get('odd')
            or not finite(row.get('fair')) or not isclose(row['fair'], source['selected_market_fair_pct'] / 100,
                                                         abs_tol=1e-8)):
        return None
    from v7_decision import canonical
    from v7_shortlist import current_partition, observed_partition

    leg = movement_relation(source, as_of)
    updated = leg['fair_delta_pp'] if leg['status'] == 'verified' else None
    reversal = updated is not None and (source.get('selected_movement') or {}).get('reversal') is True
    earlier_delta, end = None, None
    part = source.get('audit_partitions') or {}
    spec = source.get('spec') or {}
    if part and spec:
        at, start = stamp(as_of), stamp(kickoff)
        spec = canonical(spec)
        end = current_partition(spec, source, {'partitions': part}, at, start)
        opening = observed_partition(part.get('opening') or {}, spec, at, start) if end else None
        if opening and stamp(opening['at']) < stamp(end['at']) and stamp(opening['seen_at']) <= stamp(end['seen_at']):
            earlier_delta = 100 * (end['fair'] - opening['fair'])
    # Prefer the verified movement window. The opening is a fallback, not a
    # second veto on the quote after the market has changed direction.
    delta = updated if updated is not None else earlier_delta
    if delta is None:
        signal = 'reference'
    elif delta <= -FAIR_MOVE_PP:
        signal = 'opposed'
    elif reversal:
        signal = 'volatile'
    else:
        signal = 'confirmed' if delta >= FAIR_MOVE_PP else 'stable'
    return {'state': signal, 'probability': row['fair'], 'movement_pp': delta,
            'opening_movement_pp': earlier_delta, 'verified_partition': end is not None,
            'margin_pct': source['selected_margin_pct'], 'reversal': bool(reversal), 'bookmaker_id': source['bookmaker_id'],
            'updated_at': source['provider_updated_at']}


def field_track(row, event, field, market_probability):
    """Classify the independent Campo estimate before choosing a slot."""
    p = row.get('statistics')
    if row.get('supported') is not True or not finite(p) or not 0 <= p <= 1:
        return {'state': 'unavailable', 'probability': None}
    spec = json.loads(event)
    verdict = field.get('verdict')
    adverse = (p < market_probability and (
        verdict == 'GARA_CHIUSA' and spec['period'] == 'ft' and spec['kind'] in ('total', 'btts')
        or verdict == 'DOMINIO_FAVORITA' and spec['kind'] == 'result'
        and field.get('field_winner') in ('1', '2') and field['field_winner'] != spec['side']))
    state = ('price' if p * row['odd'] > 1 else 'fair' if p >= market_probability else
             'opposed' if adverse else 'below_fair')
    return {'state': state, 'probability': p}


def elect_market_first(records, sources, favorite, paths, *, as_of, kickoff, certify_candidate, previous=None, meta=None):
    """Maximise the jointly compatible quoted slots from the two independent tracks."""
    from v7_decision import RESULTS, SIGNAL_ROLES, is_coherent_with_selected

    primary, alternatives = goal_priorities()
    priority = {market: i for i, market in enumerate(primary + alternatives)}
    field, market = paths['field'], paths['market']
    favored = [p for p in (favorite, (market.get('favorite') or {}).get('odd')) if finite(p) and p > 1]
    guard = {**market, 'favorite': {'odd': min(favored)}} if favored else market
    ordered = ranked.active(as_of)
    if ordered:
        priority = {m: i for i, m in enumerate(dict.fromkeys((*primary, *alternatives, *ranked.CATALOG)))}
    options = {role: [None] for role in SIGNAL_ROLES}
    quotes_in_band = set()
    for key, row in records.items():
        event = row.get('price_upgrade_control_market') or key
        probability, odd = row.get('calibrated'), row.get('odd')
        if ordered:
            invalid = ('prodotto_escluso' if key != event or event not in ranked.CATALOG else
                       'probabilita_assente' if not finite(probability) or not 0 < probability <= 1 else None)
            row['triad_evaluation'] = {role: invalid for role in SIGNAL_ROLES} if invalid else {}
        if (event not in priority or row.get('price_replaced_by')
                or not finite(probability) or not 0 < probability <= 1):
            continue
        role_band = ranked.band if ordered else market_first_band
        roles = [role for role in SIGNAL_ROLES if role_band(role, event, odd)]
        if two_engines.active(as_of) and finite(odd) and odd < two_engines.MIN_ODD:
            roles = []  # Bruno 16/12/2026: no Gold proposal below 1.70
        source = sources.get(row.get('source_market_id')) or {}
        if ordered:
            reasons = row['triad_evaluation']
            for role in SIGNAL_ROLES:
                reasons[role] = 'prezzo_assente' if not finite(odd) else 'fuori_fascia' if role not in roles else 'quota_non_confermata'
            if (source.get('quote_source') in ('asian_halfline', 'synthetic_combo') or key != event):
                reasons.update(dict.fromkeys(SIGNAL_ROLES, 'prodotto_escluso'))
                continue
            if not ranked.observed_quote(source):
                continue
        if not roles:
            continue
        evidence = market_track(source, row, as_of, kickoff)
        if not evidence:
            continue
        if ordered:
            for role in roles:
                reasons[role] = 'sostegno_insufficiente'
        quotes_in_band.update(roles)
        campo = field_track(row, event, field, evidence['probability'])
        move, data = evidence['state'], campo['state']
        # opposite_conflict_flag is derived from blended V7 EV. It remains in
        # certification and audit, outside the two independent selection tracks.
        if move == 'opposed' or data == 'opposed' or ((move == 'volatile' or evidence['margin_pct'] > 8) and data != 'price'):
            continue
        if move == 'confirmed':
            origin = 'CONVERGENZA_AB' if data == 'price' else 'PREVALENZA_MERCATO'
        elif data == 'price':
            origin = 'PREVALENZA_CAMPO'
        elif (data in ('fair', 'below_fair') or move == 'stable' or evidence['verified_partition']) and event not in (RESULTS['1'], RESULTS['2']):
            origin = 'STUDIO'
        else:
            continue
        basis = 'CONVERGENZA' if origin == 'CONVERGENZA_AB' else origin
        arbiter = two_engines.assess(row, event, evidence, campo, origin)
        decision = {'allowed': True, 'decision_basis': basis, 'reason': 'evidenze_indipendenti',
                    'independent_tracks': {'market': evidence, 'field': campo, 'break_even': 1 / odd},
                    'two_engines': arbiter}
        for role in roles:
            if goal_balance_blocked(role, event, row, field, guard):
                if ordered:
                    reasons[role] = 'veto_scenario'
                continue
            spec = json.loads(event)
            if ordered and (spec['side'] in ('under', 'no', 'x') and origin == 'STUDIO'
                            or spec['kind'] not in ('total','result','btts') and source.get('quote_executable') is not True):
                continue
            allowed, gate_reason = (two_engines.official_allowed(role, arbiter)
                                    if two_engines.active(as_of) else (True, None))
            option = {'key': key, 'event': event, 'row': row, 'reason': None,
                      'origin': origin, 'decision': decision, 'track_pair': None,
                      'two_engines': arbiter, 'official_allowed': allowed,
                      'gate_reason': gate_reason}
            if ordered:
                option.update(probability=probability, priority=priority[event], market=move, field=data)
                reasons[role] = 'idonea' if allowed else 'alternativa_senza_validazione_forte'
                row.setdefault('triad_rank', {})[role] = {k: option[k] for k in
                    ('key', 'event', 'probability', 'priority', 'market', 'field', 'origin')}
                row['triad_rank'][role]['two_engines'] = arbiter
            options[role].append(option)

    def coherent(board):
        events = [c['event'] for c in board]
        probabilities = [c['row']['calibrated'] for c in board]
        return (len(set(events)) == len(events) and all(a >= b for a, b in zip(probabilities, probabilities[1:]))
                and all(is_coherent_with_selected(event, events[:i] + events[i+1:]) for i, event in enumerate(events)))

    def rank(board):
        active = [c for c in board if c]
        tracks = [c['decision']['independent_tracks'] for c in active]
        return (-len(active), -sum(c['event'] in primary for c in active),
                -sum(t['market']['state'] == 'confirmed' for t in tracks),
                -sum(t['field']['state'] == 'price' for t in tracks),
                -sum(t['field']['state'] == 'fair' for t in tracks),
                tuple((priority[c['event']], -c['row']['fair'], c['key']) if c else (len(priority), 0, '') for c in board))

    if ordered:
        pool = {r: opts[1:] for r, opts in options.items()}
        ranked.assess_periods(pool)
        gap = ranked.favorite_gap(paths)
        paths['favorite_gap'] = gap
        for role, candidates in pool.items():
            for c in candidates:
                c['favorite_gap'] = gap
                c['row']['triad_rank'][role]['favorite_gap'] = gap
                c['row']['triad_rank'][role].update({k: c[k] for k in
                    ('period_support', 'over_period', 'pt_focus', 'against_open') if k in c})
                if c.get('against_open'):
                    c['row']['triad_evaluation'][role] = 'veto_scenario'
            pool[role] = [c for c in candidates if not c.get('against_open')]
        promotions = {}
        for role, incumbent in (previous or {}).items():
            incumbent = incumbent or {}
            former = records.get(incumbent.get('market_id')) or {}
            if not ranked.observed_quote(sources.get(former.get('source_market_id')) or {}):
                promotions[role] = {p['market_id']: i for i,p in enumerate(incumbent.get('alternatives') or []) if p.get('market_id')}
        for role, order in promotions.items():
            for option in pool.get(role, []):
                if option['event'] in order:
                    option['row']['triad_rank'][role]['prior_alternative_rank'] = order[option['event']]
        # Official slots only from candidates passing the arbiter gate
        # (Colpaccio validated, no trap zone without a strong validation).
        # Gated candidates stay visible as alternatives, never hidden.
        official_pool = {r: [o for o in opts if o.get('official_allowed', True)]
                         for r, opts in pool.items()}
        chosen = ranked.elect_pool(official_pool, promotions)
        lists = ranked.alternatives(pool, chosen)
        board = tuple(chosen.values())
        for role, opts in pool.items():
            first = chosen[role]
            for option in opts:
                test = [option if r == role else chosen[r] for r in chosen]
                option['row']['triad_evaluation'][role] = ('pubblicata' if option is first else
                    'alternativa' if any(option is o for o in lists[role]) else
                    'under_ridondante' if ranked.repeated_under([x for x in test if x]) else
                    'ranking_finale' if ranked.coherent(test) else 'incompatibilita_slot')
    else:
        board = min((board for board in product(*options.values()) if coherent([c for c in board if c])), key=rank)
    # Sessione giornaliera (Bruno 20/12/2026): single visible judge.
    # Every available quote is read; fair probability, priority groups,
    # proven relations only. Triad stays recorded for audit/homepage.
    cands=[]; favorite_movement=None; fav_vulnerable=False
    for key,row in records.items():
        event=row.get('price_upgrade_control_market') or key
        try: spec=json.loads(event)
        except Exception: continue
        if row.get('niche_id')=='fav_home_pt_vulnerable' or any(
                isinstance(f,dict) and f.get('id')=='vulnerable_favorite'
                for f in row.get('factors_triggered') or []):
            fav_vulnerable=True
        source=sources.get(row.get('source_market_id')) or {}
        evidence=market_track(source,row,as_of,kickoff)
        if spec=={'kind':'result','period':'ft','side':'1'} and evidence:
            favorite_movement=evidence.get('movement_pp')
        cands.append(dict(market_id=key,spec=spec,label=row.get('label') or key,
            odd=row.get('odd') if evidence else None,
            fair=row.get('fair') if evidence else None,
            margin_pct=evidence.get('margin_pct') if evidence else None,
            movement_pp=evidence.get('movement_pp') if evidence else None,
            reversal=bool(evidence and evidence.get('reversal')),
            campo=row.get('statistics') if row.get('supported') else None))
    paths['session']=session_policy.judge(cands,{
        'fav_vulnerable':fav_vulnerable,
        'favorite_movement_pp':favorite_movement,
        'pt_volatility':field.get('pt_volatility'),
        'pt_means_total':field.get('pt_means_total'),
        'lambda_pt':field.get('lambda_pt'),
        'lambda_st':field.get('lambda_st'),
        'lambda_ft':field.get('lambda_ft'),
        'ft_means_total':field.get('ft_means_total'),
        'lambda_home':field.get('lambda_home'),
        'lambda_away':field.get('lambda_away'),
        'competition_type':(meta or {}).get('league_type'),
        'round':(meta or {}).get('round'),
        'field_verdict':field.get('verdict')})
    result = {}
    for role, choice in zip(options, board):
        if choice:
            result[role] = {**choice, 'proof': certify_candidate(choice['key'], choice['event'], choice['row'],
                                                                  choice['origin'], choice['decision'])}
            if ordered:
                result[role]['alternatives'] = lists[role][1:]
        else:
            gated = [o for o in options[role][1:] if not o.get('official_allowed', True)]
            reason = (gated[0]['gate_reason'] if gated else
                      'Nessuna quota verificabile in fascia' if role not in quotes_in_band else
                      'Nessun mercato coerente con la Triade' if len(options[role]) > 1 else
                      'Mercato e Campo senza supporto sufficiente')
            result[role] = dict(key=None, event=None, origin=None, reason=reason, decision={})
            if ordered:
                result[role]['alternatives'] = lists[role]
    return result


def priorities():
    from v7_decision import BOTH_GOALS, GG, GG_BOTH, GG_FT, GG_SH, GOAL, RESULTS
    return {
        'most_probable': (GOAL['over25_ft'], GOAL['over15_sh'], GG_FT, BOTH_GOALS, RESULTS['1'], RESULTS['2']),
        'recommended_alternative': (GOAL['over15_ht'], GOAL['over35_ft'], GOAL['over25_ft'], GOAL['over15_sh']),
        'high_odds_shot': (GG, RESULTS['2'], RESULTS['1'], GOAL['over25_ht'], GOAL['over25_sh'], GG_BOTH)}


def in_band(role, odd):
    bounds = ranked.BANDS.get(role)
    return bool(bounds and finite(odd) and bounds[0] <= odd <= bounds[1])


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
    kind, period, side = (spec.get(k) for k in ('kind','period','side'))
    if kind not in ('total','result','btts') and not row.get('price_upgrade_source') and event not in priority:
        return False
    if role == 'most_probable' and period == 'sh' and (side == 'under' or kind == 'btts' and side == 'no'):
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
