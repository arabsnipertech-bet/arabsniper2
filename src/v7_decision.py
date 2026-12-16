"""Build and record the prematch V7 triad."""
from collections import defaultdict
from datetime import timedelta
from functools import lru_cache
from hashlib import sha256
from itertools import product
import json
import two_engines
from math import isclose
from zoneinfo import ZoneInfo

import v7_ranked as ranked
from adaptive_pricing import BASE_FIELDS, reprice
from context_analysis import congruence_triggers
from gold_competitions import national_competition
from lateral_matrix import label, market_id, payout_weights, quality, specification
from market_scope import COMBO_SPECS, JOINT_KINDS, canonical_market as canonical
from matrix_quotes import safe_price_row, upgrade_equivalent_prices
from multimarket_model import fair, stamp
from opportunity_policy import annotate as annotate_gold, operational_role_allowed, margin_friction
from statistics_first import league_prior, market_lambda_profile
from v7_patterns import POLICY as EMPIRICAL_POLICY, active as empirical_active
from platinum_policy import annotate as annotate_platinum, evaluate as evaluate_platinum
from quote_sources import fresh, prematch_observation
from opportunity_policy import (RULES_REVISION, GOLD_EV_LOW_FLOOR_PCT, decision_basis_label,
                                decision_origin_label)
from v7_probability import (BASE_WEIGHT, VERSION, blend_rates, fair_inputs, finite,
                            goal_structure, market_rates, outcome_fair, price_usable, pricing_evidence, raw_rates,
                            score_model, statistical_rates, utc, price_identity, calibration_shadow)
from v7_recent_selection import POLICY_ID as LATEST_PREMATCH_POLICY, save as save_latest_selection
from v7_over15_deficit import single_deficit, priority_bonus, explain as explain_deficit
from v7_confirmation import confirmation, oci_context
from selected_qualification import (POLICY_ID as SELECTED_BADGE_POLICY, evaluate_selected,
                                    current_pick)
from two_track_decision import (alignment as decision_alignment, build_field_verdict, classify_market,
                                candidate_allowed, candidate_decision, RULES_VERSION,
                                _delta_values, _healthy, _rising_without_confirmation, _stable_or_down)

GOAL = {
    name: market_id(specification('total', period, 'over', line))
    for name, period, line in (('over15_ht', 'ht', 1.5), ('over25_ht', 'ht', 2.5),
                              ('over35_ht', 'ht', 3.5), ('over25_ft', 'ft', 2.5),
                              ('over35_ft', 'ft', 3.5), ('over15_sh', 'sh', 1.5),
                              ('over25_sh', 'sh', 2.5))
}
GG, GG_SH, GG_FT = (market_id(specification('btts', p, 'yes')) for p in ('ht', 'sh', 'ft'))
RESULTS = {side: market_id(specification('result', 'ft', side)) for side in ('1', 'x', '2')}
AWAY = RESULTS['2']
COMBOS = COMBO_SPECS
BOTH_GOALS, OVER_CARRY, GG_CARRY, GG_BOTH = map(market_id, COMBOS)
COMBO_LEGS = {
    BOTH_GOALS: tuple(market_id(specification('total', period, 'over', .5)) for period in ('ht', 'sh')),
    OVER_CARRY: (GOAL['over15_ht'], GOAL['over25_ft']),
    GG_CARRY: (GG, GOAL['over25_ft']),
    GG_BOTH: (GG, GG_SH),
}
TRIAD_MARKETS = {
    'most_probable': {GOAL['over25_ft'], GOAL['over15_sh'], GG_FT, BOTH_GOALS, *RESULTS.values()},
    'recommended_alternative': {GOAL['over15_ht'], GOAL['over35_ft'], GG_SH, OVER_CARRY},
    'high_odds_shot': {GG, GOAL['over25_ht'], GG_BOTH, GG_CARRY, GOAL['over25_sh'], AWAY},
}
TRIAD_LIMITS = {'most_probable': (.45, 1.55, 2.15),
                'recommended_alternative': (.32, 2.15, 3.50),
                'high_odds_shot': (.16, 3.50, float('inf'))}
STUDY_LIMITS = {**TRIAD_LIMITS, 'most_probable': (.45, 1.50, 2.15)}
STUDY_SELECTION_POLICY = 'TRIAD_ROLE_COHERENCE_V1'
SIGNAL_ROLES = dict(zip(TRIAD_MARKETS, ('primary', 'consigliata', 'colpaccio')))
BADGES = {'NO_BET': '⊘ NO BET', 'BLU': '◆ BLU', 'GOLD': '● GOLD', 'PLATINUM': '★ PLATINUM'}
TIER_RANK = {tier: rank for rank, tier in enumerate(BADGES)}
HORIZONS = {'ht': 'PT', 'sh': 'ST', 'ft': 'FT'}
TAGS = {'PT': '[1° TEMPO]', 'ST': '[2° TEMPO]', 'FT': "[FINALE 90']",
        'PT+ST': '[COMBO 1°T+2°T]'}
NICHE_LABELS = {
    'fav_home_pt_vulnerable': 'Favorita PT',
    'balanced_1x2_inversion': 'Inversione 1X2',
    'bookmaker_shift_rebound': 'Rimbalzo PT',
    'pt_st_symmetry_11_22': 'Simmetria 1°+2°T',
}
PAYOUT_FIELDS = ('push_probability', 'half_win_probability', 'half_loss_probability')
# Independent role switches. Roll back this gate without changing prices or models.
EV_RECOVERY_AGGIO_V1 = {
    'enabled': True, 'min_ev': -.10, 'roles': tuple(TRIAD_MARKETS),
    'price_support_roles': ('recommended_alternative', 'high_odds_shot'),
}
TRIAD_QUALIFIED_REFRESH_V1 = {
    'enabled': True, 'alternative_roles': ('recommended_alternative',),
    'repair_commitments': True,
}
POSITIVE_ALTERNATIVES_POLICY = 'TRIAD_POSITIVE_ALTERNATIVES_V2'
DECISION_QUALITY_POLICY = 'V7_SELECTION_RELIABILITY_20261128_V1'
MOVEMENT_FEATURES_POLICY = 'FIRST_OBSERVED_AND_LAST_LEG_V1'
PRICE_UPGRADE_FIELDS = ('price_upgrade_source', 'price_upgrade_control_market',
    'price_upgrade_control_odd', 'price_upgrade_same_operator', 'price_upgrade_probability_difference',
    'price_upgrade_ev_gain')
OPPOSITE_FIELDS = ('opposite_market', 'opposite_odd', 'opposite_ev', 'opposite_margin_pct',
    'opposite_same_operator', 'cross_same_operator', 'opposite_conflict_flag', 'opposite_quote_observed_at')
BASE_MARKETS = {GOAL['over25_ft'], GOAL['over15_sh'], GG_FT, BOTH_GOALS, RESULTS['1'], RESULTS['2']}


def fingerprint(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                             ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def quote_rows(rows, as_of, kickoff):
    groups = defaultdict(list)
    for original in rows:
        if not original.get('spec'):
            continue
        row = safe_price_row(original)
        groups[market_id(canonical(row['spec']))].append(row)
    chosen, inputs = {}, []
    for key, group in groups.items():
        usable = [r for r in group if price_usable(r, as_of, kickoff)]
        pick = max(usable, key=lambda r: (r['odd'], stamp(r['quote_observed_at']), r['id'] == key, r['id']),
                   default=next((r for r in group if r['id'] == key), group[0]))
        chosen[key] = pick, bool(usable)
        inputs.extend(dict(r, spec=canonical(r['spec'])) for r in usable if outcome_fair(r) is not None)
    return chosen, inputs


def features(row, usable, as_of):
    if not usable:
        return {}
    move = row.get('selected_movement') or {}
    from_at, to_at, now = (stamp(t) for t in (move.get('leg_observed_from',move.get('observed_from')),
                                           move.get('leg_observed_to',move.get('observed_to')), as_of))
    repeated = bool(from_at and to_at and from_at < to_at <= now)
    first, odd = row.get('first_odd'), row['odd']
    first_at, last_at = (stamp(row.get(k)) for k in ('first_observed_at', 'quote_observed_at'))
    opening_delta = 100*(odd/first-1) if first_at and last_at and first_at < last_at <= now and finite(first) and first > 1 else None
    # A retained/stable latest quote can still have moved since first observed.
    # Missing or single observations cannot manufacture a stable trajectory.
    net = opening_delta
    context = oci_context(row)
    oci = context['oci']
    return dict(delta_pct=move.get('delta_pct') if repeated else None, net_delta_pct=net,
                opening_delta_pct=opening_delta,
                movement_protocol=MOVEMENT_FEATURES_POLICY, net_delta_basis='first_observed_to_latest',
                latest_quote_retained=bool(row.get('prematch_stable') or row.get('quote_status') == 'cached_stable'),
                opening_state=('missing' if net is None else 'stable' if abs(net) <= 1e-9
                               else 'up' if net > 0 else 'down'),
                last_leg_state=('missing' if not repeated or not finite(move.get('delta_pct'))
                                else 'stable' if abs(move['delta_pct']) <= 1e-9
                                else 'up' if move['delta_pct'] > 0 else 'down'),
                delta_basis='last_leg', oci_state=context['oci_state'],
                delta_observed_from=utc(from_at) if repeated else None,
                delta_observed_to=utc(to_at) if repeated else None,
                last_confirmed_oci=context['last_confirmed_oci'],
                oci=oci if finite(oci) else None, oci_method=row.get('oci_method'),
                oci_band=('below_-50' if oci < -50 else '-50_to_0' if oci < 0 else
                          'zero' if oci == 0 else '0_to_50' if oci < 50 else '50_plus') if finite(oci) else None,
                persistence=move.get('persistence') if repeated else None,
                reversal=move.get('reversal') if repeated else None,
                margin_pct=row.get('selected_margin_pct'),
                paired_books=row.get('paired_books'), agreeing_books=row.get('agreeing_books'))


def bounded_probability(model, spec):
    return min(1., max(0., model.estimate(spec)['p']))


def niche_evidence(records, assessment, rates, statistics, totals, weight, fair_rows, means):
    result = next((r for r in sorted(fair_rows, key=lambda r: (r['selected_margin_pct'], str(r.get('bookmaker_id'))))
                   if r['spec']['kind'] == 'result' and r['spec']['period'] == 'ft'
                   and set(r.get('selected_market_odds') or {}) == set(RESULTS)
                   and all(finite(v) and v > 1 for v in r['selected_market_odds'].values())), {})
    opening = result.get('opening_market_odds') or {}
    first_at, last_at = (stamp(result.get(k)) for k in ('first_observed_at', 'quote_observed_at'))
    opening_share = None
    if (first_at and last_at and first_at < last_at and set(opening) == set(RESULTS)
            and all(finite(v) and v > 1 for v in opening.values())):
        vector, _ = fair(opening)
        projected = market_rates(statistics, totals, tuple(vector[key] for key in RESULTS))
        before = blend_rates(statistics, projected, weight)
        volume = before['home_ht']+before['away_ht']
        opening_share = before['home_ht']/volume if volume else None
    else:
        opening = {}
    keys = {'home': RESULTS['1'], 'gg_ht': GG, 'over25_ft': GOAL['over25_ft'], 'over15_ht': GOAL['over15_ht']}
    observed = congruence_triggers(assessment.get('profiles') or {}, means, rates,
                                   {name: records.get(key, {}) for name, key in keys.items()},
                                   opening, result.get('selected_market_odds') or {}, opening_share)
    niches = {}
    if observed['fav_home_pt_vulnerable']:
        niches['fav_home_pt_vulnerable'] = {GOAL['over15_ht'], GG, GG_CARRY}
    if observed['balanced_1x2_inversion']:
        niches['balanced_1x2_inversion'] = {BOTH_GOALS, GOAL['over25_ft'], GOAL['over15_ht'], GG}
    rebound = set()
    if observed['conversion']:
        rebound.add(GOAL['over25_ft'])
    if observed['rebound']:
        rebound.add(GOAL['over15_ht'])
    if observed['rebound_gg']:
        rebound.add(GG)
    if rebound:
        niches['bookmaker_shift_rebound'] = rebound
    if observed['pt_st_symmetry_11_22']:
        niches['pt_st_symmetry_11_22'] = {GOAL['over15_sh'], GOAL['over25_ft'], GOAL['over35_ft'], GG_SH, GG_BOTH}
    return niches, observed


def recheck_policies(assessment, meta, as_of, rates):
    def quote_filter(row):
        if rates is None:
            return 'v7_unavailable'
        if not row.get('v7_supported'):
            return 'history'
        if row.get('prematch_stable') or not price_usable(row, as_of, meta['kickoff']):
            return 'v7_quote_unusable'

    matrix = assessment['matrix']
    view = {**assessment, 'rates': rates} if rates is not None else None
    annotate_gold(matrix, as_of, view, probability_model=VERSION, quote_filter=quote_filter)
    annotate_platinum(matrix, meta, as_of, probability_model=VERSION, quote_filter=quote_filter)


def scenario_means(assessment, scenario, index, as_of):
    """Rebuild ST observations from the same history as a verified rate probe."""
    from statistics_first import frozen_goal_observations

    sources = assessment.get('sensitivity_sources') or []
    histories = (assessment.get('inputs') or {}).get('histories') or {}
    if (not isinstance(sources, list) or index >= len(sources) or not all(isinstance(histories.get(s), list)
                                       for s in ('home', 'away'))):
        return None
    source = sources[index]
    if (not isinstance(source, dict) or source.get('rates') != scenario
            or 'omitted' not in source):
        return None
    omitted = source['omitted']
    if omitted is not None:
        if not isinstance(omitted, dict) or omitted.get('side') not in ('home', 'away'):
            return None
        side, fid = omitted['side'], omitted.get('fixture_id')
        rows = histories[side]
        if fid is None or sum(str(r.get('fixture_id')) == str(fid) for r in rows) != 1:
            return None
        histories = {**histories, side: [r for r in rows if str(r.get('fixture_id')) != str(fid)]}
    return frozen_goal_observations(histories, {}, as_of)[0]['teams']


def market_history_support(assessment, spec):
    """Use existing sample requirements for the actual forecast horizon.

    FT probabilities depend on FT intensities, not on a minimum PT sample.
    Partial/joint periods keep the existing FT anchor and period requirements.
    This changes admission evidence only, never a rate, probability or weight.
    """
    period = spec.get('period')
    periods = ['ft']
    if period != 'ft' or spec.get('kind') in JOINT_KINDS:
        periods.append('ht')
    if period == 'sh' or spec.get('kind') in ('halves_total', 'both_halves'):
        periods.append('sh')
    states = {p: quality(assessment, p) for p in periods}
    return dict(origin='pre_market_team_history', periods=states,
                supported=all(state == 'supported' for state in states.values()))


def publish_prices(assessment, meta, as_of, model, projection, weight, means, *,
                   fair_totals=None, fair_result=None):
    scenarios = assessment.get('pure_poisson_sensitivity_rates', assessment.get('sensitivity_rates', []))
    models, verified = [model], 0
    for index, scenario in enumerate(scenarios or []):
        rates = raw_rates({'rates': scenario})
        if rates is None:
            continue
        trial_means = scenario_means(assessment, scenario, index, as_of)
        complete = trial_means is not None and fair_totals is not None
        trial_stats = statistical_rates(rates, trial_means if complete else means)
        # Prices and the calibrated weight stay fixed. Refit the same model:
        # its period shares also depend on the omitted statistical observation.
        trial_projection = market_rates(trial_stats, fair_totals, fair_result) if complete else projection
        models.append(score_model(blend_rates(trial_stats, trial_projection, weight)))
        verified += complete
    assessment['matrix']['v7_sensitivity'] = dict(
        method='leave_one_history_out_full_estimator_v1',
        scenarios=len(models)-1, verified_contexts=verified,
        complete=bool(verified and verified == len(models)-1),
        legacy_fallback_contexts=len(models)-1-verified)
    for row in assessment['matrix']['rows']:
        if not row.get('spec'):
            continue
        row.setdefault('v51_pricing', {key: row[key] for key in (*BASE_FIELDS, *PAYOUT_FIELDS) if key in row})
        row.pop('calibration', None)
        if row.get('quote_source') == 'synthetic_combo':
            row.update(odd=None, quote_status='missing', ev_pct=None, ev_low_pct=None,
                       ev_high_pct=None, category='no_quote', stable_value=False, theoretical_value=False)
        estimates = [m.estimate(row['spec']) for m in models]
        estimate = estimates[0]
        history_support = market_history_support(assessment, row['spec'])
        row.update(probability_model=VERSION,
                   v7_supported=history_support['supported'] and row.get('quality') == 'supported',
                   history_support=history_support,
                   statistical_pct=round(100*estimate['p'], 4),
                   low_pct=round(100*min(v['p'] for v in estimates), 4),
                   high_pct=round(100*max(v['p'] for v in estimates), 4),
                   sensitivity_weights=[list(pair) for pair in sorted({
                       (v['win_weight'], v['loss_weight']) for v in estimates})],
                   **{key: estimate[key] for key in ('win_weight', 'loss_weight', 'fair_odd', *PAYOUT_FIELDS)})
        reprice(row)
    recheck_policies(assessment, meta, as_of, model.rates)


@lru_cache(maxsize=128)
def winning_scores(key):
    spec = json.loads(key)
    mask = 0
    for i, (home, away, home_st, away_st) in enumerate(product(range(5), repeat=4)):
        ht = home, away
        scores = {'ht': ht, 'sh': (home_st, away_st), 'ft': (home+home_st, away+away_st)}
        if payout_weights(spec, *scores[spec['period']], *ht)[0] == 1.:
            mask |= 1 << i
    return mask


def compatible(first, *others):
    """The selected markets must share a joint winning PT and ST score."""
    mask = winning_scores(first)
    for key in others:
        mask &= winning_scores(key)
    return bool(mask)


def confirmed_triad_coherent(triad):
    """Fail closed for mutually exclusive confirmed offers; never rewrite history."""
    if not isinstance(triad, dict):
        return False
    keys = [pick.get('market_id') for role, pick in triad.items()
            if role in TRIAD_MARKETS and pick and not pick.get('study_only')
            and not pick.get('observation_only') and pick.get('tier') in TIER_RANK]
    try:
        return len(set(keys)) == len(keys) and (not keys or compatible(keys[0], *keys[1:]))
    except (TypeError, ValueError, KeyError):
        return False


def selection_motivation(row, reason, relaxed):
    quote, move = row.get('quote') or {}, row['features']
    fair, first, odd = row.get('fair'), quote.get('first_odd'), row['odd']
    margin, oci = move.get('margin_pct'), move.get('oci')
    summary = {
        'PLATINUM': 'Criteri Gold e flusso Platinum confermati',
        'GOLD': 'Criteri Gold superati',
        'BLU': 'Spunto Blu',
    }.get(row['tier'], 'Osservazione di mercato')
    if (row.get('selected_qualification') or {}).get('policy_id') == SELECTED_BADGE_POLICY:
        summary = {'GOLD':'Statistica e valore prudente al prezzo osservato',
                   'PLATINUM':'Valore prudente, sensibilità e riscontri di prezzo verificati'}.get(row['tier'],summary)
    if reason in ('solo_studio', 'stima_modello'):
        summary = ('Studio · scelta compatibile per probabilità V7' if relaxed else
                   'Studio · probabilità e fascia quota del ruolo')
    if reason == 'ev_recovery_aggio_v1':
        summary = f"Rivalutazione statistica · EV originale {100*row['ev']:+.1f}%"
    if reason == 'alternativa_qualificata':
        summary = 'Alternativa con valore e margine prudente confermati'
    if reason == 'solo_osservazione':
        summary = 'Osservazione · qualifica non confermata al prezzo osservato'
    parts = [summary, f"Probabilità V7 {100*row['calibrated']:.1f}%",
             f'Fair bookmaker {100*fair:.1f}%' if finite(fair) else 'Fair bookmaker non disponibile']
    recovery = row.get('ev_recovery') or {}
    if reason == 'ev_recovery_aggio_v1' and recovery.get('break_even_probability') is not None:
        parts.extend((f"Poisson grezzo {100*recovery['poisson_probability']:.1f}%",
                      f"Statistiche {100*recovery['statistical_probability']:.1f}%",
                      f"Pareggio alla quota {100*recovery['break_even_probability']:.1f}%"))
    if finite(odd):
        parts.append(f'Prima osservata {first:.2f}' if finite(first) else 'Prima osservata non disponibile')
        state = 'Ultima osservata stabile' if row.get('quote_state') == 'stable' else 'Quota osservata'
        parts.append(f'{state} {odd:.2f}')
        delta = move.get('opening_delta_pct')
        if finite(delta):
            parts.append(f'Variazione da apertura {delta:+.1f}%')
    else:
        parts.append('Prima osservata e quota attuale in attesa di quotazione')
        if finite(row.get('model_fair_odd')):
            parts.append(f"Quota equa V7 {row['model_fair_odd']:.2f}")
    niche = NICHE_LABELS.get(row['niche_id'])
    if niche:
        parts.append('Contesto tattico '+niche)
    parts.append(f'Aggio {margin:.1f}%' if finite(margin) else 'Aggio non disponibile')
    if move.get('paired_books') == 1:
        parts.append('OCI a singolo bookmaker, in attesa di conferma')
    else:
        parts.append('OCI 0 · neutro' if oci == 0 else f'OCI {oci:+.1f}' if finite(oci) else 'OCI non disponibile')
    return ' · '.join(parts).replace('.', ',')


def origin_number(value, digits=2, signed=False):
    if not finite(value):
        return '—'
    return (('+' if signed and value > 0 else '')+f'{value:.{digits}f}').replace('.', ',')


def market_origin(spec, rates, record, *, conversion=False):
    """Explain the saved probability and price without changing admission or ranking."""
    kind, period = spec['kind'], spec['period']
    home_ht, away_ht, home_st, away_st, home_ft, away_ft = (
        rates[key] for key in ('home_ht', 'away_ht', 'home_st', 'away_st', 'home_ft', 'away_ft'))
    ht, st, ft = (origin_number(total) for total in (home_ht+away_ht, home_st+away_st, home_ft+away_ft))
    prob = origin_number(100*record['calibrated'], 1)
    fair_odd = origin_number(record['model_fair_odd'])
    comparison = f'Prob. V7 {prob}% → Quota equa {fair_odd}.'
    evidence = record.get('pricing_evidence') or {}
    value, movement = evidence.get('value_relation') or {}, evidence.get('movement_relation') or {}
    if value.get('status') == 'verified':
        comparison += (f" Fair stesso operatore {origin_number(100*value['fair_probability'], 1)}%"
                       f" · Pareggio economico {origin_number(100*value['break_even_probability'], 1)}%.")
        if value['fair_advantage_below_margin']:
            comparison += ' Il vantaggio sul fair non copre interamente l’aggio; EV originale negativo.'
    if movement.get('status') == 'verified':
        comparison += (f" Finestra stesso operatore: quota {origin_number(movement['net_delta_pct'], 1, True)}%"
                       f" · fair {origin_number(movement['fair_delta_pp'], 1, True)} pp"
                       f" · aggio {origin_number(movement['margin_delta_pp'], 1, True)} pp.")
    qualification = record.get('confirmation') or {}
    if qualification.get('label'):
        return explain_deficit(dict(origin_badge=qualification['label'],
            origin_tooltip=f"{qualification['detail']} {comparison}"),market_id(spec),record)
    niche = record['niche_id']
    if niche == 'fav_home_pt_vulnerable':
        badge = NICHE_LABELS[niche]
        text = f"Favorita casa con spinta precoce (λ 1°T casa {origin_number(home_ht)}) e difesa vulnerabile nei primi 45′ contro un ospite incisivo."
    elif niche == 'balanced_1x2_inversion':
        badge = NICHE_LABELS[niche]
        share = 100*home_ht/(home_ht+away_ht) if home_ht+away_ht else None
        text = f"Quote 1 e 2 in equilibrio con movimento incrociato dall’apertura. Peso gol 1°T della casa {origin_number(share, 1)}%."
    elif niche == 'bookmaker_shift_rebound':
        badge = NICHE_LABELS[niche]
        text = (f"Mercato 1°T in risalita su base offensiva solida (λ 1°T totale {ht}) e compressione sul finale."
                if conversion else
                f"Mercato 1°T osservato per il rimbalzo su base offensiva solida (λ 1°T totale {ht}) e il confronto con il finale.")
    elif niche == 'pt_st_symmetry_11_22':
        badge = NICHE_LABELS[niche]
        text = f"Alto volume atteso (λ 90′ {ft}) distribuito tra 1° tempo (λ {ht}) e 2° tempo (λ {st})."
    else:
        badge, text = None, None
    if badge:
        return explain_deficit(dict(origin_badge=badge, origin_tooltip=f'{text} {comparison}'), market_id(spec), record)

    odd, ev, low = (record[key] for key in ('odd', 'ev', 'ev_low'))
    move, quote = record['features'], record.get('quote') or {}
    first = quote.get('first_odd') or quote.get('opening_odd')
    delta, oci, margin = (move.get(key) for key in ('opening_delta_pct', 'oci', 'margin_pct'))
    if finite(odd) and odd > 1:
        if not finite(delta) and finite(first) and first > 1:
            delta = 100*(odd/first-1)
        shown_odd, opening = origin_number(odd), origin_number(first)
        change, flow = origin_number(delta, 1, True), origin_number(oci, 1, True)
        ev_pct = origin_number(100*ev, 1, True)+'%' if finite(ev) else '—'
        low_pct = origin_number(100*low, 1, True)+'%' if finite(low) else '—'
        if (finite(oci) and oci > 0 and (not qualification or qualification.get('flow_confirmed'))
                and (record['tier'] == 'PLATINUM' or oci >= 30 and finite(delta) and delta <= -3+1e-9)):
            badge = f'Flusso OCI {flow}'
            books = '/'.join(origin_number(move.get(key), 0) for key in ('agreeing_books', 'paired_books'))
            change_pct = change+'%' if finite(delta) else '—'
            text = f"Calo quota {change_pct} dall’apertura ({opening} → {shown_odd}). Operatori concordi {books} · EV {ev_pct}."
        elif finite(ev) and (record['tier'] == 'GOLD' or ev > 0 and finite(low) and low >= 0):
            if finite(oci) and oci < 0:
                badge = 'Valore Contrarian'
                text = f'Quota bookmaker {shown_odd} · EV {ev_pct} · EV prudente {low_pct} · OCI {flow}.'
            else:
                badge = f'Valore +EV ({origin_number(100*ev, 1)}%)'
                aggio = origin_number(margin, 1)+'%' if finite(margin) else 'non disponibile'
                text = f'Quota bookmaker {shown_odd} sopra la quota equa V7 · Aggio {aggio}.'
        elif finite(delta) and abs(delta) >= 2.5-1e-9:
            badge = 'Rialzo senza conferma' if delta > 0 else 'Quota in calo, conferma insufficiente'
            text = f"Variazione dalla prima osservata {opening} a {shown_odd} ({change}%) · OCI {flow}. Il solo movimento non qualifica la proposta."
        if badge:
            return explain_deficit(dict(origin_badge=badge, origin_tooltip=f'{text} {comparison}'), market_id(spec), record)

    if kind in JOINT_KINDS:
        badge = 'Incrocio 1°T+2°T'
        text = f'Probabilità congiunta dalle distribuzioni del 1°T (λ {ht}) e del 2°T (λ {st}).'
    elif period == 'ht':
        badge = 'Bilanciamento 1°T' if kind == 'btts' else f'Ritmo 1°T (λ {ht})'
        text = (f"Gol attesi nei primi 45′ · λ Casa {origin_number(home_ht)} · Ospite {origin_number(away_ht)}."
                if kind == 'btts' else f"Volume gol atteso nei primi 45′ · λ totale {ht}.")
    elif period == 'sh':
        badge = 'Spinta Ripresa 2°T' if kind == 'btts' else f'Dinamica 2°T (λ {st})'
        text = (f'Gol attesi nella ripresa · λ Casa {origin_number(home_st)} · Ospite {origin_number(away_st)}.'
                if kind == 'btts' else f'Volume gol atteso nella ripresa · λ totale {st}.')
    elif kind == 'btts':
        badge = "Indice GG 90'"
        text = f"Marcatura congiunta sui 90′ · λ Casa {origin_number(home_ft)} · Ospite {origin_number(away_ft)}."
    elif kind in ('result', 'dnb', 'handicap'):
        home, away = origin_number(home_ft), origin_number(away_ft)
        badge = f"Forza 90' ({home}-{away})"
        text = f"Gol attesi sui 90′ · λ Casa {home} · Ospite {away}."
    else:
        badge = f"Volume 90' (λ {ft})"
        text = f"Proiezione Poisson sui 90′ · λ totale {ft}."
    return explain_deficit(dict(origin_badge=badge, origin_tooltip=f'{text} {comparison}'), market_id(spec), record)


def signal(key, row, reason, *, relaxed=False):
    return dict(market_id=key, source_market_id=row['source_market_id'], label=row['label'],
                odd=row['odd'], probability=row['calibrated'], ev=row['ev'], ev_low=row['ev_low'],
                model_fair_odd=row.get('model_fair_odd'), quote_state=row.get('quote_state'),
                tier=row['tier'], badge=BADGES.get(row['tier']), horizon=row['horizon'],
                horizon_label=TAGS[row['horizon']], niche_id=row['niche_id'],
                niche_label=NICHE_LABELS.get(row['niche_id']), reasons=[reason],
                motivation=selection_motivation(row, reason, relaxed),
                **{field: row[field] for field in ('origin_badge', 'origin_tooltip', 'selection_context',
                    'lambda_profile', 'history_support', 'decision_quality_policy', 'decision_origin',
                    'decision_origin_label', 'field_verdict', 'market_verdict', 'two_engines',
                    'validation_label', 'steam_vulnerable',
                    *OPPOSITE_FIELDS, *PRICE_UPGRADE_FIELDS) if field in row})


DECISION_ORIGIN_ORDER = {
    'CONVERGENZA_AB': 0,
    'PREVALENZA_MERCATO': 1,
    'PREVALENZA_CAMPO': 2,
    'STUDIO': 3,
}
ACTIVE_MARKET_VERDICTS = {
    'CONFERMA_GOL', 'DOMINIO_SENSO_UNICO', 'RIALZO_CHIUSURA', 'SOVRAPREZZO_CONTRARIAN',
}
STRUCTURAL_FIELD_VERDICTS = {
    'APERTA_EQUILIBRATA', 'RITMO_PT_ALTO', 'DOMINIO_FAVORITA', 'GARA_CHIUSA',
}
TRACK_PAIR_POLICY = 'V7_TRIAD_PAIRED_PATHS_20261208_V3'


def _role_in_band(role, event, odd):
    from v7_triad import in_band
    if not finite(odd) or odd <= 1:
        return False
    if role != 'high_odds_shot':
        return in_band(role, odd)
    try:
        spec = json.loads(event) if isinstance(event, str) else event
    except (TypeError, ValueError):
        return False
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    if kind == 'result' and period == 'ft' and side in ('1', '2'):
        return 3.00 <= odd <= 7.50
    if kind == 'btts' and period == 'ht' and side == 'yes':
        return 3.50 <= odd <= 6.50
    if kind == 'total' and period == 'ht' and side == 'over' and line == 2.5:
        return 4.00 <= odd <= 7.50
    return odd >= 3.00


def _hard_safety_reasons(role, event, row, field, market):
    try:
        spec = json.loads(event) if isinstance(event, str) else event
    except (TypeError, ValueError):
        return ('mercato_non_valido',)
    if not isinstance(spec, dict):
        return ('mercato_non_valido',)
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    edge = row.get('vs_market_pp')
    reasons = []
    favorite = (market.get('favorite') or {}).get('odd')
    if (finite(favorite) and favorite <= 1.35
            and market_id(spec) in (GG_FT, GG, GG_SH, GG_BOTH, GG_CARRY)):
        reasons.append('gg_favorita_quota_fino_a_1_35')
    if kind == 'total' and period == 'ft' and side == 'over' and line == 3.5:
        if not finite(field.get('lambda_ft')) or field['lambda_ft'] < 3.15:
            reasons.append('over35_lambda_ft_sotto_3_15')
        if not finite(edge) or edge < 0:
            reasons.append('over35_vs_mercato_negativo')
        if (row.get('confirmation') or {}).get('label') == 'Rialzo senza conferma':
            reasons.append('over35_rialzo_senza_conferma')
    if period == 'sh' and (kind == 'total' and side == 'over'
                           or kind == 'btts' and side == 'yes'):
        if not finite(edge) or edge < 0:
            reasons.append('secondo_tempo_vs_mercato_negativo')
    if kind == 'btts' and period in ('ft', 'ht') and side == 'yes':
        weaker = field.get('weaker_side_lambda')
        weak_favorite = (finite(favorite) and favorite <= 1.45
                         and finite(weaker) and weaker < .85)
        contrarian_niche = (role == 'high_odds_shot' and period == 'ht'
                            and market.get('verdict') == 'SOVRAPREZZO_CONTRARIAN')
        if weak_favorite and not contrarian_niche:
            reasons.append('gg_favorita_sbilanciata')
    return tuple(reasons)


def _rising_at_least_four(row):
    features = row.get('features') or {}
    confirmation = row.get('confirmation') or {}
    return any(finite(value) and value >= 4.0 for value in (
        confirmation.get('opening_delta_pct'), features.get('opening_delta_pct'),
        features.get('net_delta_pct'), features.get('delta_pct'),
        row.get('opening_delta_pct'), row.get('delta_pct')))


def _rising_exception_allowed(role, event, row, market):
    """Only the explicit contrarian GG PT niche may survive the rise filter."""
    features = row.get('features') or {}
    return (role == 'high_odds_shot' and event == GG
            and market.get('verdict') == 'SOVRAPREZZO_CONTRARIAN'
            and features.get('oci_state') not in ('historical', 'missing')
            and finite(features.get('oci')) and features['oci'] < -50)


def _studio_quality_allowed(event, row):
    """Keep the unaccredited coverage fallback positive, priced, and out of 2H."""
    edge = row.get('vs_market_pp')
    margin = (row.get('features') or {}).get('margin_pct')
    if not finite(edge) or edge < 0 or not finite(margin) or not 0 <= margin <= 8.0:
        return False
    return event not in {GG_SH, GOAL['over15_sh'], GOAL['over25_sh']}


def _documented_underdog_in_closure(event, row, market):
    """A move against the favorite can coexist with a closing goal total."""
    favorite = market.get('favorite') or {}
    opposing_win = {'1': RESULTS['2'], '2': RESULTS['1']}.get(favorite.get('side'))
    confirmation = row.get('confirmation') or {}
    return (market.get('verdict') == 'RIALZO_CHIUSURA'
            and (market.get('accreditation') or {}).get('grade') == 'FORTE'
            and event == opposing_win and _rising_at_least_four(favorite)
            and confirmation.get('direction') == 'down' and confirmation.get('value_qualified') is True)


def _current_decision_quote(row, market):
    quote = row.get('quote') or {}
    updated, observed = quote.get('provider_updated_at'), quote.get('quote_observed_at')
    captured, kickoff = market.get('captured_at'), market.get('kickoff')
    return (quote.get('bookmaker_id') is not None
            and prematch_observation(updated, observed, captured, kickoff)
            and fresh(updated, captured, kickoff))


def _with_closure_sources(market, records):
    """Keep current contract evidence separate from the broader closing scenario."""
    if market.get('verdict') != 'RIALZO_CHIUSURA':
        return market
    sources, over25_updates = set(), set()
    for key, row in records.items():
        event = row.get('price_upgrade_control_market') or key
        if (event in (GOAL['over25_ft'], GG_FT, GOAL['over15_ht'])
                and not row.get('price_replaced_by') and finite(row.get('odd'))
                and row['odd'] > 1 and _rising_without_confirmation(row)
                and _current_decision_quote(row, market)):
            sources.add(event)
            if event == GOAL['over25_ft']:
                quote = row['quote']
                over25_updates.add((str(quote['bookmaker_id']), utc(quote['provider_updated_at'])))
    return {**market, 'closure_sources': sorted(sources),
            'over25_closure_updates': [{'bookmaker_id': book, 'provider_updated_at': updated}
                                       for book, updated in sorted(over25_updates)]}


def _own_price_falling(row):
    opening = (row.get('confirmation') or {}).get('opening_delta_pct')
    return finite(opening) and opening < 0 and _stable_or_down(row)


def _under25_market_evidence(row, market):
    if not _current_decision_quote(row, market):
        return None
    if _own_price_falling(row):
        return 'calo_under25_ft'
    quote = row['quote']
    own_update = {'bookmaker_id': str(quote['bookmaker_id']),
                  'provider_updated_at': utc(quote['provider_updated_at'])}
    if (own_update in market.get('over25_closure_updates', ())
            and not any(v > 0 for v in _delta_values(row))):
        return 'rialzo_over25_ft'
    return None


def _field_supports_price(row):
    stats, odd = row.get('statistics'), row.get('odd')
    return (row.get('supported') is True and finite(stats) and 0 < stats <= 1
            and finite(odd) and odd > 1 and stats * odd > 1)


def _documented_first_half_in_closure(event, row, market):
    """A closed FT outlook can still allow a separately evidenced first-half study."""
    if (event not in (GG, GOAL['over15_ht']) or market.get('verdict') != 'RIALZO_CHIUSURA'
            or GOAL['over15_ht'] in market.get('closure_sources', ())):
        return False
    return (_field_supports_price(row) and _current_decision_quote(row, market)
            and not row.get('opposite_conflict_flag')
            and _own_price_falling(row) and _healthy(row)
            and (row.get('features') or {}).get('oci_state') in ('current', 'neutral'))


def _line_decision(role, event, row, field, market):
    decision = candidate_decision(role, event, row, field, market)
    if event == UNDER25_FT and market.get('verdict') == 'RIALZO_CHIUSURA':
        if not _under25_market_evidence(row, market):
            return {**decision, 'allowed': False, 'decision_basis': 'NO_BET',
                    'reason': 'chiusura_non_confermata_sulla_linea_ft'}
        if decision.get('decision_basis') == 'CONVERGENZA' and not _field_supports_price(row):
            return {**decision, 'decision_basis': 'PREVALENZA_MERCATO',
                    'reason': 'statistica_sotto_soglia_quota'}
    return decision


def _market_coherent(role, event, row, market):
    try:
        spec = json.loads(event) if isinstance(event, str) else event
    except (TypeError, ValueError):
        return False
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    verdict = market.get('verdict')
    favorite = (market.get('favorite') or {}).get('side')
    if verdict == 'RIALZO_CHIUSURA':
        return (kind == 'result' and period == 'ft' and side == favorite
                or event == UNDER25_FT and bool(_under25_market_evidence(row, market)))
    if verdict == 'DOMINIO_SENSO_UNICO':
        return (kind == 'result' and period == 'ft' and side == favorite
                or kind == 'total' and period == 'ft' and side == 'over' and line == 2.5
                and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma')
    if verdict == 'CONFERMA_GOL':
        return (kind == 'total' and side == 'over' or kind == 'btts' and side == 'yes') \
            and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma'
    if verdict == 'SOVRAPREZZO_CONTRARIAN':
        return role == 'high_odds_shot' and kind == 'btts' and period == 'ht' and side == 'yes'
    return False


def _field_coherent(role, event, row, field):
    try:
        spec = json.loads(event) if isinstance(event, str) else event
    except (TypeError, ValueError):
        return False
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    if (kind in ('total', 'btts') and side in ('over', 'yes')
            and (row.get('confirmation') or {}).get('label') == 'Rialzo senza conferma'):
        return False
    verdict = field.get('verdict')
    if verdict == 'GARA_CHIUSA':
        return (kind == 'total' and period == 'ft' and side == 'under' and line == 2.5
                and finite(row.get('odd')) and row['odd'] >= 1.60)
    if verdict == 'DOMINIO_FAVORITA':
        return (kind == 'result' and period == 'ft'
                and side == field.get('field_winner'))
    if verdict == 'RITMO_PT_ALTO':
        return ((kind == 'total' and period == 'ht' and side == 'over')
                or (kind == 'btts' and period == 'ht' and side == 'yes')
                or kind == 'halves_total' and spec.get('line') == .5 and spec.get('extra') == .5)
    if verdict == 'APERTA_EQUILIBRATA':
        return ((kind == 'total' and side == 'over')
                or kind == 'btts' and side == 'yes'
                or kind == 'halves_total')
    return False


def _origin_for_candidate(role, event, row, field, market):
    decision = _line_decision(role, event, row, field, market)
    if event == UNDER25_FT and market.get('verdict') == 'RIALZO_CHIUSURA':
        decision['under25_evidence'] = _under25_market_evidence(row, market)
    basis = decision.get('decision_basis')
    market_support = _market_coherent(role, event, row, market)
    if decision.get('allowed') is True and basis == 'CONVERGENZA' and market_support:
        return 'CONVERGENZA_AB', decision
    if (market_support and (market.get('accreditation') or {}).get('grade') in ('MEDIO', 'FORTE')
            and not _rising_at_least_four(row)
            and market.get('verdict') in ACTIVE_MARKET_VERDICTS):
        decision = {**decision, 'decision_basis': 'PREVALENZA_MERCATO',
                    'reason': 'coerente_con_verdetto_mercato'}
        return 'PREVALENZA_MERCATO', decision
    if (market.get('verdict') == 'NEUTRA' and market.get('neutral_stable') is True
            and field.get('verdict') in STRUCTURAL_FIELD_VERDICTS
            and (decision.get('field_accreditation') or field.get('accreditation') or {}).get('grade')
                in ('FORTE', 'MEDIO')
            and _field_coherent(role, event, row, field)):
        decision = {**decision, 'decision_basis': 'PREVALENZA_CAMPO',
                    'reason': 'coerente_con_struttura_campo'}
        return 'PREVALENZA_CAMPO', decision
    reason = 'copertura_studio'
    if _documented_underdog_in_closure(event, row, market):
        reason = 'calo_esito_documentato_in_gara_chiusa'
    elif _documented_first_half_in_closure(event, row, market):
        reason = 'calo_primo_tempo_documentato'
    elif decision.get('reason') == 'chiusura_non_confermata_sulla_linea_ft':
        reason = decision['reason']
    return 'STUDIO', {'allowed': True, 'decision_basis': 'STUDIO', 'reason': reason,
                      'field_accreditation': decision.get('field_accreditation'),
                      'market_accreditation': decision.get('market_accreditation')}


def _coherence_spec(value):
    if isinstance(value, dict) and 'kind' not in value:
        value = (value.get('event') or value.get('price_upgrade_control_market')
                 or value.get('market_id') or value.get('key'))
    try:
        spec = json.loads(value) if isinstance(value, str) else value
        return canonical(spec) if isinstance(spec, dict) else None
    except (TypeError, ValueError):
        return None


def _is_total(spec, period, side, line):
    return (spec.get('kind') in ('total', 'asian_total') and spec.get('period') == period
            and spec.get('side') == side and spec.get('line') == line)


def _result_sign(spec):
    if spec.get('period') != 'ft':
        return None
    if spec.get('kind') == 'result' and spec.get('side') in ('1', 'x', '2'):
        return spec['side']
    if (spec.get('kind') == 'handicap' and spec.get('line') == -.5
            and spec.get('side') in ('home', 'away')):
        return '1' if spec['side'] == 'home' else '2'
    return None


def is_coherent_with_selected(candidate, selected_picks):
    """Reject a candidate that contradicts a higher-priority Triad slot."""
    candidate_spec = _coherence_spec(candidate)
    if candidate_spec is None:
        return False
    candidate_id = market_id(candidate_spec)
    if isinstance(selected_picks, dict):
        selected_picks = selected_picks.values()
    higher = []
    for selected in selected_picks or ():
        selected_spec = _coherence_spec(selected)
        if selected_spec is None:
            continue
        selected_id = market_id(selected_spec)
        higher.append(selected_id)

        if _is_total(selected_spec, 'ft', 'under', 2.5) and candidate_id in UNDER25_CONFLICTS:
            return False
        if _is_total(selected_spec, 'ft', 'under', 3.5) and candidate_id in UNDER35_CONFLICTS:
            return False
        if selected_id in OVER35_OR_GG_BOTH and candidate_id in UNDER35_HIGH_GOAL_CONFLICTS:
            return False
        if selected_id in HIGH_GOAL_SCENARIOS and candidate_id in HIGH_GOAL_CONFLICTS:
            return False

        if (selected_spec.get('kind') == 'btts' and selected_spec.get('side') == 'yes'
                and selected_spec.get('period') in ('ft', 'ht')
                and (candidate_spec.get('kind') == 'btts'
                     and candidate_spec.get('side') == 'no'
                     and candidate_spec.get('period') in ('ft', 'ht')
                     or _is_total(candidate_spec, 'ft', 'under', 1.5))):
            return False
        if (selected_spec.get('kind') == 'btts' and selected_spec.get('period') == 'ft'
                and selected_spec.get('side') == 'no'
                and candidate_spec.get('kind') == 'btts'
                and candidate_spec.get('side') == 'yes'
                and candidate_spec.get('period') in ('ft', 'ht', 'sh')):
            return False
    # One score must settle the entire slip, including PT/ST legs and AH aliases.
    # For example, Under 1.5 PT cannot win with GG PT, in either role order.
    return not higher or compatible(candidate_id, *higher)


def _low_goal_contract(spec):
    return (spec['kind'], spec['side']) in (('total', 'under'), ('btts', 'no'))


def _fits_strong_market(event, row, market):
    """Broader scenario compatibility does not grant market accreditation."""
    verdict = market.get('verdict')
    if (market.get('accreditation') or {}).get('grade') != 'FORTE' or verdict not in ACTIVE_MARKET_VERDICTS:
        return True
    spec = json.loads(event)
    kind, side = spec['kind'], spec['side']
    if verdict == 'CONFERMA_GOL':
        return event in COMBO_LEGS or (kind, side) in (('total', 'over'), ('btts', 'yes'))
    if verdict == 'SOVRAPREZZO_CONTRARIAN':
        # Both teams scoring before half-time also supports GG FT and Over 1.5 PT.
        return event in (GG, GG_FT, GOAL['over15_ht'], GG_CARRY, GG_BOTH)
    sign = _result_sign(spec)
    if sign:
        return (sign == (market.get('favorite') or {}).get('side')
                or _documented_underdog_in_closure(event, row, market))
    if verdict == 'RIALZO_CHIUSURA':
        return _low_goal_contract(spec) or _documented_first_half_in_closure(event, row, market)
    # Favorite dominance with the FT Over holding, without requiring the underdog to score.
    return (kind, side) in (('total', 'over'), ('btts', 'no')) or event in (BOTH_GOALS, OVER_CARRY)


def _track_score(role, probability, odd):
    if not finite(probability) or not 0 < probability <= 1:
        return (float('-inf'), float('-inf'))
    value = probability * odd - 1
    return (probability, value) if role == 'most_probable' else (value, probability)


def _track_pair(role, candidates, field, market):
    """Freeze competing independent contracts only in an unresolved, moderate market."""
    if ((market.get('accreditation') or {}).get('grade') != 'MEDIO'
            or market.get('verdict') not in ACTIVE_MARKET_VERDICTS
            or field.get('verdict') not in STRUCTURAL_FIELD_VERDICTS
            or (field.get('accreditation') or {}).get('grade') not in ('MEDIO', 'FORTE')
            or decision_alignment(field, market) != 'DIVERGENZA'):
        return None
    arms = {}
    for name in ('campo', 'mercato'):
        options = []
        for key, event, row in candidates:
            p = row.get('statistics' if name == 'campo' else 'fair')
            edge, margin = row.get('vs_market_pp'), (row.get('features') or {}).get('margin_pct')
            if not (finite(p) and 0 < p <= 1 and finite(edge) and edge >= 0
                    and finite(margin) and 0 <= margin <= 8):
                continue
            if name == 'campo':
                if not row.get('supported') or not _field_coherent(role, event, row, field):
                    continue
            elif _rising_at_least_four(row) or not _market_coherent(role, event, row, market):
                continue
            score = _track_score(role, p, row['odd'])
            options.append((-score[0], -score[1], key, row['odd']))
        if not options:
            return None
        _, _, key, odd = min(options)
        arms[name] = {'market_id': key, 'odd': odd}
    if arms['campo']['market_id'] == arms['mercato']['market_id']:
        return None
    return dict(policy=TRACK_PAIR_POLICY, group='|'.join((role, field['verdict'], market['verdict'])), **arms)


def elect_two_track_slots(records, rates, favorite, decision_paths, *, preferences=None, certify_candidate=None):
    """Fix the roles in order, ranking only distinct, compatible executable contracts."""
    field = decision_paths['field']
    market = _with_closure_sources(decision_paths['market'], records)
    current_prices = [v for v in (favorite, (market.get('favorite') or {}).get('odd')) if finite(v) and v > 1]
    guard_market = {**market, 'favorite': {'odd': min(current_prices)}} if current_prices else market
    selected, used = {}, set()
    for role in SIGNAL_ROLES:
        priorities = STRICT_FIRST[role] + STRICT_RESERVE[role]
        if role == 'recommended_alternative' and (
                field.get('verdict') == 'GARA_CHIUSA' or market.get('verdict') == 'RIALZO_CHIUSURA'):
            priorities += (UNDER25_FT,)
        allowed_markets = set(priorities)
        in_band, safe = [], []
        for key, row in records.items():
            event = row.get('price_upgrade_control_market') or key
            odd = row.get('odd')
            if (event not in allowed_markets or row.get('price_replaced_by')
                    or not _role_in_band(role, event, odd)):
                continue
            in_band.append((key, event, row))
            reasons = _hard_safety_reasons(role, event, row, field, guard_market)
            if not reasons:
                safe.append((key, event, row))
        if not in_band:
            selected[role] = dict(key=None, event=None, reason='Nessuna quota in fascia',
                                  origin=None, decision={})
            continue
        if not safe:
            selected[role] = dict(key=None, event=None, reason='Bloccato da paletti di sicurezza',
                                  origin=None, decision={'safety_blocked': True})
            continue
        safe = [(key, event, row) for key, event, row in safe
                if not _rising_at_least_four(row)
                or _rising_exception_allowed(role, event, row, market)]
        if not safe:
            selected[role] = dict(key=None, event=None, reason='Bloccato da rialzo quota',
                                  origin=None, decision={'rise_blocked': True})
            continue
        if market.get('verdict') == 'RIALZO_CHIUSURA':
            safe = [(key, event, row) for key, event, row in safe
                    if not _low_goal_contract(json.loads(event)) or _current_decision_quote(row, market)]
            if not safe:
                selected[role] = dict(key=None, event=None, reason='Quota di chiusura da aggiornare',
                                      origin=None, decision={'closing_quote_unconfirmed': True})
                continue
        safe = [item for item in safe if item[1] not in used]
        if not safe:
            selected[role] = dict(key=None, event=None, reason='Mercato già proposto',
                                  origin=None, decision={})
            continue
        safe = [(key, event, row) for key, event, row in safe
                if is_coherent_with_selected(event, selected.values()) and _fits_strong_market(event, row, market)]
        if not safe:
            selected[role] = dict(key=None, event=None, reason='Nessun mercato coerente',
                                  origin=None, decision={'coherence_blocked': True})
            continue
        ranked = []
        pair = _track_pair(role, safe, field, market)
        history = (preferences or {}).get(pair['group'], {}) if pair else {}
        winner = history.get('winner')
        for key, event, row in safe:
            origin, decision = _origin_for_candidate(role, event, row, field, market)
            preferred = bool(pair and winner in ('campo', 'mercato') and pair[winner]['market_id'] == key)
            if preferred and origin != 'CONVERGENZA_AB':
                origin = 'PREVALENZA_CAMPO' if winner == 'campo' else 'PREVALENZA_MERCATO'
                decision = {**decision, 'allowed': True, 'decision_basis': origin,
                            'reason': 'confronto_storico_appaiato', 'track_history': history}
            if origin == 'STUDIO':
                if not _studio_quality_allowed(event, row):
                    continue
                if (decision['reason'] == 'chiusura_non_confermata_sulla_linea_ft'
                        and not (finite(row.get('ev')) and row['ev'] > 0)):
                    continue
            edge, ev, probability = row.get('vs_market_pp'), row.get('ev'), row.get('calibrated')
            stats, fair = row.get('statistics'), row.get('fair')
            if origin == 'CONVERGENZA_AB':
                track_p = min(stats, fair) if finite(stats) and finite(fair) else None
            else:
                track_p = stats if origin == 'PREVALENZA_CAMPO' else fair
            track_score = (0, 0) if origin == 'STUDIO' else _track_score(role, track_p, row['odd'])
            proof = certify_candidate(key, event, row, origin, decision) if certify_candidate else {}
            rank = (origin != 'CONVERGENZA_AB', not preferred,
                    DECISION_ORIGIN_ORDER[origin], -TIER_RANK.get(proof.get('tier'), 0),
                    -track_score[0], -track_score[1],
                    -(edge if finite(edge) else float('-inf')),
                    -(ev if finite(ev) else float('-inf')),
                    -(probability if finite(probability) else float('-inf')),
                    priorities.index(event), key)
            ranked.append((rank, key, event, row, origin, decision, proof))
        if not ranked:
            selected[role] = dict(key=None, event=None,
                                  reason='Nessun candidato Studio conforme ai paletti di qualità',
                                  origin=None, decision={'quality_blocked': True})
            continue
        rank, key, event, row, origin, decision, proof = min(ranked, key=lambda choice: choice[0])
        used.add(event)
        selected[role] = dict(key=key, event=event, row=row, reason=None,
                              rank=rank, origin=origin, decision=decision, proof=proof, track_pair=pair)
    return selected


def mark_opposite_conflicts(records, sources, as_of, kickoff):
    """Compare executable opposite prices in this same immutable snapshot."""
    for key, row in records.items():
        spec = json.loads(key)
        kind, side = spec.get('kind'), spec.get('side')
        reverse = ({'over': 'under', 'under': 'over'} if kind == 'total' else
                   {'yes': 'no', 'no': 'yes'} if kind == 'btts' else {})
        opposite = market_id({**spec, 'side': reverse[side]}) if side in reverse else None
        opposites = {opposite} if opposite else set()
        if empirical_active(as_of) and spec.get('period') == 'ft':
            if kind == 'result' and side in ('1','2') or kind == 'handicap' and spec.get('line') == -.5:
                home = side in ('1','home')
                opposites.update((market_id(specification('dc','ft','x2' if home else '1x')),
                                  market_id(specification('handicap','ft','away' if home else 'home',.5))))
        quote = row.get('quote') or {}
        matches = []
        # Sources include all recorded representations of the same contract.
        for source in sources.values():
            other_id = market_id(canonical(source.get('spec') or {}))
            other = records.get(other_id) or {}
            if (other_id not in opposites
                    or not price_usable(source, as_of, kickoff) or not price_identity(source)
                    or not finite(other.get('calibrated'))
                    or not isclose(row['calibrated']+other['calibrated'],1.,rel_tol=0,abs_tol=1e-7)):continue
            same = str(source['bookmaker_id']) == str(quote.get('bookmaker_id')) if quote.get('bookmaker_id') is not None else None
            ev = other['calibrated']*source['odd']-1
            matches.append((ev >= 0, same is True, ev, str(source['id']), source, same))
        best = max(matches, key=lambda v:v[:4]) if matches else None
        conflict = bool(best and best[0] and finite(row.get('ev')) and row['ev'] < 0 and
                        finite(row.get('odd')) and row.get('quote'))
        evidence = dict(opposite_market=market_id(canonical(best[4]['spec'])) if best else opposite, opposite_odd=best[4]['odd'] if best else None,
            opposite_ev=best[2] if best else None, opposite_margin_pct=best[4].get('selected_margin_pct') if best else None,
            opposite_same_operator=best[5] if best else None, cross_same_operator=best[5] if best else None,
            opposite_conflict_flag=conflict,
            opposite_quote_observed_at=utc(best[4].get('quote_observed_at')) if best else None)
        row.update(evidence)
        source = sources.get(row['source_market_id'])
        if source is not None:
            source.update(evidence)
            if conflict:
                for name in ('opportunity', 'platinum'):
                    decision = source.get(name)
                    if decision:
                        decision.update(eligible=False, strict_eligible=False, rank=None,
                            reasons=list(dict.fromkeys([*(decision.get('reasons') or []), 'opposite_value_conflict'])))
        if conflict:row['edge_exclusions'].append('opposite_value_conflict')


def routing_markets(role_markets, records):
    """Transfer admission only to the real, verified better-price contract."""
    result = {role:set(markets) for role,markets in role_markets.items()}
    for markets in result.values():
        for key in list(markets):
            better = records.get(key, {}).get('price_replaced_by')
            if better in records:
                markets.remove(key);markets.add(better)
    return result


def selection_quality_rank(role, key, row):
    ev = row.get('ev'); margin = (row.get('features') or {}).get('margin_pct')
    profile = row.get('lambda_profile') or {}
    event = row.get('price_upgrade_control_market', key)
    preferred = (role != 'most_probable' or event in BASE_MARKETS and finite(row.get('odd'))
                 and 1.55 <= row['odd'] <= 2.15 and row['calibrated'] >= .45)
    return (not row.get('opposite_conflict_flag'), finite(ev) and ev >= 0,
            preferred, not profile.get('weak_side', False))


def fill_study_slots(triad, records, allow_model_estimates, allow_unpriced, locked, role_markets,
                     ranker=None, candidate_filter=None):
    model_only = not any(finite(row['odd']) for row in records.values())
    if model_only and not allow_unpriced:
        return
    fixed = set(locked.values()) | {pick['market_id'] for pick in triad.values() if pick}
    options, standard = {}, {}
    for role, pick in triad.items():
        if pick:
            continue
        floor, minimum, maximum = STUDY_LIMITS[role]
        locked_market = locked.get(role)
        candidates, preferred = [None], set()
        available = {locked_market} & records.keys() if locked_market else records.keys() - fixed
        for key in available:
            row = records[key]
            if candidate_filter and not candidate_filter(role,key,row,fixed):
                continue
            if row['spec_kind'] not in ('result', 'total', 'btts', *JOINT_KINDS) and not row.get('price_upgrade_source'):
                continue
            is_estimate = not finite(row['odd'])
            if is_estimate and not (model_only or allow_model_estimates):
                continue
            value = row['model_fair_odd'] if is_estimate else row['odd']
            if not operational_role_allowed(role,json.loads(key),value,row.get('ev'),(row.get('features') or {}).get('margin_pct')):
                continue
            in_role = key in role_markets[role]
            if not in_role and not locked_market:
                continue  # Outside-role observations belong in the full matrix.
            if not (finite(value) and value > 1 and 0 < row['calibrated'] <= 1):
                continue
            within_limits = (row.get('study_supported') and row['calibrated'] >= floor
                             and minimum <= value <= maximum and (in_role or not model_only))
            if (locked_market or within_limits or in_role) and compatible(key, *fixed):
                candidates.append(key)
                if within_limits and in_role:
                    preferred.add(key)
        options[role], standard[role] = candidates, preferred
    if not options:
        return

    def score(picks):
        # Keep the standard choices wherever a complete, compatible triad
        # permits it. Rank relaxed candidates by their calibrated probability.
        ranks = []
        for role, key in zip(options, picks):
            if key is None:
                ranks.append((0, False, 0., 0., ''))
                continue
            row = records[key]
            preferred = key in standard[role] and not row.get('opposite_conflict_flag')
            ranking = (*selection_quality_rank(role,key,row),*(ranker(role,key,row) if ranker else (row['calibrated'],row['ev'] or 0.,key)))
            ranks.append((2 if preferred else 1, preferred and finite(row['odd']),*ranking))
        # A third relaxed filler must not displace a standard role candidate.
        return (sum(rank[0] == 2 for rank in ranks), sum(rank[0] > 0 for rank in ranks),
                sum(rank[1] for rank in ranks), ranks)

    def valid(picks):
        extra = [key for key in picks if key is not None]
        return not extra or len(set(extra)) == len(extra) and compatible(extra[0], *extra[1:], *fixed)

    best = max(filter(valid, product(*options.values())), key=score)
    for role, key in zip(options, best):
        if key is not None:
            row = records[key]
            estimate = row['odd'] is None
            study_row = {**row, 'tier': 'BLU', 'quote_state': 'model_estimate' if estimate else row['quote_state']}
            triad[role] = {**signal(key, study_row, 'stima_modello' if estimate else 'solo_studio',
                                    relaxed=key not in standard[role]), 'study_only': True}


def role_rank(role, key, row):
    prefix = selection_quality_rank(role,key,row)
    adjusted = row['ev']-margin_friction((row.get('features') or {}).get('margin_pct'))
    if role == 'most_probable':
        return (*prefix, row['calibrated'], row['ev_low'], adjusted, key)
    return (*prefix, bool(row['niche_id']), adjusted+priority_bonus(key, role, row), row['calibrated'], key)


def qualified_refresh_candidate(row, *, allow_retained=False):
    """Use documented binary prices and existing conservative value requirements."""
    odd, p, ev, low = (row.get(k) for k in ('odd', 'calibrated', 'ev', 'ev_low'))
    quote = row.get('quote') or {}
    return (row.get('spec_kind') in ('result', 'total', 'btts', *JOINT_KINDS)
            and row.get('tier') in BADGES and row.get('supported') is True
            and finite(row.get('fair')) and 0 < row['fair'] < 1
            and quote.get('quote_status') in (('recent','cached_stable') if allow_retained else ('recent',))
            and quote.get('bookmaker_id') is not None
            and all(finite(v) for v in (odd, p, ev, low)) and odd > 1 and 0 < p <= 1
            and ev > 0 and 0 <= low <= ev + 5e-7 + 1e-12
            and isclose(ev, p*odd-1, rel_tol=0, abs_tol=odd*5e-9+1e-12))


def coherent_slot_prices(records, slots):
    prices = {role: records.get(key, {}).get('odd') for role, key in slots.items()}
    primary, recommended, shot = (prices.get(role) for role in TRIAD_MARKETS)
    return (not (finite(primary) and finite(recommended) and recommended <= primary)
            and not (finite(recommended) and finite(shot) and shot < recommended))


def fill_qualified_alternatives(triad, records, observed, locked, limits, ev_recoveries, roles,
                                role_markets=TRIAD_MARKETS, ranker=None, candidate_filter=None,
                                away_symmetric_shadow=False):
    """Fill an empty Consigliata with positive value before considering recovery."""
    role = 'recommended_alternative'
    if role not in roles or triad[role]:
        return
    candidates = {key for key, row in records.items() if qualified_refresh_candidate(row)}
    if not candidates:
        return
    held = {**locked, **{slot: pick['market_id'] for slot, pick in triad.items() if pick}}
    proposed, _ = route(records, observed, locked=held, limits=limits,
                        role_markets={**role_markets, role: candidates}, ev_recoveries=ev_recoveries,
                        ranker=ranker,candidate_filter=candidate_filter,
                        away_symmetric_shadow=away_symmetric_shadow)
    pick = proposed[role]
    if (not pick or not coherent_slot_prices(records, {**held, role: pick['market_id']})
            or any(triad[other] and (not proposed[other]
                   or proposed[other]['market_id'] != triad[other]['market_id'])
                   for other in triad if other != role)):
        return
    triad[role] = signal(pick['market_id'], records[pick['market_id']], 'alternativa_qualificata')
    triad[role]['selection_policy'] = {'id': POSITIVE_ALTERNATIVES_POLICY, 'action': 'qualified_alternative'}


def ev_recovery_candidates(records, sources, as_of, kickoff, statistics_at, commitments=None, *, policy=None):
    """Compare independent statistics and a prudent scenario with same-book fair.

    This is statistical qualification, never positive value at the offered price.
    Missing evidence fails closed. Old commitments cannot be promoted or replaced.
    """
    policy = EV_RECOVERY_AGGIO_V1 if policy is None else policy
    minimum = policy.get('min_ev')
    at, stats_at = stamp(as_of), stamp(statistics_at)
    if (policy.get('enabled') is not True or not finite(minimum) or not -.10 <= minimum < 0
            or not at or not stats_at or stats_at > at):
        return {}
    candidates = {}
    for role in policy.get('roles', ()):
        if role not in TRIAD_MARKETS:
            continue
        prior = (commitments or {}).get(role)
        if prior and (prior.get('ev_recovery') or {}).get('policy_id') != 'EV_RECOVERY_AGGIO_V1':
            continue
        for key in TRIAD_MARKETS[role] & records.keys():
            if prior and prior['market_id'] != key:
                continue
            row = records[key]
            source = sources.get(row['source_market_id']) or {}
            odd, ev, low = (row.get(k) for k in ('odd', 'ev', 'ev_low'))
            if (row.get('supported') is not True or source.get('v7_supported') is not True
                    or source.get('quality') != 'supported' or source.get('prematch_stable')
                    or source.get('probability_model') != VERSION or source.get('quote_source') == 'synthetic_combo'
                    or not all(finite(v) for v in (odd, ev, low)) or not minimum <= ev < 0
                    or odd != source.get('odd') or not price_usable(source, as_of, kickoff)):
                continue
            fair_p, margin = outcome_fair(source), source.get('selected_margin_pct')
            statistical, calibrated = row.get('statistics'), row.get('calibrated')
            prudent = (1 + low) / odd
            if (fair_p is None or fair_p != row.get('fair')
                    or not all(finite(p) and 0 < p <= 1 for p in (statistical, calibrated, prudent))
                    or min(statistical, calibrated, prudent) < fair_p
                    # Probability is stored to 8 decimals; prudent EV to 4 percent decimals.
                    or not isclose(ev, calibrated*odd-1, rel_tol=0, abs_tol=odd*5e-9+1e-12)
                    or low > ev + 5e-7 + 1e-12
                    or not isclose(fair_p, 1 / odd / (1 + margin / 100), rel_tol=1e-9, abs_tol=1e-12)):
                continue
            # The margin only identifies the fair benchmark. No price-derived bonus.
            price_support = {}
            if role in policy.get('price_support_roles', ()):
                poisson, break_even = row.get('raw'), 1 / odd
                # These estimates share goal history. Require agreement, never
                # count them as two independent votes or add margin to EV.
                # Stored probabilities have eight decimals: half a final digit.
                if (not finite(poisson) or not 0 < poisson <= 1
                        or min(poisson, statistical) + 5e-9 < break_even):
                    continue
                price_support = dict(poisson_probability=poisson,
                                     break_even_probability=break_even)
            candidates.setdefault(role, {})[key] = dict(
                policy_id='EV_RECOVERY_AGGIO_V1', role=role, qualification='statistical_recovery',
                original_ev=ev, original_ev_low=low, probability=calibrated,
                statistical_probability=statistical, prudent_probability=prudent,
                fair_probability=fair_p, margin_pct=margin,
                bookmaker_id=source['bookmaker_id'], statistics_at=utc(stats_at), **price_support)
    return candidates


def away_shot_admitted(row, *, symmetric_shadow=False):
    """Keep live admission; the private trial removes direction only at 4.50-7.50."""
    odd = row.get('odd')
    if not finite(odd) or odd < 4.50:
        return False
    if symmetric_shadow and odd <= 7.50:
        return True
    delta = (row.get('features') or {}).get('net_delta_pct')
    return finite(delta) and delta > 0


def route(records, observed, *, study=False, allow_model_estimates=False, allow_unpriced=False,
          locked=None, role_markets=TRIAD_MARKETS, limits=TRIAD_LIMITS, ev_recoveries=None,
          qualified_alternatives=(), ranker=None, candidate_filter=None, away_symmetric_shadow=False):
    role_markets = routing_markets(role_markets, records)
    custom_filter = candidate_filter
    def candidate_filter(role,key,row,held):
        return (operational_role_allowed(role,json.loads(key),row.get('odd'),row.get('ev'),
                    (row.get('features') or {}).get('margin_pct'))
                and (not custom_filter or custom_filter(role,key,row,held)))
    locked = locked or {}
    reserved = set(locked.values())
    triad = dict.fromkeys(TRIAD_MARKETS)
    chosen = []
    for role, markets in role_markets.items():
        floor, minimum, maximum = limits[role]
        candidates = []
        available = {locked[role]} if role in locked else markets - reserved
        for key in available & markets & records.keys():
            row = records[key]
            if candidate_filter and not candidate_filter(role,key,row,reserved|set(chosen)):
                continue
            odd, ev, low = row['odd'], row['ev'], row['ev_low']
            if not (row['tier'] and finite(odd) and minimum <= odd <= maximum
                    and row['calibrated'] >= floor and finite(ev) and ev > 0):
                continue
            if (role != 'high_odds_shot' or row['tier'] == 'BLU') and (not finite(low) or low < 0):
                continue
            if role == 'recommended_alternative' and chosen and odd <= records[chosen[0]]['odd']:
                continue
            if role == 'high_odds_shot' and row.get('price_upgrade_control_market',key) == AWAY and not away_shot_admitted(
                    row, symmetric_shadow=away_symmetric_shadow):
                continue
            if key not in chosen and compatible(key, *reserved, *chosen):
                candidates.append(key)
        if not candidates:
            continue
        key = max(candidates, key=lambda key: (ranker or role_rank)(role,key,records[key]))
        triad[role] = signal(key, records[key], role)
        chosen.append(key)

    # Also consider already-qualified positive alternatives before negative EV
    # recovery can occupy the empty slot. Existing positive native picks stay.
    if qualified_alternatives:
        fill_qualified_alternatives(triad, records, observed, locked, limits,
                                    ev_recoveries, qualified_alternatives, role_markets, ranker, candidate_filter,
                                    away_symmetric_shadow=away_symmetric_shadow)
        chosen = [pick['market_id'] for pick in triad.values() if pick]

    # Finish every positive-EV choice first. Recovery cannot displace it.
    for role, proofs in (ev_recoveries or {}).items():
        if role not in role_markets or triad[role]:
            continue
        floor, minimum, maximum = limits[role]
        available = {locked[role]} if role in locked else role_markets[role] - reserved
        candidates = []
        for key in available & proofs.keys() & records.keys():
            row, proof = records[key], proofs[key]
            if candidate_filter and not candidate_filter(role,key,row,reserved|set(chosen)):
                continue
            odd = row['odd']
            if (not finite(odd) or not minimum <= odd <= maximum or row['calibrated'] < floor
                    or proof['original_ev'] != row['ev'] or proof['probability'] != row['calibrated']
                    or key in chosen or not compatible(key, *reserved, *chosen)):
                continue
            primary, alternative = triad['most_probable'], triad['recommended_alternative']
            if (role == 'most_probable' and alternative and odd >= alternative['odd']
                    or role == 'recommended_alternative' and primary and odd <= primary['odd']):
                continue
            if role == 'high_odds_shot' and row.get('price_upgrade_control_market',key) == AWAY and not away_shot_admitted(
                    row, symmetric_shadow=away_symmetric_shadow):
                continue
            candidates.append(key)
        if candidates:
            key = max(candidates, key=lambda k: (ranker or role_rank)(role,k,records[k]))
            triad[role] = {**signal(key, {**records[key], 'tier': 'BLU', 'ev_recovery': proofs[key]},
                                   'ev_recovery_aggio_v1'),
                           'ev_recovery': dict(proofs[key])}
            chosen.append(key)

    signals = {name: triad[role] for role, name in SIGNAL_ROLES.items()}
    for tier in ('GOLD', 'PLATINUM'):
        signals[tier.lower()] = next((pick for pick in triad.values() if pick and pick['tier'] == tier), None)
    over = GOAL['over25_ft']
    signals['radar_conversione'] = signal(over, records[over], 'gg_pt_sale_over25_ft_scende') if observed['conversion'] else None
    surprises = [key for key in (GG, AWAY) if key in records and finite(records[key]['odd'])
                 and (observed['rebound_gg'] if key == GG else records[key]['odd'] >= 4.5
                      and (records[key]['features'].get('net_delta_pct') or 0) > 0)]
    best = max(surprises, key=lambda k: (records[k]['calibrated'], k), default=None)
    signals['radar_sorprese'] = signal(best, records[best], 'quota_alta_in_salita') if best else None
    signals['observations'] = observed
    if study:
        fill_study_slots(triad, records, allow_model_estimates, allow_unpriced, locked, role_markets,
                         ranker,candidate_filter)
    return triad, signals


def replace_recommended_over_combo(triad, signals, records):
    """Resolve only the combined Over recommendation after the other roles are assigned."""
    role = 'recommended_alternative'
    previous = triad.get(role)
    if not previous or previous['market_id'] != OVER_CARRY:
        return False
    held = {slot: pick['market_id'] for slot, pick in triad.items() if slot != role and pick}
    floor, minimum, maximum = TRIAD_LIMITS[role]
    choices = []
    for name in ('over15_ht', 'over25_ht', 'over15_sh', 'over25_sh'):
        key = GOAL[name]
        row = records.get(key)
        if not row or key in held.values() or not compatible(key, *held.values()):
            continue
        odd, probability = row.get('odd'), row.get('calibrated')
        if (not finite(odd) or odd <= 1 or not finite(probability) or not 0 < probability <= 1
                or not row.get('study_supported') or row.get('opposite_conflict_flag')
                or not coherent_slot_prices(records, {**held, role: key})):
            continue
        qualified = (minimum <= odd <= maximum and probability >= floor
                     and row.get('supported') and row.get('tier') in BADGES
                     and finite(row.get('ev')) and row['ev'] > 0
                     and finite(row.get('ev_low')) and row['ev_low'] >= 0)
        choices.append((bool(qualified), probability, row['ev'] if finite(row.get('ev')) else -float('inf'), key))
    pick = None
    if choices:
        qualified, _, _, key = max(choices)
        row = records[key]
        if qualified:
            pick = signal(key, row, role)
        else:
            pick = {**signal(key, {**row, 'tier': 'BLU'}, 'solo_studio', relaxed=True), 'study_only': True}
        pick['selection_policy'] = {'id': 'RECOMMENDED_SINGLE_OVER_V1', 'replaces_market': OVER_CARRY}
    triad[role] = pick
    signals[SIGNAL_ROLES[role]] = pick if pick and not pick.get('study_only') else None
    return True


def complete_prematch_slots(triad, records, *, replacing_combo=False):
    """Fill gaps with distinct compatible observations from the same frozen model."""
    missing = [role for role in TRIAD_MARKETS if not triad.get(role)]
    if not missing:
        return
    if replacing_combo and 'recommended_alternative' in missing:
        missing.remove('recommended_alternative')
        missing.insert(0, 'recommended_alternative')
    half_overs = {GOAL[name] for name in ('over15_ht', 'over25_ht', 'over15_sh', 'over25_sh')}
    held = {p['market_id'] for p in triad.values() if p}
    options = {}
    for role in missing:
        native = TRIAD_MARKETS[role]
        candidates = []
        for key, row in records.items():
            if key in held or row.get('price_replaced_by') or not compatible(key, *held):
                continue
            if role == 'recommended_alternative' and (key == OVER_CARRY or replacing_combo and key not in half_overs):
                continue
            if key not in native and key not in half_overs and row.get('spec_kind') not in ('result','total','btts'):
                continue
            p, odd = row['calibrated'], row['odd']
            quoted = finite(odd) and odd > 1
            price = odd if quoted else row.get('model_fair_odd')
            if not finite(p) or not 0 < p <= 1 or not finite(price) or price <= 1:
                continue
            if not operational_role_allowed(role, json.loads(key), price, row.get('ev'),
                                            (row.get('features') or {}).get('margin_pct')):
                continue
            minimum_p, low, high = STUDY_LIMITS[role]
            rank = (not row.get('opposite_conflict_flag'), bool(row.get('supported')), key in native or
                    role == 'recommended_alternative' and key in half_overs,
                    low <= price <= high and p >= minimum_p, quoted, p, key)
            candidates.append((rank, key))
        options[role] = [key for _, key in sorted(candidates, reverse=True)]

    # Prefer a complete combination, then the highest-ranked choices in role order.
    # Only the empty roles are searched (at most three). Existing picks stay fixed.
    best = {}
    def search(index, selected):
        nonlocal best
        if len(selected) + len(missing) - index <= len(best):
            return False
        if index == len(missing):
            best = dict(selected)
            return len(best) == len(missing)
        role = missing[index]
        for key in options[role]:
            if key in selected.values() or not compatible(key, *held, *selected.values()):
                continue
            selected[role] = key
            if search(index + 1, selected):
                return True
            del selected[role]
        return search(index + 1, selected)
    search(0, {})
    for role, key in best.items():
        row = records[key]
        estimate = not finite(row['odd'])
        observed = {**row, 'tier': 'BLU'}
        if estimate:
            observed.update(odd=None, quote_state='model_estimate', ev=None, ev_low=None)
        pick = signal(key, observed, 'stima_modello' if estimate else 'solo_studio', relaxed=True)
        triad[role] = {**pick, 'study_only': True, 'selection_policy': {'id': 'TRIAD_COMPLETION_V1'}}



def prefer_reliable_half_over(triad, signals, records):
    """Recheck a three-goal half after routing and completion have both run."""
    role = 'recommended_alternative'
    current = triad.get(role)
    if not current or current['market_id'] not in (GOAL['over25_ht'], GOAL['over25_sh']):
        return
    held = {pick['market_id'] for name, pick in triad.items() if name != role and pick}
    lower = GOAL['over15_ht' if current['market_id'] == GOAL['over25_ht'] else 'over15_sh']
    incumbent_ev = records.get(current['market_id'], {}).get('ev')
    incumbent_qualified = (not current.get('study_only') and not current.get('observation_only')
                          and qualified_refresh_candidate(records.get(current['market_id'], {}),allow_retained=True))
    best = None
    for name in ('over15_ht', 'over15_sh', 'over25_ht', 'over25_sh'):
        key = GOAL[name]
        row = records.get(key)
        if not row or key in held or not compatible(key, *held):
            continue
        p, odd = row.get('calibrated'), row.get('odd')
        if (not finite(p) or not current['probability'] < p <= 1 or not finite(odd) or odd <= 1
                or row.get('price_replaced_by')
                or not operational_role_allowed(role, json.loads(key), odd, row.get('ev'),
                                                (row.get('features') or {}).get('margin_pct'))):
            continue
        conflict = bool(row.get('opposite_conflict_flag'))
        if conflict and not (key == lower and row.get('supported') and finite(incumbent_ev)
                             and finite(row.get('ev')) and incumbent_ev < row['ev'] < 0):
            continue
        # Greater hit probability alone cannot demote a documented-value pick
        # into a negative/prudentially unsupported observation.
        if incumbent_qualified and not qualified_refresh_candidate(row):
            continue
        # A dominated same-half line can yield to a better priced observation.
        # Keep a conflict-free, more probable alternative first when available.
        rank = (not conflict, p, bool(row.get('supported')), key)
        if best is None or rank > best:
            best = rank
    if best:
        key = best[-1]
        row = records[key]
        minimum_p, low, high = TRIAD_LIMITS[role]
        qualified = (low <= row['odd'] <= high and row['calibrated'] >= minimum_p
                     and not row.get('opposite_conflict_flag') and row.get('supported') and row.get('tier') in BADGES
                     and finite(row.get('ev')) and row['ev'] > 0
                     and finite(row.get('ev_low')) and row['ev_low'] >= 0
                     and coherent_slot_prices(records, {name: key if name == role else pick['market_id']
                                                        for name, pick in triad.items() if pick}))
        if qualified:
            pick = signal(key, row, role)
        else:
            pick = {**signal(key, {**row, 'tier': 'BLU'}, 'solo_studio', relaxed=True), 'study_only': True}
        pick['selection_policy'] = {'id': 'RECOMMENDED_HALF_RELIABILITY_V1', 'replaces_market': current['market_id']}
        triad[role] = pick
        signals[SIGNAL_ROLES[role]] = pick if qualified else None


def select_priced_shot(triad, signals, records):
    role = 'high_odds_shot'
    incumbent = triad.get(role)
    held = {pick['market_id'] for slot, pick in triad.items() if slot != role and pick}
    floor, minimum, _ = TRIAD_LIMITS[role]
    options = []
    for key, row in records.items():
        odd, p = row['odd'], row['calibrated']
        if (row['spec_kind'] not in ('result', 'total', 'btts') and not row.get('price_upgrade_source')
                or row.get('price_replaced_by') or key in held
                or not finite(odd) or odd <= 1 or (row.get('quote') or {}).get('bookmaker_id') is None
                or not finite(p) or not 0 < p <= 1
                or not operational_role_allowed(role, json.loads(key), odd, row['ev'],
                                                row['features'].get('margin_pct'))
                or not compatible(key, *held)):
            continue
        ev, low = row['ev'], row['ev_low']
        rank = (not row.get('opposite_conflict_flag'), bool(row.get('supported')),
                odd >= minimum, p >= floor, not (row.get('lambda_profile') or {}).get('weak_side'),
                low if finite(low) else -float('inf'), ev if finite(ev) else -float('inf'), p, key)
        options.append(rank)
    key = max(options)[-1] if options else None
    if incumbent and incumbent['market_id'] == key:
        return
    pick = None
    if key:
        row = records[key]
        qualified = (qualified_refresh_candidate(row) and row['calibrated'] >= floor
                     and row['odd'] >= minimum and not row.get('opposite_conflict_flag')
                     and (row.get('price_upgrade_control_market', key) != AWAY or away_shot_admitted(row)))
        if qualified:
            pick = signal(key, row, role)
        else:
            pick = {**signal(key, {**row, 'tier': 'BLU'}, 'solo_studio', relaxed=True), 'study_only': True}
        pick['selection_policy'] = {'id': 'PRICED_SINGLE_SHOT_V1'}
    triad[role] = pick
    signals[SIGNAL_ROLES[role]] = pick if pick and not pick.get('study_only') else None


def commit_priced_slots(triad, captured_at, previous):
    commitments = dict(previous)
    for role, pick in triad.items():
        if not pick or not finite(pick.get('odd')) or pick['odd'] <= 1 or role in commitments:
            continue
        commitments[role] = {field: pick[field] for field in ('market_id', 'label', 'odd', 'horizon')}
        commitments[role].update(captured_at=captured_at, study_only=pick.get('study_only') is True)
        if pick.get('ev_recovery'):
            commitments[role]['ev_recovery'] = dict(pick['ev_recovery'])
        if pick.get('selection_policy'):
            commitments[role]['selection_policy'] = dict(pick['selection_policy'])
    return commitments


def improves_slot(role, candidate, incumbent, gain):
    low, ev = candidate.get('ev_low'), candidate.get('ev')
    return (candidate.get('supported') is True and finite(candidate.get('fair'))
            and (candidate.get('quote') or {}).get('quote_status') == 'recent'
            and finite(low) and low >= 0 and low + 1e-9 >= incumbent['ev_low'] + gain
            and finite(ev) and ev >= incumbent['ev']
            and (role != 'most_probable' or candidate['calibrated'] >= incumbent['calibrated']))


def revise_priced_slots(records, observed, previous, at, kickoff, *, national):
    """Allow one supported upgrade until one hour before kickoff."""
    if (not previous or kickoff - at < timedelta(hours=1)
            or any(pick.get('replaces') for pick in previous.values())):
        return previous

    gain = .04 if national else .02
    locked = {role: pick['market_id'] for role, pick in previous.items()}
    reserved = set(locked.values())
    current, _ = route(records, observed, locked=locked)

    for role, market_set in TRIAD_MARKETS.items():
        original = previous.get(role)
        if not original:
            continue
        incumbent = records.get(original['market_id']) or {}
        if not (finite(incumbent.get('ev_low')) and finite(incumbent.get('ev'))):
            continue
        candidates = [key for key in (market_set & records.keys()) - reserved
                      if improves_slot(role, records[key], incumbent, gain)]
        for key in sorted(candidates, key=lambda key: role_rank(role, key, records[key]), reverse=True):
            proposed, _ = route(records, observed, locked={**locked, role: key})
            if not proposed[role] or any(current[other] and not proposed[other]
                                         for other in locked if other != role):
                continue
            replacement = commit_priced_slots({role: proposed[role]}, utc(at), {})[role]
            replacement['replaces'] = original
            return {**previous, role: replacement}
    return previous


def refresh_unqualified_slots(records, observed, previous, at, kickoff, *, national,
                              ev_recoveries, alternative_roles):
    """Repair one currently unqualified slot; retain its complete original record."""
    if not previous or kickoff-at < timedelta(hours=1):
        return previous
    locked = {role: pick['market_id'] for role, pick in previous.items()}
    current, _ = route(records, observed, locked=locked, ev_recoveries=ev_recoveries,
                       qualified_alternatives=alternative_roles)
    reserved = set(locked.values())
    gain = .04 if national else .02  # Existing revision hysteresis, not a learned threshold.
    for role, market_set in TRIAD_MARKETS.items():
        if role not in previous or current[role]:
            continue
        incumbent = records.get(previous[role]['market_id']) or {}
        # Missing prices/evidence are not proof that a frozen choice deteriorated.
        if not all(finite(incumbent.get(k)) for k in ('odd', 'calibrated', 'ev', 'ev_low')):
            continue
        pool = records.keys() if role in alternative_roles else market_set
        candidates = [key for key in pool if key in records and key not in reserved
                      and qualified_refresh_candidate(records[key])
                      and records[key]['ev_low']+1e-9 >= incumbent['ev_low']+gain]
        for key in sorted(candidates, key=lambda k: role_rank(role, k, records[k]), reverse=True):
            proposed, _ = route(records, observed, locked={**locked, role: key},
                                 ev_recoveries=ev_recoveries, qualified_alternatives=alternative_roles)
            pick = proposed[role]
            if (not pick or pick.get('ev_recovery')
                    or not coherent_slot_prices(records, {**locked, role: key})
                    or any(current[other] and (not proposed[other]
                           or proposed[other]['market_id'] != current[other]['market_id'])
                           for other in locked if other != role)):
                continue
            replacement = commit_priced_slots({role: pick}, utc(at), {})[role]
            replacement['replaces'] = previous[role]
            replacement['selection_policy'] = {'id': 'TRIAD_QUALIFIED_REFRESH_V1',
                                               'action': 'replace_unqualified'}
            return {**previous, role: replacement}
    return previous


def prior_triad_commitments(assessment, meta, as_of):
    """Use the last verified publication when upgrading an already visible fixture."""
    from v7_archive import valid_snapshot

    matrix = assessment.get('matrix') or {}
    saved = matrix.get('v7') or {}
    if saved.get('status') == 'published' and valid_snapshot(saved, meta, as_of):
        if 'triad_commitments' in saved:
            if saved.get('measurement'):
                from official_selections import archived_choice
                return {role: archived_choice(slot, saved) for role, slot in saved['triad_commitments'].items()}
            return saved['triad_commitments']
        return commit_priced_slots(saved.get('triad') or {}, saved['captured_at'], {})
    waiting = matrix.get('v7_waiting_commitments') or {}
    if (waiting.get('fixture_id') == str(meta.get('fixture_id')) and stamp(meta.get('kickoff'))
            and stamp(waiting.get('kickoff')) == stamp(meta['kickoff'])):
        return waiting.get('slots') or {}
    return {}


def promote_selected_contract(pick, record, source, as_of):
    """Extend badges after routing using the stored decision for this exact price."""
    gold = source.get('opportunity') or {}
    if (pick.get('tier') != 'BLU' or gold.get('rules_revision') != RULES_REVISION
            or gold.get('goal_market') is not None or 'market' not in (gold.get('reasons') or ())):
        return
    reasons = [reason for reason in gold['reasons'] if reason != 'market']
    confirmation_data = record.get('confirmation') or {}
    if (pick.get('study_only') or confirmation_data.get('qualification_type') != 'documented_value'
            or confirmation_data.get('value_qualified') is not True):
        reasons.append('confirmation')
    if (not price_identity(source) or pick.get('source_market_id') != source.get('id')
            or pick.get('odd') != source.get('odd') or record.get('opposite_conflict_flag')):
        reasons.append('execution')
    # The common prudent Gold floor also applies outside the original goal list.
    minimum_low = gold.get('entry_min_ev_low_pct')
    if not finite(minimum_low) or not finite(record.get('ev_low')) or 100 * record['ev_low'] + 1e-9 < minimum_low + GOLD_EV_LOW_FLOOR_PCT:
        reasons.append('sensitivity')
    if not finite(record.get('ev')) or record['ev'] <= 0:
        reasons.append('edge')
    audit = dict(policy='selected_contract_v1', gold_reasons=list(dict.fromkeys(reasons)))
    pick['selected_contract_badge'] = audit
    if reasons:
        return
    platinum = evaluate_platinum(source, as_of, {**gold, 'eligible': True, 'reasons': []},
                                 selected_contract=True)
    audit['platinum_reasons'] = platinum['reasons']
    level = 'PLATINUM' if platinum['eligible'] else 'GOLD'
    record['tier'] = level
    pick.update(tier=level, badge=BADGES[level])


def _legacy_election(records, sources, pricing_context, observed_patterns, matrix, meta, as_of, at,
                     kickoff, calibrated, statistics_at, commitments, triad_refresh, recent_selection,
                     days_ahead, latest_selection):
    policy = TRIAD_QUALIFIED_REFRESH_V1 if triad_refresh is None else triad_refresh
    alternative_roles = policy.get('alternative_roles', ()) if policy.get('enabled') is True else ()
    national = bool(national_competition(meta.get('league')))
    if latest_selection:
        commitments = {}
    recoveries = ev_recovery_candidates(records, sources, as_of, meta['kickoff'], statistics_at, commitments)
    revised = (refresh_unqualified_slots(records, observed_patterns, commitments, at, kickoff,
                national=national, ev_recoveries=recoveries, alternative_roles=alternative_roles)
               if not latest_selection and policy.get('enabled') is True and policy.get('repair_commitments') is True else commitments)
    if not latest_selection and revised is commitments:
        revised = revise_priced_slots(records, observed_patterns, commitments, at, kickoff, national=national)
    if revised is not commitments:
        commitments = revised
        recoveries = ev_recovery_candidates(records, sources, as_of, meta['kickoff'], statistics_at, commitments)
    locked = {role: slot['market_id'] for role, slot in (commitments or {}).items()}
    triad, signals = route(records, observed_patterns, study=True,
                           allow_model_estimates=0 <= days_ahead <= 5, allow_unpriced=True, locked=locked,
                           ev_recoveries=recoveries, qualified_alternatives=alternative_roles)
    replaced_combo = replace_recommended_over_combo(triad, signals, records)
    # A replay with frozen legacy commitments must settle its original contracts.
    if (recent_selection or {}).get('enabled') is not False:
        complete_prematch_slots(triad, records, replacing_combo=replaced_combo)
        if not locked.get('recommended_alternative'):
            prefer_reliable_half_over(triad, signals, records)
        if not locked.get('high_odds_shot'):
            select_priced_shot(triad, signals, records)
    if replaced_combo and commitments:
        commitments = {role: slot for role, slot in commitments.items() if role != 'recommended_alternative'}
    for pick in triad.values():
        if pick and pick.get('ev_recovery'):
            records[pick['market_id']].update(tier='BLU', ev_recovery=dict(pick['ev_recovery']))
    # Describe current qualification separately from the role. The observations
    # remain inspectable; no movement alone can publish a confirmed signal.
    selected = {pick['market_id']:pick for pick in triad.values() if pick}
    for key, record in records.items():
        pick = selected.get(key)
        source = sources[record['source_market_id']]
        if pick:
            record['pricing_evidence'] = pricing_evidence(*pricing_context[key], as_of=as_of)
        record['confirmation'] = confirmation(json.loads(key),record,source,as_of,meta['kickoff'],
                                               pick=pick,patterns=observed_patterns)
        record.update(market_origin(source['spec'],calibrated,record,conversion=observed_patterns['conversion']))
        if pick:
            pick.update({field:record[field] for field in ('origin_badge','origin_tooltip','confirmation')})
            pick['observation_only'] = record['confirmation']['observation_only']
    for role,pick in triad.items():
        if pick and pick['observation_only']:
            pick.update(study_only=True,tier='BLU',badge=BADGES['BLU'])
            pick['motivation'] = selection_motivation(records[pick['market_id']],'solo_osservazione',True)
            signals[SIGNAL_ROLES[role]] = None
    for name in ('radar_conversione','radar_sorprese'):
        pick = signals.get(name)
        if not pick:
            continue
        record = records[pick['market_id']]
        pick.update({field:record[field] for field in ('origin_badge','origin_tooltip','confirmation')})
        pick['observation_only'] = record['confirmation']['observation_only']
        if pick['observation_only']:
            pick.update(study_only=True,tier='BLU',badge=BADGES['BLU'])
            pick['motivation'] = selection_motivation(record,'solo_osservazione',True)
    for pick in triad.values():
        if pick:
            record = records[pick['market_id']]
            promote_selected_contract(pick, record, sources[record['source_market_id']], as_of)
    if (recent_selection or {}).get('enabled') is not False:
        for role,pick in triad.items():
            if not pick:
                continue
            key = pick['market_id']; record = records[key]; source = sources[record['source_market_id']]
            held = [other['market_id'] for name,other in triad.items() if name != role and other
                    and not other.get('study_only') and not other.get('observation_only')]
            proof = evaluate_selected(role,pick,record,source,as_of,meta['kickoff'],
                                      matrix['v7_sensitivity'],TRIAD_LIMITS,compatible(key,*held))
            pick['selected_qualification'] = record['selected_qualification'] = proof
            pick['selected_contract_badge'] = dict(policy=SELECTED_BADGE_POLICY,
                gold_reasons=proof['gold_reasons'],platinum_reasons=proof['platinum_reasons'])
            if proof['tier'] in ('GOLD','PLATINUM'):
                record['tier'] = proof['tier']
                pick.update(tier=proof['tier'],badge=BADGES[proof['tier']],study_only=False,observation_only=False)
                record['confirmation'] = confirmation(json.loads(key),record,source,as_of,meta['kickoff'],
                                                       pick=pick,patterns=observed_patterns)
                pick['confirmation'] = record['confirmation']
                pick['motivation'] = selection_motivation(record,role,False)
                signals[SIGNAL_ROLES[role]] = pick
            elif pick.get('tier') in ('GOLD','PLATINUM'):
                pick.update(tier='BLU',badge=BADGES['BLU'])
                record['tier'] = 'BLU'
    return triad, signals, commitments, recoveries, alternative_roles, locked


# The active empirical election uses closed, role-specific market lists.
STRICT_FIRST = {
    'most_probable': (GOAL['over25_ft'], GOAL['over15_sh'], GG_FT, BOTH_GOALS, RESULTS['1'], RESULTS['2']),
    'recommended_alternative': (GOAL['over15_ht'], GOAL['over35_ft'], GOAL['over25_ft'], GOAL['over15_sh']),
    'high_odds_shot': (GG, RESULTS['2'], RESULTS['1']),
}
UNDER25_FT = market_id(specification('total','ft','under',2.5))
UNDER35_FT = market_id(specification('total','ft','under',3.5))
UNDER15_PT = market_id(specification('total','ht','under',1.5))
UNDER15_FT = market_id(specification('total','ft','under',1.5))
UNDER05_PT = market_id(specification('total','ht','under',.5))
UNDER05_ST = market_id(specification('total','sh','under',.5))
NO_GOAL_FT = market_id(specification('btts','ft','no'))
NO_GOAL_PT = market_id(specification('btts','ht','no'))
HIGH_GOAL_SCENARIOS = frozenset((GOAL['over25_ft'], GOAL['over35_ft'], BOTH_GOALS,
                                 OVER_CARRY, GG_CARRY, GG_BOTH))
HIGH_GOAL_CONFLICTS = frozenset((UNDER25_FT, UNDER15_FT, UNDER05_PT, UNDER05_ST, NO_GOAL_FT))
UNDER25_CONFLICTS = frozenset((GOAL['over25_ft'], GOAL['over35_ft'], GOAL['over25_ht'],
                               GOAL['over25_sh'], OVER_CARRY, GG_CARRY, GG_BOTH))
UNDER35_CONFLICTS = frozenset((GOAL['over35_ft'], GOAL['over25_ht'], GOAL['over25_sh'], GG_BOTH))
OVER35_OR_GG_BOTH = frozenset((GOAL['over35_ft'], GG_BOTH))
UNDER35_HIGH_GOAL_CONFLICTS = frozenset((UNDER35_FT, UNDER25_FT, UNDER15_FT, NO_GOAL_FT))
STRICT_RESERVE = {
    'most_probable': (market_id(specification('total','ft','over',1.5)), UNDER25_FT, UNDER35_FT, UNDER15_PT),
    'recommended_alternative': (GG_SH, GG_FT, RESULTS['1'], RESULTS['2']),
    'high_odds_shot': (GOAL['over25_ht'], GOAL['over25_sh'], GG_BOTH, GOAL['over35_ft']),
}


def strict_slot_choices(role, records, rates, favorite, decision_paths=None):
    from v7_triad import in_band
    first, reserve = STRICT_FIRST[role], STRICT_RESERVE[role]
    order = first + reserve
    ht = rates['home_ht'] + rates['away_ht']
    ft = rates['home_ft'] + rates['away_ft']
    choices = []
    for key, row in records.items():
        event = row.get('price_upgrade_control_market') or key
        probability = row['calibrated']
        if event not in order or row.get('price_replaced_by') or not finite(probability) or not 0 < probability <= 1:
            continue
        if decision_paths and not candidate_allowed(role, event, row, decision_paths['field'], decision_paths['market']):
            continue
        if event == UNDER35_FT and ft >= 2.60-1e-12 or event == UNDER15_PT and ht >= 1.15-1e-12:
            continue
        if event == GG and probability < .20:
            continue
        odd = row.get('odd')
        priced = finite(odd) and in_band(role,odd)
        price = odd if priced else row.get('model_fair_odd')
        if not finite(price) or price <= 1:
            continue
        f = row['features']
        peak = f.get('without_peak_pct')
        retention = min(100.,peak)/100 if finite(peak) else 0.
        conflict = bool(row.get('opposite_conflict_flag'))
        # All admitted contracts have binary settlement, including equivalent AH -0.5.
        # p * odd is the ratio of model probability to the price's break-even.
        value = probability * price if priced else 1.
        preferred = False
        if role == 'most_probable':
            margin = f.get('margin_pct')
            score = probability + .10*retention + .04*(finite(margin) and 0 <= margin <= 6.5)
        else:
            score = value + .10*retention
            if role == 'recommended_alternative':
                if event == GOAL['over15_ht'] and ht >= 1.25:
                    score += .05
                    preferred = ht >= 1.30 and 2.05 <= price <= 3.20
                    edge = row.get('vs_market_pp')
                    ft = decision_paths['field'].get('lambda_ft') if decision_paths else None
                    if (decision_paths and finite(ft) and 2.65 <= ft <= 3.10 and ht >= 1.35
                            and finite(edge) and edge >= 0 and not row.get('opposite_conflict_flag')
                            and not (finite(row.get('opposite_ev')) and row['opposite_ev'] > 0)):
                        score += .20
                        preferred = True
                if row.get('ft_over') and (row.get('ft_over_drop') or f.get('persistence') == 1
                                          or finite(f.get('oci')) and f['oci'] >= 50):
                    score -= .20
            elif event == GG:
                low, high = sorted((rates['home_ht'],rates['away_ht']))
                score += .10 * (low/high if high else 0.)
                preferred = low >= .45 or finite(favorite) and 1.50 <= favorite <= 1.70
        group = (0 if event in first else 1) if priced else 2
        if role == 'high_odds_shot':
            rank = (0 if priced else 2, conflict, -score, not preferred, order.index(event), key)
            choices.append((rank,key,event))
            continue
        rank = (group, not in_band(role,price), event not in first, conflict, not preferred,
                -score, order.index(event), key)
        choices.append((rank,key,event))
    return sorted(choices)


def strict_triad(records, rates, favorite, decision_paths=None):
    """Search in role order. A lower tier may only resolve an infeasible prefix."""
    primary, recommended, shots = (strict_slot_choices(role,records,rates,favorite,decision_paths) for role in SIGNAL_ROLES)
    for a in primary:
        spec = json.loads(a[2])
        for b in recommended:
            other = json.loads(b[2])
            if a[2] == b[2] or (spec['side']=='under' and other['side']=='over' and spec['period']==other['period']):
                continue
            if not compatible(a[2],b[2]):
                continue
            for c in shots:
                last = json.loads(c[2])
                if spec['side']=='under' and last['side']=='over' and spec['period']==last['period']:
                    continue
                if c[2] not in (a[2],b[2]) and compatible(a[2],b[2],c[2]):
                    return a,b,c
    raise ValueError('No complete coherent V7 triad from the permitted market lists')


def _unfavorable_price(event, row, records):
    opposite = records.get(row.get('opposite_market'),{})
    adverse = (event in (GOAL['over35_ft'],GOAL['over25_ft'],GOAL['over15_ht'],GG)
               and finite(row.get('ev')) and row['ev'] <= -.08
               and (opposite.get('calibrated',0) >= .52 or (row.get('opposite_ev') or 0) > 0))
    return adverse or (finite(row.get('ev')) and row['ev'] <= -.10
                       and (row['features'].get('margin_pct') or 0) > 8)


def _ranked_election(records, rates, favorite, certified, decision_paths=None):
    from v7_patterns import PERIOD
    from v7_triad import in_band
    ft = rates['home_ft'] + rates['away_ft']
    ht = rates['home_ht'] + rates['away_ht']
    over25_odd = records.get(GOAL['over25_ft'], {}).get('odd')
    cheap_over = finite(over25_odd) and over25_odd < 1.50
    used = set()
    active = []
    primary = None
    for role in SIGNAL_ROLES:
        choices = strict_slot_choices(role,records,rates,favorite,decision_paths)
        nested = role == 'recommended_alternative' and primary == GOAL['over25_ft']
        eligible = []
        for rank,key,event in choices:
            row = records[key]
            if ft >= 2.40 and event in (UNDER15_PT,UNDER35_FT) and not (event == UNDER15_PT and ht < 1.05):
                continue
            if event in used or not compatible(event,*active):
                continue
            spec = json.loads(event)
            if primary in (UNDER15_PT,UNDER35_FT) and spec['period']==json.loads(primary)['period'] and spec['side']=='over':
                continue
            if role == 'recommended_alternative':
                if event == GOAL['over15_ht'] and ht < 1.25:
                    continue
                if event == GOAL['over35_ft'] and (ft < PERIOD['ft'][2] or not finite(row.get('fair'))
                                                   or row['calibrated'] < row['fair']):
                    continue
            if nested and event == GOAL['over35_ft']:
                if not (finite(row.get('ev')) and row['ev'] >= 0 or key in certified):
                    continue
            elif nested and event not in (GOAL['over15_ht'],GOAL['over15_sh'],GG_FT):
                continue
            if role == 'high_odds_shot':
                if event == GG and min(rates['home_ht'],rates['away_ht']) < .45:
                    continue
            eligible.append((rank,key,event))
        # Recheck the executable bookmaker quote, including equivalent-price upgrades.
        priced = [choice for choice in eligible if choice[0][0] < 2
                  and finite(records[choice[1]].get('odd')) and in_band(role, records[choice[1]]['odd'])]
        if role in ('most_probable', 'recommended_alternative'):
            def priority(choice):
                _, key, event = choice
                if role == 'most_probable':
                    group = (0 if cheap_over and event == BOTH_GOALS else
                             1 if event in (GOAL['over25_ft'], GG_FT, RESULTS['1'], RESULTS['2']) else
                             3 if event == GOAL['over15_sh'] else 2)
                else:
                    group = (0 if event == GOAL['over15_ht'] else
                             1 if event in (GOAL['over25_ft'], GG_FT, GOAL['over35_ft']) else
                             3 if event == GOAL['over15_sh'] else 2)
                return _unfavorable_price(event, records[key], records), group
            priced.sort(key=priority)
        rank, key, event = (priced or eligible or [((2,), None, None)])[0]
        if key is None and decision_paths:
            yield role,rank,None,None,'Nessuna convergenza',False
            continue
        if (role == 'high_odds_shot' and priced and event in (RESULTS['1'], RESULTS['2'])
                and records[key]['odd'] > 7.50):
            replacements = []
            for choice in priced:
                _, candidate_key, market = choice
                candidate = records[candidate_key]
                if market not in (GG, GOAL['over25_sh'], GOAL['over35_ft']):
                    continue
                if market == GG and (not 3.50 <= candidate['odd'] <= 6.50 or ht < 1.05):
                    continue
                if (candidate.get('supported') and candidate.get('quote') and finite(candidate.get('fair'))
                        and candidate['calibrated'] >= candidate['fair']
                        and not _unfavorable_price(market, candidate, records)):
                    replacements.append(choice)
            if not replacements:
                yield role,rank,None,None,'Quota fuori fascia',False
                continue
            # GG PT has priority. The two Overs retain their existing ranking.
            rank, key, event = min(replacements, key=lambda choice: choice[2] != GG)
        pt = bool(event and json.loads(event)['period'] == 'ht')
        reason = None
        if (ft < 2.40 or pt and ht < 1.05) and event != UNDER25_FT:
            # The legacy low-rhythm replacement is not evidence from either V7 path.
            if decision_paths:
                yield role,rank,None,None,'Nessuna convergenza',False
                continue
            if ft >= 2.40:
                yield role,rank,None,None,'Ritmo PT contenuto',False
                continue
            key = event = UNDER15_PT if pt else UNDER25_FT
            reason = 'Gara chiusa'
        elif not priced:
            yield role,rank,None,None,'Nessuna quota in fascia',False
            continue
        row = records[key]
        if finite(row.get('odd')) and row['odd'] < 1.45:
            reason = 'Quota bassa'
        elif not reason and _unfavorable_price(event, row, records):
            reason = 'Prezzo sfavorevole'
        used.add(event)
        if not reason:
            active.append(event)
            if role=='most_probable':
                primary = event
        yield role,rank,key,event,reason,not finite(row.get('odd'))


def linear_election(records, rates, favorite, certified, decision_paths=None):
    picks = list(_ranked_election(records, rates, favorite, certified, decision_paths))
    goals = any(event and (json.loads(event)['side'] in ('over','yes') or
                           json.loads(event)['kind']=='halves_total')
                for _,_,_,event,_,_ in picks)
    for role, rank, key, event, reason, estimate in picks:
        if reason == 'Ritmo PT contenuto' and not goals and decision_paths is None:
            yield role,rank,UNDER15_PT,UNDER15_PT,'Gara chiusa',not finite(records[UNDER15_PT].get('odd'))
        else:
            yield role,rank,key,event,reason,estimate


def _triad_certification(row, source, history, origin, decision):
    from v7_patterns import certify
    judged = {**row, 'decision_basis': decision['decision_basis'],
              'two_track_convergent': origin == 'CONVERGENZA_AB'}
    proof = certify(judged, source, history)
    arb = decision.get('two_engines') or {}
    if arb.get('policy_id') and decision.get('independent_tracks'):
        # Keep the empirical evidence for audit, without sample-size cliffs.
        features = row.get('features') or {}
        proof['historical_checks'] = list(dict.fromkeys(proof['platinum_reasons']))
        gold = [r for r in proof['gold_reasons'] if r not in (
            'sample_20','margin_4pp','two_track_vs_market_band',
            'two_track_persistence_saturated_or_missing','two_track_oci_saturated_or_missing')]
        edge = row.get('vs_market_pp')
        if not finite(edge) or edge < .5 or edge > 15:
            gold.append('edge_missing_or_anomalous')
        if arb.get('label_id') != 'both':
            gold.append('dual_validation_required')
        oci = features.get('oci')
        if not finite(oci) or not 0 <= oci < 50 or features.get('oci_state') not in ('current','neutral'):
            gold.append('oci_unconfirmed')
        if features.get('reversal') is True:
            gold.append('reversal')
        platinum = gold + [r for r in proof['platinum_reasons'] if r in (
            'aggio_65','ft_over_drop','reversal_unverified')]
        if not finite(row.get('ev')) or row['ev'] <= 0:
            platinum.append('positive_ev_required')
        if not (finite(features.get('persistence')) and features['persistence'] > 0
                and (features.get('paired_books') or 0) >= 2 and finite(oci) and oci > 0):
            platinum.append('persistent_flow_required')
        if 'zona_trappola_campo' in arb.get('penalties', []):
            platinum.append('campo_trap')
        proof.update(gold_reasons=gold, platinum_reasons=platinum,
                     tier='BLU' if gold else 'GOLD' if platinum else 'PLATINUM')
    if not finite(row.get('ev')) or row['ev'] < 0:
        for gate in ('gold_reasons', 'platinum_reasons'):
            proof[gate].append('ev_negativo_o_assente')
        proof['tier'] = 'BLU'
    return proof


def _choice_reason(origin, field, market, decision):
    tracks = decision.get('independent_tracks')
    if tracks:
        flow = tracks['market']['state']
        support = tracks['field']['state']
        quote_note = {'confirmed': 'La probabilità fair aumenta sulla stessa linea e sullo stesso operatore.',
                      'stable': 'Il fair della linea è stabile negli aggiornamenti confrontabili.',
                      'volatile': 'Il movimento della linea ha cambiato direzione.',
                      'reference': 'La quota e il fair appartengono allo stesso operatore.'}
        field_note = {'price': 'Il Campo supera la soglia di pareggio della quota.',
                      'fair': 'Il Campo sostiene il fair. La quota resta sotto la soglia di convenienza del Campo.',
                      'below_fair': 'La stima Campo è sotto il fair.',
                      'unavailable': 'Campo con campione insufficiente.'}
        return f'{quote_note[flow]} {field_note[support]}'

    def title(verdict):
        return verdict.replace('_', ' ').lower()
    a, b = title(field['verdict']), title(market['verdict'])
    evidence = decision.get('under25_evidence')
    if evidence and origin in ('CONVERGENZA_AB', 'PREVALENZA_MERCATO') and not decision.get('track_history'):
        reason = ('La quota dell’Under 2,5 FT è in calo.' if evidence == 'calo_under25_ft'
                  else 'Il rialzo dell’Over 2,5 FT e la quota Under provengono dallo stesso aggiornamento dello stesso operatore.')
        return reason + (' Anche la stima del Campo sostiene la quota Under.' if origin == 'CONVERGENZA_AB' else '')
    if origin == 'CONVERGENZA_AB':
        if decision.get('reason') == 'convergenza_sulla_linea_secondo_tempo':
            return 'La statistica del secondo tempo sostiene la quota. Il mercato conferma i gol e la linea ST è stabile o in calo.'
        return f'Campo: {a}. Mercato: {b}.'
    history = decision.get('track_history')
    if history:
        path = 'Campo' if origin == 'PREVALENZA_CAMPO' else 'Mercato'
        return f'{path} preferito nel confronto storico su {history["validation_n"]} partite di verifica.'
    if origin == 'PREVALENZA_MERCATO':
        return f'Segnale di mercato: {b}.'
    if origin == 'PREVALENZA_CAMPO':
        return f'Scenario statistico: {a}, con mercato stabile.'
    if decision.get('reason') == 'calo_esito_documentato_in_gara_chiusa':
        return 'La quota della sfavorita è in calo e supera la verifica di valore V7. La vittoria è compatibile con pochi gol.'
    if decision.get('reason') == 'calo_primo_tempo_documentato':
        return 'La quota del primo tempo è in calo. La probabilità statistica del periodo supera la soglia richiesta dalla quota.'
    if decision.get('reason') == 'chiusura_non_confermata_sulla_linea_ft':
        return 'Studio con valore atteso positivo alla quota offerta e riscontri incompleti sulla linea 2,5 FT.'
    if (market.get('accreditation') or {}).get('grade') == 'FORTE':
        return f'Studio coerente con {b}. Vantaggio sul fair non negativo e aggio entro l’8%.'
    return 'Studio: quota in fascia, vantaggio sul fair non negativo e aggio entro l’8%.'


def _prematch_field(assessment, as_of):
    """Supply the sealed match samples alongside the compact statistics-first profiles."""
    from statistics_first import history, period_rows
    profiles = dict(assessment.get('profiles') or {})
    histories = (assessment.get('inputs') or {}).get('histories') or {}
    cutoff = assessment.get('statistics_as_of') or assessment.get('captured_at') or as_of
    for side in ('home', 'away'):
        profile = profiles.get(side) or {}
        if ('rows' not in profile or 'ht_rows' not in profile) and histories.get(side):
            rows = history(histories[side], cutoff)
            profiles[side] = {**profile, 'rows': rows, 'ht_rows': period_rows(rows, 'ht')}
    return build_field_verdict(profiles)


def elect_strict(records, sources, assessment, rates, favorite, table, as_of, kickoff, preferences=None, previous=None):
    from selected_qualification import premium_until
    from v7_patterns import POLICY, cell, pattern, relation
    from v7_probability import movement_relation
    from v7_triad import MARKET_FIRST_POLICY, elect_market_first, goal_priorities, market_first_active, peak_pct
    for key, row in records.items():
        source = sources[row['source_market_id']]
        spec = json.loads(key)
        f = row['features']
        observed = movement_relation(source, as_of) if row['quote'] else {}
        f.update(fair_log_move=observed.get('fair_log_move'), margin_log_move=observed.get('margin_log_move'),
                 without_peak_pct=peak_pct(assessment,spec['period']),
                 bookmakers_count=source.get('bookmakers_count', 1 if row['quote'] else 0))
        if f.get('oci_state') != 'stale_cleared' and (source.get('historical_oci') or f.get('oci') is None and finite(source.get('last_confirmed_oci'))):
            f.update(oci_state='historical', oci=None)
        f.setdefault('oci_state','missing')
        row['ft_over'] = (spec['kind']=='total' and spec['period']=='ft' and spec['side']=='over' and spec.get('line') in (2.5,3.5))
        row['ft_over_drop'] = row['ft_over'] and any(finite(f.get(k)) and f[k] <= -5+1e-9
                                                     for k in ('opening_delta_pct','delta_pct'))
        row['pattern_id'], row['factors_triggered'] = pattern(spec,rates,{**f,
            'opposite_ev':row.get('opposite_ev'),'opposite_conflict_flag':row.get('opposite_conflict_flag')},favorite)
        row['tier'] = 'BLU'
        row['confirmation'] = confirmation(spec,row,source,as_of,kickoff)
    field_path = _prematch_field(assessment, as_of)
    market_path = classify_market(records)
    field_path['captured_at'] = utc(as_of)
    market_path.update(captured_at=utc(as_of), kickoff=utc(kickoff))
    market_path = _with_closure_sources(market_path, records)
    decision_paths = {'version': RULES_VERSION, 'election_policy': TRACK_PAIR_POLICY,
        'field': field_path, 'market': market_path,
        'alignment': decision_alignment(field_path, market_path)}
    for key, row in records.items():
        spec = json.loads(row.get('price_upgrade_control_market') or key)
        row['decision_spec'] = spec
        row['field_verdict'] = field_path.get('verdict')
        row['market_verdict'] = market_path.get('verdict')
        row['vs_market_pp'] = 100*(row['calibrated']-row['fair']) if finite(row.get('fair')) else None
        row['decision_alignment'] = decision_paths['alignment']
        row['field_accreditation'] = field_path.get('accreditation')
        row['market_accreditation'] = market_path.get('accreditation')
        decisions = [_line_decision(role, row.get('price_upgrade_control_market') or key,
                                    row, field_path, market_path)
                     for role in SIGNAL_ROLES]
        row['two_track_convergent'] = any(result.get('allowed') is True
                                          and result.get('decision_basis') == 'CONVERGENZA'
                                          for result in decisions)
        row['decision_bases'] = {role: result.get('decision_basis')
                                 for role, result in zip(SIGNAL_ROLES, decisions)}
    def certify_candidate(key, event, row, origin, decision):
        history = table.get(event, {}).get(row['pattern_id'], cell())
        return {**history, **_triad_certification(row, sources[row['source_market_id']], history, origin, decision)}

    triad = {}
    new_policy = market_first_active(as_of)
    preferred = ()
    if new_policy:
        preferred, fallback = goal_priorities()
        decision_paths.update(election_policy=MARKET_FIRST_POLICY, priority_markets=list(preferred + fallback))
        slot_selections = elect_market_first(records, sources, favorite, decision_paths, as_of=as_of, kickoff=kickoff,
                                             certify_candidate=certify_candidate, previous=previous)
    else:
        slot_selections = elect_two_track_slots(records, rates, favorite, decision_paths,
                                                preferences=preferences, certify_candidate=certify_candidate)
    ordered = ranked.active(as_of)
    if ordered:
        decision_paths.update(election_policy=ranked.POLICY,
                              priority_markets=list(dict.fromkeys((*preferred, *fallback, *ranked.CATALOG))))

    def publish_choice(role, selection, official):
        key, event, reason = selection['key'], selection['event'], selection['reason']
        origin = selection['origin']
        if key is None:
            return dict(tier='NO_BET', playable=False, badge=BADGES['NO_BET'],
                market_id=None, source_market_id=None, odd=None, ev=None, quote_state='no_offer',
                label=reason, motivation=reason, no_bet_reason=reason, fallback_level=3,
                decision_origin=None, decision_origin_label=None,
                field_verdict=field_path.get('verdict'), market_verdict=market_path.get('verdict'),
                niche_id=None, horizon=None, study_only=True, observation_only=True)
        row = records[key] if official else dict(records[key])
        f = row['features']
        decision = selection['decision']
        decision_basis = decision['decision_basis']
        row.update(decision_basis=decision_basis,
                   decision_basis_label=decision_basis_label(decision_basis),
                   decision_origin=origin, decision_origin_label=decision_origin_label(origin),
                   field_verdict=field_path.get('verdict'), market_verdict=market_path.get('verdict'),
                   two_track_convergent=(origin == 'CONVERGENZA_AB'),
                   field_accreditation=decision.get('field_accreditation') or field_path.get('accreditation'),
                   market_accreditation=decision.get('market_accreditation') or market_path.get('accreditation'))
        row['decision_bases'] = {**(row.get('decision_bases') or {}), role: decision_basis}
        level = DECISION_ORIGIN_ORDER[origin] + 1
        proof = selection.get('proof') or certify_candidate(key, event, row, origin, decision)
        source = sources[row['source_market_id']]
        until = utc(source.get('cache_expires_at') if source.get('quote_status') == 'cached_stable'
                    and source.get('cache_expires_at') else premium_until(source.get('provider_updated_at'),kickoff))
        proof.update(evaluated_at=as_of, gold_valid_until=until, platinum_valid_until=until,
                     decision_origin=origin)
        tier = proof['tier']
        why = _choice_reason(origin, field_path, market_path, decision)
        explanation = dict(policy_id=POLICY, role=role, fallback_level=level,
            market_tier=1 if event in (preferred if new_policy else STRICT_FIRST[role]) else 2, pattern_id=row['pattern_id'],
            selection_reason=why,
            factors_triggered=[*row['factors_triggered'], {'id':'decision_reason', 'label':why}],
            mathematics_market=relation(row,False),
            decision_basis=decision_basis, decision_basis_label=decision_basis_label(decision_basis),
            decision_origin=origin, decision_origin_label=decision_origin_label(origin),
            field_verdict=field_path.get('verdict'), market_verdict=market_path.get('verdict'),
            field_accreditation=row.get('field_accreditation'),
            market_accreditation=row.get('market_accreditation'),
            certification=proof, price_basis='bookmaker')
        if selection['track_pair']:
            explanation['track_pair'] = selection['track_pair']
        if decision.get('track_history'):
            explanation['track_history'] = decision['track_history']
        if decision.get('independent_tracks'):
            explanation['independent_tracks'] = decision['independent_tracks']
        arbiter = decision.get('two_engines') or selection.get('two_engines') or {}
        row.update(tier=tier, playable=True, no_bet_reason=None,
                   choice_explanation=explanation, selected_qualification=proof,
                   two_engines=arbiter, validation_label=arbiter.get('label'),
                   steam_vulnerable=bool(arbiter.get('steam_vulnerable')))
        pick = signal(key, row, role)
        pick.update(playable=True, no_bet_reason=None, study_only=tier == 'BLU',
                    observation_only=tier == 'BLU', fallback_level=level,
                    decision_basis=decision_basis, decision_basis_label=decision_basis_label(decision_basis),
                    decision_origin=origin, decision_origin_label=decision_origin_label(origin),
                    field_verdict=field_path.get('verdict'), market_verdict=market_path.get('verdict'),
                    choice_explanation=explanation, selected_qualification=proof,
                    pattern_id=row['pattern_id'], factors_triggered=row['factors_triggered'],
                    price_label='Quota bookmaker', selection_policy=dict(id=MARKET_FIRST_POLICY if new_policy else POLICY),
                    badge=BADGES[tier])
        if ordered:
            pick.update(display_status=ranked.display_status(tier, row.get('ev')), fair=row.get('fair'),
                        quote=row.get('quote'), selection_policy={'id': ranked.POLICY})
        if not official and selection.get('official_allowed') is False:
            pick.update(playable=False, study_only=True, observation_only=True,
                        no_bet_reason=selection.get('gate_reason'))
        return pick

    for role, selection in slot_selections.items():
        pick = publish_choice(role, selection, True)
        if ordered:
            pick['alternatives'] = [publish_choice(role, c, False) for c in selection.get('alternatives', ())]
            pick['two_engines_policy'] = two_engines.POLICY
        triad[role] = pick
    return triad, {name:triad[role] if role in triad and triad[role]['tier'] in ('GOLD','PLATINUM') else None
                   for role,name in SIGNAL_ROLES.items()}, decision_paths


def capture(assessment, meta, as_of, weight=BASE_WEIGHT, calibration=None, *, commitments=None,
            triad_refresh=None, recent_selection=None):
    at, kickoff = stamp(as_of), stamp(meta.get('kickoff'))
    if (not at or not kickoff or at >= kickoff or meta.get('result') or
            meta.get('status_short') not in ('NS', 'TBD')):
        return None
    matrix = assessment.get('matrix') or {}
    empirical = empirical_active(at)
    raw = raw_rates(assessment)
    original_rows = matrix.setdefault('rows', [])
    prior_reason = None
    if empirical:
        from lateral_matrix import matrix_rows
        weight = BASE_WEIGHT
        if raw is None and any(price_usable(r,as_of,meta['kickoff']) for r in original_rows):
            prior_reason = 'team_rates_unavailable'
        elif raw is not None and raw['home_ft'] + raw['away_ft'] < .01:
            # Below the market fitter's minimum volume, rare-event odds fall
            # below the precision of the published probabilities.
            prior_reason = 'below_model_resolution'
        if prior_reason:
            prior = (assessment.get('inputs') or {}).get('league') or {}
            base = {side+'_'+period: league_prior(prior,side,period)[0]
                    for side in ('home','away') for period in ('ht','ft')}
            for side in ('home','away'):
                base[side+'_ht'] = min(base[side+'_ht'], .9*base[side+'_ft'])
            raw = raw_rates({'rates':base})
        if raw is not None:
            present = {market_id(canonical(r['spec'])) for r in original_rows if r.get('spec')}
            required = {k for role in STRICT_FIRST for k in STRICT_FIRST[role] + STRICT_RESERVE[role]}
            missing = {k:json.loads(k) for k in sorted((required | {UNDER25_FT}) - present)}
            if missing:
                original_rows.extend(matrix_rows(assessment,missing,score_model(raw),[]))
    if raw is None or not original_rows:
        return None
    chosen, fair_rows = quote_rows(original_rows, as_of, meta['kickoff'])
    observed = assessment.get('observed_goal_means') or {}
    statistics_at = stamp(assessment.get('statistics_as_of') or observed.get('captured_at'))
    if statistics_at and statistics_at > at:
        return None
    means = observed.get('teams') or {}
    stats = statistical_rates(raw, means)
    derived_fair = {}
    totals, fair_result = fair_inputs(fair_rows, statistics=stats if empirical else None, derived=derived_fair)
    projected = market_rates(stats, totals, fair_result)
    corrected = blend_rates(stats, projected, BASE_WEIGHT)
    calibrated = blend_rates(stats, projected, weight)
    raw_model, stat_model, fixed_model = (score_model(r) for r in (raw, stats, corrected))
    learned_model = fixed_model if calibrated == corrected else score_model(calibrated)
    baseline = {r['id']: (r.get('v51_pricing') or r).get('statistical_pct') for r in original_rows}
    publish_prices(assessment, meta, as_of, learned_model, projected, weight, means,
                   fair_totals=totals, fair_result=fair_result)
    records, pricing_context = {}, {}
    sources = {r['id']: r for r in original_rows}
    profiles = assessment.get('profiles') or {}
    from v7_movement_shadow import peak_support
    limited_national_history = national_competition(meta.get('league')) and all(
        profiles.get(side, {}).get('for_'+period, {}).get('sample', 0) >= minimum
        for side in ('home', 'away') for period, minimum in (('ft', 3), ('ht', 2)))
    for key, (row, usable) in chosen.items():
        source = sources[row['id']]
        spec = canonical(row['spec'])
        fair_p = outcome_fair(row) if usable else None
        original_p = baseline.get(row.get('id'))
        odd = row.get('odd') if usable else None
        estimate = learned_model.estimate(spec)
        raw_estimate, statistical_estimate = raw_model.estimate(spec), stat_model.estimate(spec)
        pricing_context[key] = row, estimate, raw_estimate, statistical_estimate, usable
        ev = estimate['win_weight']*(odd-1)-estimate['loss_weight'] if odd else None
        ev_low = source.get('ev_low_pct')
        supported = source.get('v7_supported') is True
        exclusions = []
        if not usable:
            exclusions.append('quota_non_eseguibile')
        if fair_p is None:
            exclusions.append('fair_non_disponibile')
        if not supported:
            exclusions.append('statistica_insufficiente')
        if ev is not None and ev <= 0:
            exclusions.append('ev_non_positivo')
        quote = ({**{k: row.get(k) for k in ('first_odd', 'opening_odd', 'bookmaker', 'bookmaker_id', 'quote_status')},
                  **{k: utc(row.get(k)) for k in ('first_observed_at', 'quote_observed_at',
                                                  'provider_updated_at')}} if usable else None)
        if quote is not None and ranked.active(at):
            verified = stamp(row.get('quote_verified_at'))
            quote.update(bet_id=row.get('bet_id'), odds_1x2=row.get('selected_market_odds') if key == RESULTS['1'] else None,
                         quote_verified_at=utc(verified),
                         quote_changed_at=row.get('quote_changed_at'), quote_attempted_at=row.get('quote_attempted_at'),
                         confirmation=row.get('quote_confirmation'), quote_age_minutes=(
                             int((at-verified).total_seconds() // 60) if verified and verified <= at else None))
        evidence = features(row, usable, as_of)
        quote_state = ('stable' if usable and (row['quote_status'] == 'cached_stable' or row.get('first_odd') == odd)
                       else 'moving' if evidence.get('net_delta_pct') else 'observed' if usable else 'missing')
        records[key] = dict(source_market_id=row['id'], label=label(spec), spec_kind=spec['kind'], side=spec['side'],
                            horizon='PT+ST' if spec['kind'] in JOINT_KINDS else HORIZONS[spec['period']],
                            raw=round(min(1., max(0., raw_estimate['p'])), 8),
                            statistics=round(min(1., max(0., statistical_estimate['p'])), 8),
                            corrected=round(bounded_probability(fixed_model, spec), 8),
                            calibrated=round(min(1., max(0., estimate['p'])), 8), fair=fair_p,
                            v51=original_p/100 if finite(original_p) else None, odd=odd, ev=ev, supported=supported,
                            study_supported=bool(supported or limited_national_history), quote_state=quote_state,
                            ev_low=ev_low/100 if usable and finite(ev_low) else None,
                            model_fair_odd=estimate['fair_odd'], quote=quote, features=evidence,
                            pricing_evidence=pricing_evidence(row, estimate, raw_estimate, statistical_estimate, usable,
                                                              include_relations=False),
                            edge_exclusions=exclusions, policy_exclusions=(source.get('opportunity') or {}).get('reasons') or [],
                            platinum_exclusions=(source.get('platinum') or {}).get('reasons') or [])
        if empirical and quote and not finite(quote.get('opening_odd')):
            quote['opening_odd'] = quote.get('first_odd') or odd
        records[key]['lambda_profile'] = market_lambda_profile(spec, stats,
            without_peak=source.get('without_peak') if type(source.get('without_peak')) is bool
                else peak_support(profiles, spec.get('period')))
        if empirical:
            shadow = calibration_shadow(spec,calibrated,records[key]['calibrated'])
            if shadow:
                records[key]['calibration_shadow'] = shadow
                if 'weaker_side_lambda' in shadow:
                    records[key]['weaker_side_lambda'] = shadow['weaker_side_lambda']
        records[key]['history_support'] = source.get('history_support')
        records[key]['decision_quality_policy'] = DECISION_QUALITY_POLICY
    mark_opposite_conflicts(records, sources, as_of, meta['kickoff'])
    niches, observed_patterns = niche_evidence(records, assessment, calibrated, stats, totals, weight,
                                               [r for r in fair_rows if r['quote_status'] == 'recent'], means)
    deficit_context = single_deficit(assessment, meta, as_of)
    for key, row in records.items():
        row['niche_id'] = next((name for name, keys in niches.items() if key in keys), None)
        source = sources[row['source_market_id']]
        margin = (row.get('features') or {}).get('margin_pct')
        promotable = (not row.get('opposite_conflict_flag') and finite(row.get('ev')) and row['ev'] > 0
                      and finite(margin) and 0 <= margin <= 8 and price_identity(source))
        if promotable and (source.get('platinum') or {}).get('eligible') is True:
            row['tier'] = 'PLATINUM'
        elif promotable and (source.get('opportunity') or {}).get('eligible') is True:
            row['tier'] = 'GOLD'
        elif row['niche_id'] or (row['supported'] and finite(row['ev']) and row['ev'] > 0
                                and finite(row['ev_low']) and row['ev_low'] >= 0):
            row['tier'] = 'BLU'
        else:
            row['tier'] = None
        if key == GOAL['over15_ht'] and deficit_context:
            floor, minimum, maximum = TRIAD_LIMITS['recommended_alternative']
            if (row['calibrated'] >= floor and finite(row['odd']) and minimum <= row['odd'] <= maximum):
                row['selection_context'] = deficit_context
                if not priority_bonus(key, 'recommended_alternative', row):
                    row.pop('selection_context')
        row.update(market_origin(source['spec'], calibrated, row, conversion=observed_patterns['conversion']))
        legs = COMBO_LEGS.get(key)
        if legs and row['odd'] is None and all(finite(records.get(leg, {}).get('odd')) for leg in legs):
            row['reference_legs'] = [dict(market_id=leg, label=records[leg]['label'], odd=records[leg]['odd'],
                                          quote=records[leg]['quote']) for leg in legs]

    price_upgrades = [] if ranked.active(as_of) else upgrade_equivalent_prices(records, sources, as_of, meta['kickoff'])
    decision_paths = None

    rome = ZoneInfo('Europe/Rome')
    days_ahead = (kickoff.astimezone(rome).date()-at.astimezone(rome).date()).days
    # Restore the pre-lock election: rank every usable market in the latest
    # prematch snapshot. Keep earlier choices only as immutable history.
    # An explicit disabled override remains available for baseline comparison.
    latest_selection = commitments is not None and (recent_selection or {}).get('enabled') is not False
    previous_commitments = commitments
    if empirical:
        from v7_learning import pattern_table, track_preferences
        from v7_triad import favorite_price
        triad, signals, decision_paths = elect_strict(records, sources, assessment, calibrated, favorite_price(fair_rows),
                               pattern_table(as_of),as_of,meta['kickoff'],track_preferences(as_of),previous=previous_commitments)
        signals.update(observations=observed_patterns)
        for key, name, reason in ((GOAL['over25_ft'],'radar_conversione','gg_pt_sale_over25_ft_scende'),
                                  (GG,'radar_sorprese','quota_alta_in_salita')):
            enabled = observed_patterns['conversion' if name=='radar_conversione' else 'rebound_gg']
            signals[name] = signal(key,records[key],reason) if enabled and key in records else None
        picks = {p['market_id']:p for p in triad.values()}
        for source in original_rows:
            for name in ('opportunity','platinum'):
                source[name] = dict(policy_id=EMPIRICAL_POLICY,rules_revision=EMPIRICAL_POLICY,eligible=False,
                                    strict_eligible=False,rank=None,reasons=['outside_selected_triad'])
        for key,row in records.items():
            pick = picks.get(key)
            source = sources[row['source_market_id']]
            row['confirmation'] = confirmation(json.loads(key),row,source,as_of,meta['kickoff'],pick=pick,
                                                patterns=observed_patterns)
            if pick:
                row['pricing_evidence'] = pricing_evidence(*pricing_context[key],as_of=as_of)
                proof = pick['selected_qualification']
                row['confirmation'].update(observation_only=pick['study_only'],
                    qualification_type='study' if pick['study_only'] else 'empirical_pattern')
                pick['confirmation'] = row['confirmation']
                for name, gate, eligible in (('opportunity','gold_reasons',row['tier'] in ('GOLD','PLATINUM')),
                                            ('platinum','platinum_reasons',row['tier']=='PLATINUM')):
                    source[name].update(eligible=eligible,strict_eligible=eligible,reasons=proof[gate],
                                        rank=None,signal='empirical' if eligible else 'excluded')
            row['policy_exclusions'] = source['opportunity']['reasons']
            row['platinum_exclusions'] = source['platinum']['reasons']
        for field, flag in (('opportunity_policy','opportunity'),('platinum_policy','platinum')):
            eligible = [sources[p['source_market_id']] for p in triad.values()
                        if p.get('source_market_id') in sources and sources[p['source_market_id']][flag]['eligible']]
            for rank,source in enumerate(eligible,1):
                source[flag]['rank'] = rank
            best_id = eligible[0]['id'] if eligible else None
            matrix[field] = dict(id=EMPIRICAL_POLICY,rules_revision=EMPIRICAL_POLICY,evaluated_at=as_of,
                probability_model=VERSION,eligible_markets=len(eligible),best_market_id=best_id,
                published_market_id=best_id)
        locked, recoveries, alternative_roles = {}, {}, ()
    else:
        triad, signals, commitments, recoveries, alternative_roles, locked = _legacy_election(
            records,sources,pricing_context,observed_patterns,matrix,meta,as_of,at,kickoff,calibrated,
            statistics_at,commitments,triad_refresh,recent_selection,days_ahead,latest_selection)
    for tier_name in ('gold','platinum'):
        signals[tier_name] = next((p for p in triad.values() if p and not p.get('observation_only')
                                   and p['tier'] == tier_name.upper()),None)
    first = next((pick for pick in triad.values() if pick), None)
    tier = max((pick['tier'] for pick in triad.values() if pick), key=TIER_RANK.__getitem__,
               default='BLU' if niches or any(row['tier'] for row in records.values()) else None)
    payload = dict(version=VERSION, status='published', fixture_id=str(meta['fixture_id']),
                   decision_quality_policy=DECISION_QUALITY_POLICY, price_upgrades=price_upgrades,
                   selected_badge_policy=EMPIRICAL_POLICY if empirical else SELECTED_BADGE_POLICY if (recent_selection or {}).get('enabled') is not False else None,
                   qualification_policy=EMPIRICAL_POLICY if empirical else POSITIVE_ALTERNATIVES_POLICY,
                   study_selection_policy=EMPIRICAL_POLICY if empirical else STUDY_SELECTION_POLICY,
                   captured_at=utc(at), kickoff=utc(kickoff), statistics_at=utc(statistics_at),
                   statistics=stats, raw_rates=raw, market_projection=projected, rates=calibrated,
                   goal_structure=goal_structure(calibrated),
                   field_verdict=(decision_paths or {}).get('field', {}).get('verdict'),
                   market_verdict=(decision_paths or {}).get('market', {}).get('verdict'),
                   decision_alignment=(decision_paths or {}).get('alignment'),
                   decision_paths=decision_paths,
                   sensitivity=dict(matrix['v7_sensitivity']),
                   weight=weight if projected else 0., calibration=calibration or 'baseline',
                   fair_inputs=dict(totals={p: {str(k): v for k, v in lines.items()} for p, lines in totals.items()},
                                    result=fair_result),
                   data_status='team_history' if any(r['supported'] for r in records.values()) else 'limited',
                   baseline_model=assessment.get('model_id'), means=means, markets=records,
                   signals=signals, triad=triad, tier=tier, badge=BADGES.get(tier),
                   horizon=first['horizon'] if first else None,
                   niche_id=(first and first['niche_id']) or next(iter(niches), None),
                   niches={name: sorted(keys) for name, keys in niches.items()})
    if empirical:
        payload['fair_inputs']['derived_totals'] = derived_fair
        payload['statistics_basis'] = 'league_prior' if prior_reason else 'observed_model'
        if prior_reason:
            payload['statistics_basis_reason'] = prior_reason
    if commitments is not None:
        from decision_shadow import capture_v7
        payload['triad_commitments'] = (save_latest_selection(triad, payload['captured_at'], previous_commitments)
            if latest_selection else commit_priced_slots(triad, payload['captured_at'], commitments))
        if latest_selection:
            payload['triad_timing'] = dict(id=LATEST_PREMATCH_POLICY, status='current',
                                          evaluated_at=payload['captured_at'])
        payload['decision_shadow'] = capture_v7(records, sources, observed_patterns, triad,
                                                locked=bool(locked), allow_model_estimates=0 <= days_ahead <= 5,
                                                as_of=as_of,kickoff=meta['kickoff'],profiles=profiles,
                                                ev_recoveries=recoveries,qualified_alternatives=alternative_roles,
                                                statistical_rates=stats,statistics_at=utc(statistics_at))
    if ranked.active(at):
        from os import getenv
        payload.update(ranked_policy=ranked.POLICY, commit_sha=getenv('GITHUB_SHA'), unused_field_signals=ranked.field_signals(assessment),
                       home_price_group=ranked.home_price_group(records.get(RESULTS['1']), meta['kickoff']))
        previous = previous_commitments or {}
        for role, pick in triad.items():
            prior = previous.get(role) or {}
            key = prior.get('market_id')
            old_row = records.get(key) or {}
            if key and key != pick.get('market_id') and not ranked.observed_quote(sources.get(old_row.get('source_market_id')) or {}):
                pick['replacement'] = {'previous_market_id': key, 'at': utc(at), 'reason': 'quota_non_confermata'}
                if not pick.get('market_id'):
                    pick['no_bet_reason'] = 'Quota non confermata'
    from official_selections import trace_snapshot
    trace_snapshot(payload, sources, profiles)
    return {**payload, 'sha256': fingerprint(payload)}


def stored_offers(assessment, fixture, as_of):
    """Read the published slots and their executable quotes without re-ranking."""
    matrix = assessment.get('matrix') or {}
    snapshot = matrix.get('v7') or {}
    triad = snapshot.get('triad') or {}
    at, captured, kickoff = (stamp(value) for value in
                             (as_of, snapshot.get('captured_at'), fixture.get('kickoff')))
    if (snapshot.get('version') != VERSION or snapshot.get('status') != 'published'
            or snapshot.get('fixture_id') != str(fixture.get('fixture_id'))
            or kickoff != stamp(snapshot.get('kickoff'))
            or not (at and captured and kickoff and captured <= at < kickoff)):
        return
    if not confirmed_triad_coherent(triad):
        return
    rows = {row['id']: row for row in matrix.get('rows', [])}
    for role in TRIAD_MARKETS:
        pick = current_pick(triad.get(role) or {},as_of)
        source = rows.get(pick.get('source_market_id')) or {}
        market = (snapshot.get('markets') or {}).get(pick.get('market_id')) or {}
        if (not pick.get('study_only') and pick.get('tier') in TIER_RANK and source.get('probability_model') == VERSION
                and (not source.get('prematch_stable') or pick['tier'] == 'BLU'
                     or (pick.get('selected_qualification') or {}).get('policy_id') in (SELECTED_BADGE_POLICY,EMPIRICAL_POLICY))
                and source['id'] == market.get('source_market_id')
                and pick.get('odd') == source.get('odd') == market.get('odd')
                and finite(pick.get('probability')) and pick['probability'] == market.get('calibrated')
                and price_usable(source, as_of, fixture['kickoff'])
                and stamp(source['quote_observed_at']) <= captured):
            yield role, pick, source
