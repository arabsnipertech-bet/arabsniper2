"""Statistics-first v4: robust goal potential, abstention, then quote confirmation.

The coefficients below are fixed engineering assumptions, not fitted accuracy.
No bookmaker value enters the statistical estimate, its sensitivity or ranking.
Goals droughts are observations, never a debt that the next match must repay.
"""
from copy import deepcopy
from datetime import timedelta
from hashlib import sha256
from math import exp, sqrt, isfinite
from statistics import mean, median
import json

from multimarket_model import SPECS, stamp, goal_probabilities, quote_benchmarks
from context_analysis import movement
from gold_competitions import national_competition, output_profile

MODEL_ID = 'statistics-first-v4.0'
VALIDATION_FROM = '2026-10-26'
TARGETS = {'over25_ft': 'over', 'over15_ht': 'over',
           'over35_ft': 'over', 'gg_ht': 'yes'}
LABELS = {'over25_ft': 'Over 2,5 finale', 'over15_ht': 'Over 1,5 primo tempo',
          'over35_ft': 'Over 3,5 finale', 'gg_ht': 'Entrambe a segno nel primo tempo'}
CONFIG = {
    'history_ft': 8, 'history_ht': 4, 'minimum_ft': 6, 'minimum_ht': 4,
    'minimum_league_ft': 12, 'minimum_league_ht': 8, 'context_weight': .60,
    'prior_matches_ft': 4, 'prior_matches_ht': 3, 'xg_max_weight': .60,
    'minimum_xg': 5, 'robust_mad_scale': 2.5, 'h2h_max_age_days': 730,
    'h2h_max_rate_change': .08, 'minimum_uplift_pp': 5,
    'top_per_market': 5, 'minimum_drop_pct': 3,
    'max_quote_age_hours': 6, 'near_kickoff_quote_age_hours': 1,
    'book_weight_in_statistics': 0, 'movement_probability_bonus': 0,
    'drought_probability_bonus': 0, 'experimental': True,
}
CONFIG_ID = sha256(json.dumps(CONFIG, sort_keys=True).encode()).hexdigest()[:16]
HISTORY_FIELDS = ('fixture_id', 'kickoff', 'date', 'season', 'side', 'league_id',
                  'home_id', 'away_id', 'friendly', 'national_group', 'halftime_available',
                  'research_ft', 'team_goals_ft', 'team_conceded_ft',
                  'team_goals_ht', 'team_conceded_ht', 'team_xg_for',
                  'team_xg_against', 'team_shots_on_target_for',
                  'team_shots_on_target_against', 'team_xg_for_ht',
                  'team_xg_against_ht')


def market_lambda_profile(spec, rates, *, without_peak=None):
    """Describe one market's recorded pre-market intensity, without a bonus.

    ST is never filled from PT/FT. Missing robustness stays unknown, not failed.
    The returned value ranks only the explicitly requested weak-side GG FT case.
    """
    kind, period, side = (spec.get(k) for k in ('kind', 'period', 'side'))
    def pair(p):
        suffix = {'ht': 'ht', 'sh': 'st', 'ft': 'ft'}.get(p)
        values = [rates.get(s+'_'+suffix) for s in ('home', 'away')] if suffix else []
        return values if len(values) == 2 and all(numeric(v) and v >= 0 for v in values) else None
    values = pair(period)
    value, basis = None, None
    if kind == 'halves_total':
        first, second = pair('ht'), pair('sh')
        basis = 'minimum_period_totals'
        if first is not None and second is not None:value = min(sum(first), sum(second))
    elif kind in ('total', 'asian_total'):
        basis = 'period_total'
        if values is not None:value = sum(values)
    elif kind == 'btts':
        basis = 'weaker_team'
        if values is not None:value = min(values)
    elif kind == 'result' and side in ('1', '2'):
        basis = 'selected_team_difference'
        if values is not None:value = (values[0]-values[1]) * (1 if side == '1' else -1)
    elif kind == 'handicap' and spec.get('line') == -.5 and side in ('home', 'away'):
        basis = 'selected_team_difference'
        if values is not None:value = (values[0]-values[1]) * (1 if side == 'home' else -1)
    return dict(period=period, basis=basis, value=value, origin='pre_market_statistics',
        without_peak=without_peak if type(without_peak) is bool else None,
        weak_side=bool(kind == 'btts' and period == 'ft' and side == 'yes' and value is not None and value < 1.),
        probability_bonus=0.)


def numeric(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and isfinite(value)


def clamp(value, lo, hi):
    return max(lo, min(hi, value))


def history(rows, as_of, season=None, *, not_before=None):
    """Only real pre-cutoff official records, with regulation-time scores."""
    now = stamp(as_of)
    selected = []
    if now is None:
        return []
    for item in rows:
        when = stamp(item.get('kickoff'))
        if not when or when >= now or not_before and when < not_before or item.get('fixture_id') is None:
            continue
        if item.get('friendly') or 'friendl' in str(item.get('league', '')).lower():
            continue
        if season is not None and str(item.get('season')) != str(season):
            continue
        ft = item.get('research_ft') or {}
        a, d = ft.get('scored'), ft.get('conceded')
        if not all(numeric(x) and x >= 0 for x in (a, d)):
            continue
        row = {k: deepcopy(item[k]) for k in HISTORY_FIELDS if k in item}
        row.update(team_goals_ft=a, team_conceded_ft=d)
        selected.append(row)
    selected.sort(key=lambda r: (stamp(r['kickoff']), str(r['fixture_id'])), reverse=True)
    unique = {}
    for row in selected:
        unique.setdefault(str(row['fixture_id']), row)
    return list(unique.values())[:CONFIG['history_ft']]


def team_history(rows, meta, as_of):
    """Select inputs before computing rates, using the fixture's competition context."""
    if national_competition(meta.get('league')):
        cutoff = stamp(as_of)
        if not cutoff:
            return []
        try:
            start = cutoff.replace(year=cutoff.year-2)
        except ValueError:  # February 29 in a leap year.
            start = cutoff.replace(year=cutoff.year-2, day=28)
        return history([row for row in rows if row.get('national_group') or national_competition(row.get('league'))],
                       as_of, not_before=start)
    clubs = [row for row in rows if not (row.get('national_group') or national_competition(row.get('league')))]
    if output_profile({'fixture': meta})['tier'] in ('national_cup', 'international_cup') and meta.get('league_id') is not None:
        cup = history([row for row in clubs if str(row.get('league_id')) == str(meta['league_id'])],
                      as_of, meta.get('season'))
        if len(cup) >= 4 and len(period_rows(cup, 'ht')) >= 3:
            return cup
    return history(clubs, as_of, meta.get('season'))


def period_rows(rows, period):
    if period == 'ft':
        return rows[:CONFIG['history_ft']]
    return [r for r in rows if r.get('halftime_available') is True and
            all(numeric(r.get(k)) and 0 <= r[k] <= r[k.replace('_ht', '_ft')] for k in
                ('team_goals_ht', 'team_conceded_ht'))][:CONFIG['history_ht']]


def league_prior(league, side, period):
    key = f'avg_{side}_goals' if period == 'ft' else f'avg_{side}_ht'
    fallback = {'home_ft': 1.45, 'away_ft': 1.15, 'home_ht': .68, 'away_ht': .52}
    value = league.get(key)
    count = league.get('sample' if period == 'ft' else 'ht_sample', 0)
    minimum = (3 if period == 'ft' else 2) if league.get('reference_scope') == 'national_team' else CONFIG['minimum_league_'+period]
    valid = numeric(value) and value >= 0 and numeric(count) and count >= minimum
    cap = 3.5 if period == 'ft' else 2.0
    return (min(cap, max(.05, value)) if valid else fallback[f'{side}_{period}'],
            int(count) if valid else 0)


def weighted(values, rows, side):
    """60/40 home/away context only when both groups have real observations."""
    if not values:
        return None
    weights = [2 ** (-i / 4) for i in range(len(rows))]
    own = [i for i, r in enumerate(rows) if r.get('side') == side]
    other = [i for i in range(len(rows)) if i not in own]
    if own and other:
        # Context boost is per observation (60/40 odds), not a fixed 60%
        # share: one home match must not outweigh seven away matches.
        for i in own:
            weights[i] *= CONFIG['context_weight']/(1-CONFIG['context_weight'])
    total = sum(weights)
    return sum(v*w for v, w in zip(values, weights))/total


def robust(values):
    """Limit exceptional influence; retain every original score in inputs."""
    if len(values) < 3:
        return list(values), None
    center = median(values)
    mad = median(abs(v-center) for v in values)*1.4826
    scale = max(mad, sqrt(max(center, .5)))
    cap = center+CONFIG['robust_mad_scale']*scale
    return [min(v, cap) for v in values], cap


def component(rows, side, direction, period, prior, use_xg=True, use_robust=True, *, peak_control=False):
    pool = period_rows(rows, period)
    field = f'team_{"goals" if direction == "for" else "conceded"}_{period}'
    pool = [r for r in pool if numeric(r.get(field))]
    values = [float(r[field]) for r in pool]
    if not values:
        return {'rate': prior, 'sample': 0, 'context_sample': 0,
                'mean': None, 'last': None, 'without_last': None, 'without_peak': None,
                'xg_sample': 0, 'xg_mean': None, 'xg_adjustment': 0.,
                'drought': 0, 'under_conversion': False, 'pressure': False,
                'peak_reduction': 0., 'last_state': 'unavailable', 'prior_weight': 1.}
    trimmed, cap = robust(values) if use_robust else (values, None)
    raw = weighted(values, pool, side)
    goal_rate = weighted(trimmed, pool, side)
    without_peak = (sum(values)-max(values))/(len(values)-1) if len(values)>1 else None
    if peak_control and use_robust and len(values)>=4 and without_peak < .8*mean(values):
        # Cap an isolated peak once, before xG blending and real-sample shrinkage.
        goal_rate = min(goal_rate, without_peak)
    # Halftime accepts halftime xG only. Fulltime xG never generates an HT bonus.
    xfield = f'team_xg_{direction}'+('_ht' if period == 'ht' else '')
    paired = [r for r in pool if numeric(r.get(xfield)) and r[xfield] >= 0]
    xvalues, _ = robust([r[xfield] for r in paired])
    xmean = weighted(xvalues, paired, side) if paired else None
    xweight = (CONFIG['xg_max_weight']*len(paired)/len(pool)
               if use_xg and len(paired) >= (3 if period == 'ht' else CONFIG['minimum_xg']) else 0.)
    # xG rows are a subset: apply only their paired goal/xG gap to the full
    # sample rate, otherwise availability of xG rows biases the level.
    paired_goal_rate = weighted([r[field] for r in paired], paired, side) if paired else None
    potential = goal_rate+xweight*(xmean-paired_goal_rate) if xweight else goal_rate
    potential = max(0., potential)
    pseudo = CONFIG['prior_matches_'+period]
    prior_weight = pseudo/(len(pool)+pseudo)
    rate = (1-prior_weight)*potential+prior_weight*prior
    last = values[0]
    reference = mean(values[1:]) if len(values) > 1 else None
    deviation = last-reference if reference is not None else None
    drought = 0
    for value in values:
        if value != 0:
            break
        drought += 1
    under = bool(xweight and xmean > paired_goal_rate+.25)
    # Shots measure supporting pressure, not interchangeable goal units.
    shots_field = f'team_shots_on_target_{direction}'+('_ht' if period == 'ht' else '')
    recent = pool[:3]
    shots = [r[shots_field] for r in recent if numeric(r.get(shots_field))]
    pressure = bool(under or len(shots) >= 2 and mean(shots) >= 4)
    return {'rate': rate, 'sample': len(pool),
            'context_sample': sum(r.get('side') == side for r in pool),
            'mean': mean(values), 'context_mean': mean([r[field] for r in pool if r.get('side') == side]) if any(r.get('side') == side for r in pool) else None,
            'weighted_mean': raw, 'robust_mean': goal_rate, 'robust_cap': cap,
            'last': last, 'without_last': reference,
            'without_peak': without_peak,
            'last_deviation': deviation,
            'last_state': 'above' if deviation is not None and deviation > .75 else
                          'below' if deviation is not None and deviation < -.75 else 'in_line',
            'peak_reduction': raw-goal_rate,
            'xg_basis': 'observed_ht_only' if period == 'ht' else 'observed_ft',
            'xg_mean': xmean, 'xg_sample': len(paired), 'xg_weight': xweight,
            'xg_adjustment': potential-goal_rate,
            'prior_weight': prior_weight, 'drought': drought,
            'under_conversion': under, 'pressure': pressure,
            'shots_mean': mean(shots) if shots else None,
            'frequency': mean(v > 0 for v in values)}


def valid_h2h(stats, meta, as_of, histories):
    now = stamp(as_of)
    seen = set()
    overlapping = {str(r['fixture_id']) for rows in histories.values() for r in rows}
    expected = {str(meta.get('home_id')), str(meta.get('away_id'))}
    eligible = []
    excluded_overlap = 0
    for row in (stats.get('h2h') or {}).get('matches', []):
        when, fid = stamp(row.get('kickoff')), str(row.get('fixture_id'))
        if (not now or not when or when >= now or now-when > timedelta(days=CONFIG['h2h_max_age_days'])
                or row.get('friendly') or row.get('fixture_id') is None or fid in seen):
            continue
        if None not in (meta.get('home_id'), meta.get('away_id')) and {str(row.get('home_id')), str(row.get('away_id'))} != expected:
            continue
        seen.add(fid)
        if fid in overlapping:
            excluded_overlap += 1
            continue
        if not numeric(row.get('total_ft')):
            continue
        eligible.append({k: row[k] for k in ('fixture_id', 'kickoff', 'home_id', 'away_id',
                         'total_ft', 'total_ht', 'halftime_available') if k in row})
    eligible.sort(key=lambda r: stamp(r['kickoff']), reverse=True)
    return eligible[:5], excluded_overlap


def rates_for(histories, league, h2h, as_of, use_xg=True, use_robust=True):
    from v7_patterns import active as empirical_active
    peak_control = empirical_active(as_of)
    profiles, rates = {}, {}
    for side in ('home', 'away'):
        other = 'away' if side == 'home' else 'home'
        profiles[side] = {}
        for period in ('ft', 'ht'):
            attack_prior, _ = league_prior(league, side, period)
            defense_prior, _ = league_prior(league, other, period)
            profiles[side]['for_'+period] = component(histories[side], side, 'for', period, attack_prior, use_xg, use_robust, peak_control=peak_control)
            profiles[side]['against_'+period] = component(histories[side], side, 'against', period, defense_prior, use_xg, use_robust, peak_control=peak_control)
    adjustments = {}
    for period in ('ft', 'ht'):
        for side, other in (('home', 'away'), ('away', 'home')):
            a = profiles[side]['for_'+period]['rate']
            d = profiles[other]['against_'+period]['rate']
            # Geometric pooling demands support from attack AND opposing defence.
            rates[side+'_'+period] = sqrt(max(.0025, a*d))
        pool = [r for r in h2h if numeric(r.get('total_'+period)) and
                (period == 'ft' or r.get('halftime_available') is True)]
        factor = 1.
        if len(pool) >= 2:
            observed = mean(r['total_'+period] for r in pool)
            expected = rates['home_'+period]+rates['away_'+period]
            freshness = mean(2**(-(stamp(as_of)-stamp(r['kickoff'])).days/365) for r in pool)
            weight = min(CONFIG['h2h_max_rate_change'], len(pool)/(len(pool)+10)*.15)*freshness
            factor += clamp(observed/max(expected, .1)-1, -1, 1)*weight
        adjustments[period] = {'sample': len(pool), 'relative_change': factor-1}
        for side in ('home', 'away'):
            rates[side+'_'+period] *= factor
    for side in ('home', 'away'):
        # Different HT/FT windows can estimate PT above FT; capping at FT
        # would force ST lambda to exactly zero. Preserve FT volume and
        # bound the PT share instead, keeping PT+ST=FT with ST>0.
        rates[side+'_ht'] = min(rates[side+'_ht'], .75*rates[side+'_ft'])
    return rates, profiles, adjustments


def probabilities(rates):
    return goal_probabilities([rates['home_ht'], rates['away_ht'],
                               rates['home_ft']-rates['home_ht'],
                               rates['away_ft']-rates['away_ht']])


def trimmed_mean(values):
    """Bruno's normal mean: drop one highest and one lowest observation."""
    values = sorted(float(v) for v in values if numeric(v))
    return mean(values[1:-1]) if len(values) >= 3 else None


def frozen_goal_observations(histories, profiles, as_of):
    """Observed scores only; ST uses paired 90-minute/HT scores of the same game."""
    means, peak_teams = {}, {}
    for side in ('home', 'away'):
        means[side], peak_teams[side] = {}, {}
        # Display means must be coherent: one common paired HT/FT sample,
        # dropping the highest- and lowest-total-goal match once.  Trimming
        # PT/ST/FT separately on different windows created impossible
        # combinations (e.g. PT 0 + ST 0 but FT 1.42).
        paired_all = [r for r in histories.get(side, [])
                      if r.get('halftime_available') is True
                      and all(numeric(r.get('team_'+k+'_'+period))
                              for k in ('goals', 'conceded') for period in ('ft', 'ht'))
                      and all(r['team_'+k+'_ft'] >= r['team_'+k+'_ht']
                              for k in ('goals', 'conceded'))][:CONFIG['history_ft']]
        retained = []
        if len(paired_all) >= 5:
            order = sorted(range(len(paired_all)),
                           key=lambda i: paired_all[i]['team_goals_ft'] + paired_all[i]['team_conceded_ft'])
            drop = {order[0], order[-1]}
            retained = [r for i, r in enumerate(paired_all) if i not in drop]
        def mean_or_none(value, sample):
            # Zero from a tiny sample is not a real 0.00 mean: store
            # null so every display shows a dash, never an invented 0.
            if value is None or (value == 0 and sample < 5):
                return None
            return value
        def coherent(period, kind):
            if not retained:
                return None
            if period == 'st':
                value = mean(r['team_'+kind+'_ft'] - r['team_'+kind+'_ht'] for r in retained)
            else:
                value = mean(r['team_'+kind+'_'+period] for r in retained)
            return mean_or_none(value, len(retained))
        for period in ('ft', 'ht'):
            pool = period_rows(histories.get(side, []), period)
            pair = [r for r in pool if all(numeric(r.get('team_'+k+'_'+period))
                    for k in ('goals', 'conceded'))]
            profile = profiles.get(side, {}).get('for_'+period, {})
            reduction = profile.get('peak_reduction')
            if not numeric(reduction) and numeric(profile.get('mean')) and numeric(profile.get('without_peak')):
                reduction = profile['mean'] - profile['without_peak']
            means[side][period] = dict(sample=len(pair),
                scored=mean_or_none(mean(r['team_goals_'+period] for r in pair) if pair else None, len(pair)),
                conceded=mean_or_none(mean(r['team_conceded_'+period] for r in pair) if pair else None, len(pair)),
                trimmed_scored=coherent(period, 'goals'),
                trimmed_conceded=coherent(period, 'conceded'),
                trimmed_sample=len(retained),
                drought=profile.get('drought') if numeric(profile.get('drought')) else None,
                peak=bool(numeric(profile.get('sample')) and profile['sample'] >= 4
                          and numeric(reduction) and reduction > .15),
                peak_reduction=round(reduction, 4) if numeric(reduction) else None)
            peak_teams[side][period] = {k: profile.get(k) for k in ('sample', 'mean', 'without_peak')}
        paired = [r for r in period_rows(histories.get(side, []), 'ht')
                  if all(numeric(r.get('team_'+k+'_'+period)) for k in ('goals', 'conceded') for period in ('ft','ht'))
                  and all(r['team_'+k+'_ft'] >= r['team_'+k+'_ht'] for k in ('goals', 'conceded'))]
        means[side]['st'] = dict(sample=len(paired),
            scored=mean_or_none(mean(r['team_goals_ft']-r['team_goals_ht'] for r in paired) if paired else None, len(paired)),
            without_peak=mean_or_none((sum(r['team_goals_ft']-r['team_goals_ht'] for r in paired)
                          -max(r['team_goals_ft']-r['team_goals_ht'] for r in paired))/(len(paired)-1)
                         if len(paired)>1 else None, len(paired)),
            conceded=mean_or_none(mean(r['team_conceded_ft']-r['team_conceded_ht'] for r in paired) if paired else None, len(paired)),
            trimmed_scored=coherent('st', 'goals'),
            trimmed_conceded=coherent('st', 'conceded'),
            trimmed_sample=len(retained))
    periods = {}
    for period in ('ft','ht'):
        pair = [peak_teams[s][period] for s in ('home','away')]
        available = all(numeric(t.get(k)) for t in pair for k in ('mean','without_peak'))
        baseline = sum(t['mean'] for t in pair) if available else None
        without = sum(t['without_peak'] for t in pair) if available else None
        periods[period] = dict(available=available, combined_mean=baseline, combined_without_peak=without,
            passes_80pct=(without+1e-9 >= .8*baseline) if available else None,
            reason=None if available else 'fewer_than_two_observed_games_for_a_team')
    return (dict(version='observed-goal-means-v3', captured_at=as_of,
                 basis='observed_regular_time_scores; common_paired_sample_drop_highest_lowest_total_match; PT_plus_ST_equals_FT', teams=means),
            dict(version='anti-peak-most-prolific-v1', captured_at=as_of, production_applied=False,
                 method='remove_one_highest_scoring_match_per_team_and_period', teams=peak_teams, periods=periods))


def statistical_analysis(match, as_of):
    stats, meta = match.get('statistics') or {}, match.get('fixture') or {}
    histories = {s: team_history((stats.get(s) or {}).get('last_matches', []), meta, as_of)
                 for s in ('home', 'away')}
    league = deepcopy(stats.get('league') or {})
    h2h, overlaps = valid_h2h(stats, meta, as_of, histories)
    rates, profiles, h2h_effect = rates_for(histories, league, h2h, as_of)
    central = probabilities(rates)
    no_xg = probabilities(rates_for(histories, league, h2h, as_of, use_xg=False)[0])
    no_peak_control = probabilities(rates_for(histories, league, h2h, as_of, use_robust=False)[0])
    raw = probabilities(rates_for(histories, league, [], as_of, use_xg=False, use_robust=False)[0])
    no_h2h = probabilities(rates_for(histories, league, [], as_of)[0])
    scenario_rates = [rates_for(histories, league, [], as_of)[0]]
    # Bind each rate probe to the actual historical observation it omits.
    # V7 also uses paired ST means; those must omit the same observation.
    scenario_sources = [dict(rates=scenario_rates[0], omitted=None)]
    scenarios = [central, no_h2h]
    # Delete one historical match at a time, not the match being predicted.
    for side in ('home', 'away'):
        for index in range(len(histories[side])):
            trial = {**histories, side: histories[side][:index]+histories[side][index+1:]}
            trial_rates = rates_for(trial, league, h2h, as_of)[0]
            scenario_rates.append(trial_rates)
            scenario_sources.append(dict(rates=trial_rates,
                omitted=dict(side=side, fixture_id=histories[side][index]['fixture_id'])))
            scenarios.append(probabilities(trial_rates))
    base_rates = {s+'_'+p: league_prior(league, s, p)[0]
                  for s in ('home', 'away') for p in ('ft', 'ht')}
    for side in ('home', 'away'):
        base_rates[side+'_ht'] = min(base_rates[side+'_ht'], base_rates[side+'_ft'])
    reference = probabilities(base_rates)
    rows = []
    for market, selection in TARGETS.items():
        period = 'ht' if market.endswith('_ht') else 'ft'
        sample = min(profiles[s]['for_'+period]['sample'] for s in profiles)
        context_sample = min(profiles[s]['for_'+period]['context_sample'] for s in profiles)
        league_n = min(league_prior(league, s, period)[1] for s in profiles)
        p = central[market][selection] if sample else None
        low = min(v[market][selection] for v in scenarios) if p is not None else None
        high = max(v[market][selection] for v in scenarios) if p is not None else None
        baseline = reference[market][selection]
        reasons, pros, cons = [], [], []
        if sample < CONFIG['minimum_'+period]:
            reasons.append(f"Servono almeno {CONFIG['minimum_'+period]} precedenti {period.upper()} validi per entrambe le squadre.")
        if context_sample < 2:
            reasons.append('Meno di due precedenti nel contesto casa/trasferta per una squadra.')
        if league_n < CONFIG['minimum_league_'+period]:
            reasons.append('Riferimento del campionato insufficiente.')
        if low is None or low < baseline+CONFIG['minimum_uplift_pp']/100:
            reasons.append('Il vantaggio statistico sul riferimento del campionato non regge le variazioni del campione.')
        if market == 'gg_ht' and any(rates[s+'_ht'] < base_rates[s+'_ht'] for s in profiles):
            reasons.append('Il potenziale del primo tempo non è sostenuto da entrambe le squadre.')
        for side, title in (('home', 'Casa'), ('away', 'Ospite')):
            profile = profiles[side]['for_'+period]
            other = 'away' if side == 'home' else 'home'
            defense = profiles[other]['against_'+period]
            pros.append(f"{title}: potenziale {profile['rate']:.2f} gol contro una difesa da {defense['rate']:.2f} gol concessi ({period.upper()}).")
            if profile['under_conversion']:
                pros.append(f"{title}: occasioni xG superiori ai gol realizzati; recupero parziale del potenziale nel calcolo.")
            if profile['peak_reduction'] > .15:
                cons.append(f"{title}: la gara più prolifica gonfia la media; il suo peso è ridotto.")
            if profile['drought']:
                (pros if profile['under_conversion'] else cons).append(
                    f"{title}: {profile['drought']} gare senza segnare, "+
                    ('con potenziale xG inespresso.' if profile['under_conversion'] else 'senza bonus automatico di rientro.'))
        eligible = not reasons
        rows.append({'market': market, 'selection': selection, 'label': LABELS[market],
                     'probability_pct': p*100 if p is not None else None,
                     'statistical_pct': p*100 if p is not None else None,
                     'probabilities': {'statistics': p, 'selection_reference': p,
                         'without_opportunities': no_xg[market][selection] if sample else None,
                         'without_peak_control': no_peak_control[market][selection] if sample else None,
                         'raw_goals': raw[market][selection] if sample else None,
                         'without_h2h': no_h2h[market][selection] if sample else None},
                     'sensitivity': {'low_pct': low*100 if low is not None else None,
                                     'high_pct': high*100 if high is not None else None,
                                     'method': 'leave_one_history_out_and_no_h2h',
                                     'is_confidence_interval': False},
                     'league_probability_pct': baseline*100,
                     'statistical_candidate': eligible, 'primary_eligible': eligible,
                     'statistical_reliability': 'sufficient_history' if eligible else 'not_selected',
                     'statistical_score': low*100 if low is not None else None,
                     'coverage': sample/CONFIG['history_'+period],
                     'source': 'analisi statistica', 'pros': pros, 'cons': cons,
                     'missing': reasons, 'selection_reasons': reasons,
                     'published_selection': False, 'published_rank': None})
    compact_league = {k: league[k] for k in ('sample', 'ht_sample', 'avg_home_goals',
                    'avg_away_goals', 'avg_home_ht', 'avg_away_ht', 'source', 'ht_source', 'as_of')
                    if k in league}
    inputs = {'histories': histories, 'league': compact_league, 'h2h': h2h}
    observed_means, peak_indicator = frozen_goal_observations(histories, profiles, as_of)
    return {'model_id': MODEL_ID, 'config_id': CONFIG_ID, 'config': deepcopy(CONFIG),
            'captured_at': as_of, 'status': 'experimental', 'validation_from': VALIDATION_FROM,
            'validation_status': 'prospective_pending', 'rates': rates, 'profiles': profiles,
            'sensitivity_rates': scenario_rates,
            'sensitivity_sources': scenario_sources,
            'observed_goal_means': observed_means, 'anti_peak_most_prolific': peak_indicator,
            'inputs': inputs, 'input_sha256': sha256(json.dumps(inputs, sort_keys=True, default=str).encode()).hexdigest(),
            'h2h': {'used': len(h2h), 'overlapping_excluded': overlaps, 'effects': h2h_effect},
            'data_quality': {s: {'sample': profiles[s]['for_ft']['sample'],
                'ht_sample': profiles[s]['for_ht']['sample'], 'xg_for': profiles[s]['for_ft']['xg_sample'],
                'opponent_strength_adjusted': False} for s in profiles},
            'markets': rows, 'best_candidate': None, 'selected_markets': [],
            'selection_diagnostic': {'status': 'statistics_first', 'allow_abstention': True,
                'opponent_strength_adjusted': False, 'book_weight_in_statistics': 0},
            'notes': ['Le stime non sono percentuali di successo già validate.',
                      'Digiuni e goleade non rendono dovuto il risultato opposto.',
                      'La forza dei singoli avversari storici non è normalizzata: il riferimento è il campionato.']}


def quote_row(market, side, fresh, available):
    bench = fresh.get(market) or {}
    books = bench.get('books') or []
    priced = sorted(books, key=lambda b: (b['odds'][side], str(b['bookmaker_id'])))
    quote = deepcopy(priced[(len(priced)-1)//2]) if priced else None
    fallback = sorted((available.get(market) or {}).get('books') or [],
                      key=lambda b: (b.get('provider_updated_at') or '', str(b.get('bookmaker_id'))), reverse=True)
    display = deepcopy(quote or (fallback[0] if fallback else None))
    for value in (quote, display):
        if value:
            value.pop('trace', None)
    return {'odd': quote['odds'][side] if quote else None, 'quote': quote,
            'display_odd': display['odds'][side] if display else None, 'display_quote': display,
            'quote_status': 'recent' if quote else 'stale' if display else 'missing',
            'book_probability_pct': (bench['probabilities'][side]*100) if bench else None,
            'bookmakers_count': len(books), 'movement': movement(books, side)}


def coherent_drop(move):
    return (move.get('confirmed') is True and move.get('agreeing_books', 0) >= 2 and
            move.get('agreeing_books', 0) > move.get('paired_books', 0)/2 and
            move.get('direction') == 'down' and move.get('fair_direction_coherent') is True and
            numeric(move.get('oci')) and move['oci'] > 0 and
            move.get('amplitude_pct', 0) >= CONFIG['minimum_drop_pct'])


def confirm_markets(assessment, quotes, meta, as_of):
    now, kickoff = stamp(as_of), stamp(meta.get('kickoff'))
    age = CONFIG['near_kickoff_quote_age_hours'] if now and kickoff and 0 < (kickoff-now).total_seconds() <= 10800 else CONFIG['max_quote_age_hours']
    observed = {key: [b for b in books if stamp(b.get('provider_updated_at'))]
                for key, books in (quotes or {}).items() if key in SPECS}
    recent = {key: [b for b in books if now and
                   0 <= (now-stamp(b['provider_updated_at'])).total_seconds() <= age*3600]
              for key, books in observed.items()}
    fresh, available = quote_benchmarks(recent, as_of), quote_benchmarks(observed, as_of)
    for row in assessment['markets']:
        row.update(quote_row(row['market'], row['selection'], fresh, available))
        p, odd = row['statistical_pct'], row['odd']
        ratio = p/100*odd if p is not None and odd is not None else None
        row['price_assessment'] = {'reference_source': 'statistics_only',
            'reference_probability_pct': p, 'reference_fair_odd': 100/p if p else None,
            'break_even_probability_pct': 100/odd if odd else None,
            'return_index': ratio, 'estimated_return_pct': (ratio-1)*100 if ratio is not None else None,
            'status': 'unvalidated_positive_estimate' if ratio is not None and ratio > 1 else 'no_positive_estimate' if ratio is not None else 'missing_price',
            'validated_advantage': False, 'note': 'Rendimento stimato dal modello, non validato.'}
        move = row['movement']
        confirmation = 'not_evaluated' if not row['statistical_candidate'] else 'unavailable' if not odd else 'neutral'
        if row['statistical_candidate'] and odd:
            if coherent_drop(move):
                confirmation = 'confirmed'
            elif move.get('confirmed') and move.get('direction') == 'up' and move.get('fair_direction_coherent'):
                confirmation = 'contrary'
        patterns = []
        if confirmation == 'confirmed' and row['market'] == 'over25_ft':
            ops = move.get('operators') or []
            above = [o for o in ops if numeric(o.get('initial')) and o['initial'] > 2 and
                     o.get('delta_pct', 0) < 0 and o.get('leg_fair_delta_pp', 0) > 0]
            if len(above) >= 2 and len(above) > len(ops)/2:
                patterns.append('over25_from_above_2')
        row['market_confirmation'] = {'status': confirmation, 'scope': 'same_market',
            'probability_bonus': 0, 'patterns': patterns,
            'margin_change_pp': move.get('median_overround_delta_pp')}
    one_x_two = []
    for side in ('1', 'x', '2'):
        one_x_two.append({'market': '1x2_ft', 'selection': side,
                         'label': {'1': 'Casa', 'x': 'Pareggio', '2': 'Ospite'}[side],
                         **quote_row('1x2_ft', side, fresh, available)})
    probabilities_1x2 = (fresh.get('1x2_ft') or {}).get('probabilities') or {}
    favorite = max(probabilities_1x2, key=probabilities_1x2.get) if probabilities_1x2 else None
    fav = next((r for r in one_x_two if r['selection'] == favorite), None)
    gg = next(r for r in assessment['markets'] if r['market'] == 'gg_ht')
    pattern = {'active': False, 'scope': '1x2_context', 'probability_bonus': 0}
    if favorite in ('1', '2') and fav and fav['odd'] and 1.5 <= fav['odd'] <= 1.7:
        underdog = 'away' if favorite == '1' else 'home'
        profile = assessment['profiles'][underdog]['for_ft']
        active = bool(gg['statistical_candidate'] and coherent_drop(fav['movement']) and
                      profile['drought'] >= 1 and profile['under_conversion'])
        pattern.update(active=active, favorite=favorite, favorite_odd=fav['odd'],
                       opponent_drought=profile['drought'], opponent_under_conversion=profile['under_conversion'])
        if active:
            gg['market_confirmation']['patterns'].append('favorite_drop_opponent_under_conversion')
            if gg['market_confirmation']['status'] in ('neutral', 'unavailable'):
                gg['market_confirmation'].update(status='context', scope='1x2_context')
    assessment['book_context'] = {'favorite_drought': pattern, 'markets': one_x_two}
    assessment['quote_max_age_hours'] = age
    return assessment


def evaluate(match, as_of, quotes=None):
    # Deliberate stage boundary: no quote object is passed to statistical_analysis.
    result = statistical_analysis(match, as_of)
    return confirm_markets(result, quotes or {}, match.get('fixture') or {}, as_of)


def expire_preserved_prices(assessment, meta, as_of):
    """An API outage must not keep an old blue confirmation apparently current."""
    now, kickoff = stamp(as_of), stamp(meta.get('kickoff'))
    age = CONFIG['near_kickoff_quote_age_hours'] if now and kickoff and 0 < (kickoff-now).total_seconds() <= 10800 else CONFIG['max_quote_age_hours']
    expired_context = False
    main = assessment.get('markets', [])
    for row in [*main, *(assessment.get('book_context') or {}).get('markets', [])]:
        quote = row.get('quote')
        if not quote:
            continue
        at = stamp(quote.get('provider_updated_at'))
        if now and at and 0 <= (now-at).total_seconds() <= age*3600:
            continue
        row.update(display_quote=quote, display_odd=row.get('odd'), quote=None, odd=None,
                   quote_status='stale', book_probability_pct=None)
        if row.get('market') == '1x2_ft':
            expired_context = True
        if row.get('market_confirmation'):
            row['market_confirmation'].update(status='unavailable' if row.get('statistical_candidate') else 'not_evaluated', patterns=[])
        if row.get('price_assessment'):
            row['price_assessment'].update(status='missing_price', break_even_probability_pct=None,
                                            return_index=None, estimated_return_pct=None)
    if expired_context:
        assessment.get('book_context', {}).get('favorite_drought', {}).update(active=False)
        for row in main:
            if row.get('market_confirmation', {}).get('status') == 'context':
                row['market_confirmation'].update(status='unavailable' if not row.get('odd') else 'neutral', patterns=[])


def build_selection_board(day, as_of):
    """Publish up to five per market; statistics determine admission and order."""
    now = stamp(as_of)
    ranking = {market: [] for market in TARGETS}
    locked = {market: set() for market in TARGETS}
    seen = set()
    for match in day.get('matches', []):
        assessment, meta = match.get('multimarket') or {}, match.get('fixture') or {}
        kickoff = stamp(meta.get('kickoff'))
        fid = str(meta.get('fixture_id'))
        if assessment.get('model_id') != MODEL_ID or not now or not kickoff or fid in seen:
            continue
        seen.add(fid)
        if kickoff <= now or meta.get('result'):
            for row in assessment.get('markets', []):
                if row.get('published_selection') and row.get('market') in locked:
                    locked[row['market']].add(fid)
            continue
        assessment['best_candidate'] = None
        expire_preserved_prices(assessment, meta, as_of)
        assessment['selected_markets'] = []
        assessment['selection_as_of'] = as_of
        for row in assessment.get('markets', []):
            row.update(published_selection=False, published_rank=None)
            if row.get('statistical_candidate') and row['market'] in TARGETS:
                ranking[row['market']].append((match, row))
    board = {}
    for market, pairs in ranking.items():
        pairs.sort(key=lambda item: (-item[1]['statistical_score'],
                                     -item[1]['coverage'], item[0]['fixture']['kickoff'],
                                     str(item[0]['fixture']['fixture_id'])))
        remaining = max(0, CONFIG['top_per_market']-len(locked[market]))
        picked = pairs[:remaining]
        board[market] = {'label': LABELS[market], 'eligible': len(pairs), 'selected': [],
                         'started_selections': len(locked[market]), 'remaining_slots': remaining}
        for rank, (match, row) in enumerate(picked, 1):
            meta, assessment = match['fixture'], match['multimarket']
            row.update(published_selection=True, published_rank=rank)
            assessment['selected_markets'].append(market)
            if assessment['best_candidate'] is None or row['statistical_score'] > assessment['best_candidate']['statistical_score']:
                assessment['best_candidate'] = row
            board[market]['selected'].append({'fixture_id': str(meta['fixture_id']),
                'market': market, 'rank': rank, 'kickoff': meta['kickoff'],
                'statistical_pct': row['statistical_pct'], 'statistical_score': row['statistical_score'],
                'confirmation': row['market_confirmation']['status']})
    day['selection_board'] = {'model_id': MODEL_ID, 'config_id': CONFIG_ID,
        'as_of': as_of, 'max_per_market': CONFIG['top_per_market'], 'markets': board,
        'ranking': 'statistical_sensitivity_floor', 'book_weight_in_ranking': 0}
    return day['selection_board']


def market_anchored_rates(rates, prices, factor=.15):
    """Fit a market-prior scoring share at fixed total, then shrink towards it.

    This leaves the statistical source untouched and keeps each team's HT/FT
    fraction. A 1X2 prior alone cannot identify a new total goal expectation.
    """
    from lateral_matrix import poisson
    from multimarket_model import fair
    if (set(prices) != {'1', 'x', '2'} or
            not all(numeric(v) and v > 1 for v in prices.values())):
        return dict(rates), None
    probabilities, margin = fair(prices)
    if not 0 <= margin <= 9:
        return dict(rates), None
    side = max(('1', '2'), key=lambda k: probabilities[k])
    fav, other = ('home', 'away') if side == '1' else ('away', 'home')
    target = probabilities[side]
    total = rates['home_ft']+rates['away_ft']
    def win(rate):
        f, u = poisson(rate), poisson(total-rate)
        return sum(p*sum(u[:i]) for i,p in enumerate(f))
    original = win(rates[fav+'_ft'])
    if not (target >= .58 or prices[side] <= 1.60) or abs(original-target) <= .15:
        return dict(rates), None
    lo, hi = .01, total-.01
    for _ in range(36):
        mid = (lo+hi)/2
        if win(mid) < target: lo = mid
        else: hi = mid
    alpha = clamp(factor, 0., .35)
    new_fav = (1-alpha)*rates[fav+'_ft']+alpha*(lo+hi)/2
    output = dict(rates)
    for team, value in ((fav, new_fav), (other, total-new_fav)):
        output[team+'_ft'] = value
        output[team+'_ht'] = min(value, rates[team+'_ht']*value/rates[team+'_ft'])
    return output, dict(favorite=side, raw_favorite_probability=original,
                        fair_favorite_probability=target, factor=alpha,
                        total_goals_preserved=total)
