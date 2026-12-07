from datetime import date, datetime, timedelta
from copy import deepcopy
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'src'), str(ROOT/'auditor')]

from audit_storage import read_store, write_store
from current_audit import forecast_day
from gold_storage import sha, write_manifest
from lateral_matrix import FAMILIES, build_matrix, market_id, settle_spec, specification
from matrix_pipeline import build_board
from matrix_quotes import collect
from v7_archive import ROME, WEIGHTS, day_path, quote_evidence, results_for_day, valid_snapshot
from v7_decision import (AWAY, BOTH_GOALS, COMBOS, EV_RECOVERY_AGGIO_V1, GG, GG_BOTH, GG_CARRY, GG_FT, GOAL,
                         OVER_CARRY, capture, commit_priced_slots, market_origin, prior_triad_commitments,
                         ev_recovery_candidates, quote_rows, revise_priced_slots, route, stored_offers)
from v7_learning import STATE, active_weight, deduplicated, fit, run
from v7_maintenance import MARKER, complete_price_pages, consolidate, price_window
from v7_probability import BASE_WEIGHT, blend_rates, market_rates, price_usable, raw_rates, result_probabilities, score_model

AT = '2026-11-09T22:30:00+01:00'
LATER = '2026-11-09T22:40:00+01:00'
START = '2026-11-09T23:45:00+01:00'
META = dict(fixture_id=321, kickoff=START, status_short='NS')
RATES = dict(home_ft=1.25, away_ft=1.20, home_ht=.55, away_ht=.50)
def history_profile(goals, conceded, halftime, halftime_conceded):
    rows = [{'team_goals_ft': g, 'team_conceded_ft': c, 'team_goals_ht': h,
             'team_conceded_ht': hc, 'halftime_available': True}
            for g,c,h,hc in zip(goals,conceded,halftime,halftime_conceded)]
    return {'rows': rows, 'ht_rows': rows,
            'for_ft': dict(sample=8, mean=1.5, without_last=1.5, without_peak=1.),
            'for_ht': dict(sample=4, mean=.6, without_last=.6, without_peak=.5)}
PROFILES = {
    'home': history_profile([4,3,3],[2,2,2],[2,1,1],[1,1,1]),
    'away': history_profile([2,2,2],[2,2,2],[1,1,1],[1,1,1])}
PATTERNS = dict(conversion=False, rebound_gg=False)

FT = GOAL['over25_ft']
HT = GOAL['over15_ht']
HIGH = GOAL['over35_ht']
UNDER_ST = market_id(specification('total', 'sh', 'under', 1.5))
OVER_ST = GOAL['over25_sh']


def row(spec, odd=2.50, p=.45, fair=.40):
    return dict(id=market_id(spec), spec=spec, quality='supported', family=FAMILIES[spec['kind']], period=spec['period'],
                statistical_pct=p*100, odd=odd, first_odd=odd, quote_status='recent',
                quote_observed_at=AT, first_observed_at=AT, provider_updated_at=AT, quote_executable=True,
                bookmaker_id='1', selected_margin_pct=5, selected_market_fair_pct=fair*100,
                oci=10, paired_books=3, agreeing_books=2,
                selected_movement=dict(delta_pct=0, persistence=.5, reversal=False, fair_delta_pp=0))


def cross_market_quotes():
    return [row(specification('result','ft','1'),1.65,.62,.60),
            row(specification('result','ft','2'),2.45,.42,.40),
            row(specification('btts','ft','yes'),2.10,.55,.52)]

def add_cross_market_prices(matrix):
    for quote in cross_market_quotes():
        existing = next((item for item in matrix['rows'] if item.get('spec') == quote['spec']), None)
        if existing is None:
            matrix['rows'].append(quote)
        else:
            existing.update(quote)

def assessment():
    return dict(rates=RATES, statistics_as_of=AT, profiles=PROFILES, matrix=dict(rows=[
        row(json.loads(FT)), row(json.loads(HT),2.40,.50,.48),
        row(json.loads(GG), 6., .20, .17), *cross_market_quotes()]))


class MathAndRouting(unittest.TestCase):
    def test_legacy_recommended_under_survives_a_higher_ranked_opposite_offer(self):
        def priced(key, p, odd, label):
            return dict(source_market_id=key, label=label, calibrated=p, odd=odd, ev=-.01, ev_low=-.02,
                        tier=None, niche_id=None, horizon='ST', spec_kind='total', model_fair_odd=1/p,
                        quote_state='moving', study_supported=True, features={})

        under = priced(UNDER_ST, .40, 2.54, 'Under 1,5 ST')
        first, _ = route({UNDER_ST: under}, PATTERNS, study=True,
                         locked={'recommended_alternative': UNDER_ST})
        commitments = commit_priced_slots(first, AT, {})
        self.assertEqual(commitments['recommended_alternative']['market_id'], UNDER_ST)
        records = {UNDER_ST: {**under, 'odd': 2.42}, OVER_ST: priced(OVER_ST, .44, 2.80, 'Over 2,5 ST')}
        fresh, _ = route(records, PATTERNS, study=True)
        self.assertIsNone(fresh['recommended_alternative'], 'New studies must respect the declared role universe')
        locked = {'recommended_alternative': UNDER_ST}
        updated, _ = route(records, PATTERNS, study=True, locked=locked)
        pick = updated['recommended_alternative']
        self.assertEqual((pick['market_id'], pick['odd']), (UNDER_ST, 2.42))
        self.assertNotIn(OVER_ST, (pick['market_id'] for pick in updated.values() if pick))
        self.assertEqual(commit_priced_slots(updated, LATER, commitments), commitments)

        records[UNDER_ST]['odd'] = None
        waiting, signals = route(records, PATTERNS, study=True, allow_model_estimates=True, locked=locked)
        self.assertEqual(waiting['recommended_alternative']['quote_state'], 'model_estimate')
        self.assertEqual(waiting['recommended_alternative']['market_id'], UNDER_ST)
        self.assertIsNone(signals['consigliata'])
        del records[UNDER_ST]
        missing, _ = route(records, PATTERNS, study=True, allow_model_estimates=True, locked=locked)
        self.assertFalse(any(missing.values()))

    def test_origin_badges_cover_every_market_and_slot_in_a_v7_snapshot(self):
        a = build_matrix(dict(rates=RATES, profiles={}), AT)
        snapshot = capture(a, META, AT)
        markets = snapshot['markets']
        self.assertEqual(len(markets), len(a['matrix']['rows']))
        self.assertTrue(all(m['origin_badge'] and 'Prob. V7 ' in m['origin_tooltip']
                            and 'Quota equa ' in m['origin_tooltip'] for m in markets.values()))
        self.assertEqual(markets[FT]['origin_badge'], "Volume 90' (λ 2,45)")
        self.assertIn('λ Casa 0,55 · Ospite 0,50', markets[GG]['origin_tooltip'])
        self.assertIn('λ 1,05', markets[GG_CARRY]['origin_tooltip'])
        for slot in filter(None, snapshot['triad'].values()):
            market = markets[slot['market_id']]
            for key in ('origin_badge', 'origin_tooltip'):
                self.assertEqual(slot[key], market[key])
        self.assertTrue(valid_snapshot(snapshot, META, AT))

    def test_origin_hierarchy_uses_the_same_market_and_actual_flow_numbers(self):
        rates = raw_rates({'rates': RATES})
        base = dict(calibrated=.54, model_fair_odd=1.85, odd=None, ev=None, ev_low=None,
                    tier=None, niche_id=None, features={})
        for kind, period, expected in (
            ('btts', 'ht', 'Bilanciamento 1°T'), ('asian_total', 'ht', 'Ritmo 1°T (λ 1,05)'),
            ('btts', 'sh', 'Spinta Ripresa 2°T'), ('total', 'sh', 'Dinamica 2°T (λ 1,40)'),
            ('btts', 'ft', "Indice GG 90'"), ('total', 'ft', "Volume 90' (λ 2,45)"),
            ('result', 'ft', "Forza 90' (1,25-1,20)"), ('dnb', 'ft', "Forza 90' (1,25-1,20)"),
            ('handicap', 'ft', "Forza 90' (1,25-1,20)"), ('both_halves', 'ft', 'Incrocio 1°T+2°T'),
        ):
            origin = market_origin({'kind': kind, 'period': period}, rates, base)
            self.assertEqual(origin['origin_badge'], expected)
            self.assertIn('Prob. V7 54,0% → Quota equa 1,85', origin['origin_tooltip'])

        spec = json.loads(FT)
        priced = dict(base, odd=2.16, quote={'first_odd': 2.25}, ev=.166, ev_low=.04)
        for patch, expected, detail in (
            ({'niche_id': 'fav_home_pt_vulnerable', 'tier': 'PLATINUM'}, 'Favorita PT', 'λ 1°T casa 0,55'),
            ({'niche_id': 'balanced_1x2_inversion'}, 'Inversione 1X2', 'casa 52,4%'),
            ({'niche_id': 'bookmaker_shift_rebound'}, 'Rimbalzo PT', 'compressione sul finale'),
            ({'niche_id': 'pt_st_symmetry_11_22'}, 'Simmetria 1°+2°T', 'λ 1,40'),
            ({'features': {'oci': 38, 'agreeing_books': 2, 'paired_books': 3}}, 'Flusso OCI +38,0', '2/3 · EV +16,6%'),
            ({'tier': 'PLATINUM', 'features': {'oci': 30, 'opening_delta_pct': -3}}, 'Flusso OCI +30,0', '-3,0%'),
            ({'features': {'oci': -12}}, 'Valore Contrarian', 'EV prudente +4,0%'),
            ({'features': {'margin_pct': 5.4}}, 'Valore +EV (16,6%)', 'Aggio 5,4%'),
            ({'ev': -.02, 'ev_low': -.05, 'features': {'oci': 8}}, 'Quota in calo, conferma insufficiente', '2,25 a 2,16'),
        ):
            with self.subTest(expected=expected):
                origin = market_origin(spec, rates, {**priced, **patch}, conversion=True)
                self.assertEqual(origin['origin_badge'], expected)
                self.assertIn(detail, origin['origin_tooltip'])

    def test_badge_release_rebuilds_private_feeds_from_existing_observations(self):
        from refresh_opportunities import cached_refresh_safe
        paths = ['src/v7_decision.py', 'src/refresh_opportunities.py', 'web/lateral-matrix.js',
                 'web/lateral-matrix.css', 'web/gold-dashboard-live.html', 'tests/test_v7.py']
        self.assertTrue(cached_refresh_safe(paths))
        self.assertFalse(cached_refresh_safe(paths + ['src/v7_probability.py']))
        self.assertFalse(cached_refresh_safe(paths + ['src/odds_collection.py']))

    def test_shot_prefers_supported_single_with_observed_price(self):
        from test_v7_surgical_quality import record
        from v7_decision import select_priced_shot
        rows = {k: record(json.loads(k), p, odd)[1] for k, p, odd in
                ((GG_CARRY, .4, 5.), (GG, .25, 5.), (GOAL['over25_ht'], .17, 5.5))}
        triad = {'high_odds_shot': {'market_id': GG_CARRY}}
        signals = {'colpaccio': triad['high_odds_shot']}
        select_priced_shot(triad, signals, rows)
        self.assertEqual((triad['high_odds_shot']['market_id'], triad['high_odds_shot']['odd']), (GG, 5.))
        self.assertIsNone(signals['colpaccio'])
        rows[GG]['odd'] = None
        select_priced_shot(triad, signals, rows)
        self.assertEqual(triad['high_odds_shot']['market_id'], GOAL['over25_ht'])

    def test_no_books_keep_estimates_out_of_the_shot_even_with_only_priors(self):
        for kickoff in (START, '2026-11-13T19:00:00+01:00', '2026-11-14T19:00:00+01:00'):
            a = assessment()
            for row in a['matrix']['rows']:
                row.update(odd=None, first_odd=None, quote_status='missing', quote_executable=False)
            meta = dict(META, kickoff=kickoff)
            snapshot = capture(a, meta, AT)
            self.assertTrue(all(pick['tier'] == 'NO_BET' for pick in snapshot['triad'].values()))
            self.assertTrue(all(pick['market_id'] is None and pick['label'] == 'Nessuna convergenza'
                                for pick in snapshot['triad'].values()))
            self.assertFalse(any(snapshot['signals'][role] for role in ('primary', 'consigliata', 'colpaccio', 'gold', 'platinum')))
            self.assertFalse(list(stored_offers(a, meta, AT)))
            from odds_recovery_diagnostic import rendered_browser_coverage
            a['matrix']['v7'] = snapshot
            rendered = rendered_browser_coverage([{'fixture': meta, 'multimarket': a}], datetime.fromisoformat(AT))
            self.assertEqual(rendered['full_triads'], 0)
            self.assertEqual(rendered['cards_with_estimates'], 0)
            a['profiles'] = {}
            prior = capture(a, meta, AT)
            self.assertTrue(all(pick['tier'] == 'NO_BET' for pick in prior['triad'].values()))
            self.assertFalse(any(prior['signals'][tier] for tier in ('gold', 'platinum')))

    def test_study_uses_compatible_real_prices_without_publishing_weak_ev(self):
        def candidate(key, probability, odd, fair, horizon):
            return dict(source_market_id=key, label=key, calibrated=probability, odd=odd,
                        ev=-.03 if odd else None, ev_low=-.12 if odd else None, tier=None,
                        niche_id=None, horizon=horizon, spec_kind=json.loads(key)['kind'],
                        model_fair_odd=fair, quote_state='stable' if odd else 'missing',
                        study_supported=True, features={})

        records = {GG_FT: candidate(GG_FT, .54, 1.8, 1.85, 'FT'),
                   HT: candidate(HT, .40, None, 2.5, 'PT'),
                   GG: candidate(GG, .22, 4.0, 4.55, 'PT')}
        triad, signals = route(records, PATTERNS, study=True, allow_model_estimates=True)
        self.assertEqual([r['market_id'] for r in triad.values()], [GG_FT, HT, GG])
        self.assertTrue(all(r['tier'] == 'BLU' and r['study_only'] for r in triad.values()))
        estimate = triad['recommended_alternative']
        self.assertEqual((estimate['odd'], estimate['model_fair_odd'], estimate['quote_state']), (None, 2.5, 'model_estimate'))
        self.assertFalse(any(signals[k] for k in ('primary', 'consigliata', 'colpaccio', 'gold', 'platinum')))
        today, _ = route(records, PATTERNS, study=True)
        self.assertIsNone(today['recommended_alternative'])
        records[HT].update(odd=2.4, ev=-.04, ev_low=-.10, quote_state='moving')
        self.assertEqual(route(records, PATTERNS, study=True)[0]['recommended_alternative']['odd'], 2.4)

        records[GG_FT].update(odd=None, model_fair_odd=1.85, quote_state='missing')
        records[GG].update(odd=3.0, study_supported=False)
        records[AWAY] = candidate(AWAY, .30, 3.2, 3.33, 'FT')
        records[AWAY]['study_supported'] = False
        triad, signals = route(records, PATTERNS, study=True, allow_model_estimates=True)
        self.assertEqual([r['market_id'] for r in triad.values()], [GG_FT, HT, AWAY])
        self.assertEqual(triad['most_probable']['quote_state'], 'model_estimate')
        self.assertEqual(triad['high_odds_shot']['odd'], 3.2)
        self.assertIn('scelta compatibile', triad['high_odds_shot']['motivation'])
        self.assertFalse(any(signals[tier] for tier in ('gold', 'platinum')))

    def test_retained_price_can_feed_fair_projection_and_stays_in_studio(self):
        a = assessment()
        ft = a['matrix']['rows'][0]
        ft.update(odd=2.05, first_odd=2.05, provider_updated_at='2026-11-08T18:00:00+01:00',
                  quote_observed_at='2026-11-08T19:00:00+01:00', quote_status='cached_stable',
                  prematch_stable=True, cache_expires_at=START, oci=0., delta_pct=0.)
        snapshot = capture(a, META, AT)
        self.assertEqual(snapshot['fair_inputs']['totals']['ft']['2.5'], .4)
        self.assertEqual(snapshot['markets'][FT]['quote_state'], 'stable')
        self.assertFalse(ft['opportunity']['eligible'])
        self.assertFalse(ft['platinum']['eligible'])

    def test_draw_changes_fit_and_strong_favorite_gains_probability(self):
        baseline = raw_rates({'rates': RATES})
        balanced = market_rates(baseline, {}, (.65, .20, .15))
        fewer_draws = market_rates(baseline, {}, (.715, .12, .165))
        self.assertGreater(sum(fewer_draws[s+'_ft'] for s in ('home','away')),
                           sum(balanced[s+'_ft'] for s in ('home','away')))
        corrected = blend_rates(baseline, balanced, .65)
        original = score_model(baseline)
        result = specification('result', 'ft', '1')
        self.assertGreater(score_model(corrected).estimate(result)['p'], original.estimate(result)['p'])
        for team in ('home', 'away'):
            self.assertAlmostEqual(corrected[team+'_ft'], corrected[team+'_ht']+corrected[team+'_st'])
        self.assertAlmostEqual(sum(result_probabilities(2.9, .71)), 1.)

    def test_combos_share_the_same_score_events_and_zero_second_half(self):
        rates = dict(home_ft=1.3, away_ft=.85, home_ht=1.3, away_ht=.85)
        model = score_model(rates)
        p = lambda spec: model.estimate(spec)['p']
        self.assertAlmostEqual(p(json.loads(OVER_CARRY)), p(specification('total','ht','over',2.5)), places=10)
        self.assertAlmostEqual(p(specification('halves_total','ft','over',.5,.5)), 0.)
        self.assertLess(p(json.loads(GG_CARRY)), p(json.loads(GG)))
        self.assertEqual(p(json.loads(GG_BOTH)), 0.)
        self.assertLessEqual(p(json.loads(GG)), p(json.loads(HT)))
        self.assertAlmostEqual(p(json.loads(HIGH)) + p(specification('total','ht','under',3.5)), 1., places=10)
        score = dict(status='PEN', home_ht=2, away_ht=2, home_ft=2, away_ft=2,
                     extra_time={'home': 4, 'away': 2}, penalties={'home':5,'away':4})
        self.assertEqual(settle_spec(json.loads(HIGH), score), (1.,0.))
        self.assertEqual(settle_spec(specification('result','ft','x'), score), (1.,0.))
        self.assertIsNone(settle_spec(json.loads(HIGH), dict(score,status='SUSP')))

    def test_real_and_asian_prices_share_one_market_and_future_is_ineligible(self):
        spec = json.loads(HIGH)
        classic = row(spec, 7.)
        asian = row(dict(spec, kind='asian_total'), 8.)
        picks, _ = quote_rows([classic, asian], AT, START)
        self.assertEqual(list(picks), [HIGH])
        self.assertEqual(picks[HIGH][0]['odd'], 8.)
        fallback, _ = quote_rows([dict(classic, quote_status='stale'), asian], AT, START)
        self.assertEqual(fallback[HIGH][0]['odd'], 8.)
        self.assertFalse(price_usable(dict(asian, quote_observed_at=START), AT, START))
        self.assertFalse(price_usable(dict(asian, quote_executable=False), AT, START))
        odds = {'response': [{'fixture': {'id': 321}, 'update': AT, 'bookmakers': [
            {'id': 1, 'name': 'Book', 'bets': [{'id': 6, 'name': 'Goals Over/Under First Half',
                'values': [{'value':'Over 3.5','odd':'7.0'}, {'value':'Under 3.5','odd':'1.10'}]}]}]}]}
        groups, _ = collect(odds, 321, AT)
        self.assertEqual(next(iter(groups.values()))['specs']['over'], spec)

    def test_conversion_observes_a_market_even_when_triade_has_no_eligible_price(self):
        p, odd = .42, 2.
        records = {FT: dict(source_market_id=FT, label='Over 2,5 FT', calibrated=p,
                            odd=odd, ev=p*odd-1, ev_low=-.2, horizon='FT',
                            tier='BLU', niche_id='bookmaker_shift_rebound', features={})}
        triad, signals = route(records, dict(PATTERNS, conversion=True))
        self.assertEqual(signals['radar_conversione']['market_id'], FT)
        self.assertTrue(all(pick is None for pick in triad.values()))

    def test_snapshot_hash_survives_serialization_and_rejects_postkickoff(self):
        snapshot = json.loads(json.dumps(capture(assessment(), META, AT)))
        self.assertTrue(valid_snapshot(snapshot, META, AT))
        self.assertFalse(valid_snapshot(snapshot, META, START))
        snapshot['markets'][FT]['calibrated'] = .99
        self.assertFalse(valid_snapshot(snapshot, META, AT))
        self.assertIsNone(capture(assessment(), META, START))
        self.assertIsNone(capture(assessment(), dict(META,result={'status':'FT'}), AT))

    def test_active_tiers_share_v7_and_started_snapshot_is_immutable(self):
        a = build_matrix(dict(rates=dict(RATES, home_ft=2.0, away_ft=1.3),
                              profiles=PROFILES, markets=[]), AT)
        matrix = a['matrix']
        add_cross_market_prices(matrix)
        over = next(r for r in matrix['rows'] if r['id'] == FT)
        baseline = over['statistical_pct']
        quote = row(json.loads(FT), 2.10, fair=1/(2.10*1.05))
        quote.pop('statistical_pct')
        over.update(quote, first_odd=2.10/.96, bookmaker='Test', oci=38,
                    market_fair_pct=100/(2.10*1.05), delta_pct=-4, paired_books=4, agreeing_books=3,
                    movement_confirmed=True, fair_direction_coherent=True,
                    selected_movement=dict(delta_pct=-4, fair_delta_pp=2, persistence=.67, reversal=False))
        meta = dict(META, country='Italy', league='Serie A')
        fixture = dict(fixture=meta, multimarket=a)
        day = {'matches': [fixture]}
        with patch.dict('os.environ', {'GOLD_PRIVATE': 'true', 'V7_SHADOW_ONLY': 'true'}):
            build_board(day, AT)
            snapshot = matrix['v7']
            for policy in ('opportunity_policy', 'platinum_policy'):
                self.assertEqual(matrix[policy]['probability_model'], snapshot['version'])
                self.assertEqual(matrix[policy]['best_market_id'], FT)
            primary = snapshot['triad']['most_probable']
            self.assertEqual(primary['market_id'], FT)
            self.assertEqual(primary['tier'], 'BLU')
            self.assertEqual(primary['badge'], '◆ BLU')
            self.assertIn('two_track_vs_market_band',primary['selected_qualification']['gold_reasons'])
            self.assertEqual(primary['odd'], over['odd'])
            self.assertEqual(primary['horizon'], 'FT')
            self.assertEqual(fixture['display']['primary_choice'], primary)
            self.assertEqual(fixture['triad'], snapshot['triad'])
            self.assertEqual(list(stored_offers(a, meta, AT)), [])
            self.assertAlmostEqual(over['statistical_pct']/100, snapshot['markets'][FT]['calibrated'], places=6)
            self.assertAlmostEqual(snapshot['markets'][FT]['v51'], baseline/100)
            self.assertAlmostEqual(over['ev_pct'], over['statistical_pct']*over['odd']-100, places=3)
            self.assertTrue(valid_snapshot(snapshot, meta, AT))
            build_board(day, AT)
            self.assertEqual(matrix['v7'], snapshot)
            build_board(day, START)
            self.assertEqual(matrix['v7'], snapshot)
            self.assertEqual(list(stored_offers(a, meta, START)), [])

    def test_fresh_scan_reranks_after_missing_analysis_without_reusing_old_price_locks(self):
        old = assessment()
        old['matrix']['v7'] = capture(old, META, AT)
        meta = dict(META, country='Italy', league='Serie A')
        commitments = prior_triad_commitments(old, meta, LATER)
        self.assertTrue(commitments)
        saved = {'321': {'fixture': meta, 'multimarket': old}}
        a = build_matrix(dict(rates=RATES, profiles=PROFILES, markets=[]), LATER)
        a.pop('rates')
        item = {'fixture': meta, 'multimarket': a}
        build_board({'matches': [item]}, LATER, previous_matches=saved)
        self.assertIsNone(a['matrix']['v7'])
        self.assertEqual(a['matrix']['v7_waiting_commitments']['slots'], commitments)

        refreshed = build_matrix(dict(rates=RATES, profiles=PROFILES, markets=[]), LATER)
        new = {'fixture': meta, 'multimarket': refreshed}
        build_board({'matches': [new]}, LATER, previous_matches={'321': item})
        snapshot = refreshed['matrix']['v7']
        self.assertTrue(valid_snapshot(snapshot, meta, LATER))
        self.assertEqual(snapshot['triad_commitments'], {})
        self.assertEqual(item['multimarket']['matrix']['v7_waiting_commitments']['slots'], commitments)
        self.assertEqual(snapshot['triad_timing']['status'], 'current')
        postponed = dict(meta, kickoff='2026-11-10T20:45:00+01:00')
        self.assertEqual(prior_triad_commitments(a, postponed, LATER), {})

    def test_triad_orders_by_probability_and_enforces_exact_role_limits(self):
        def priced(key, p, odd, tier='BLU', niche_id=None, delta=None):
            spec = json.loads(key)
            return dict(source_market_id=key, label=key, calibrated=p, odd=odd,
                        ev=p*odd-1, ev_low=p*odd-1.01, tier=tier, niche_id=niche_id,
                        horizon='PT+ST' if spec in COMBOS else {'ht':'PT','sh':'ST','ft':'FT'}[spec['period']],
                        features=dict(net_delta_pct=delta))
        records = {GG_FT:priced(GG_FT,.62,1.85), FT:priced(FT,.52,2.1),
                   BOTH_GOALS:priced(BOTH_GOALS,.54,2.25),
                   HT:priced(HT,.48,2.25),
                   GG:priced(GG,.26,5.), HIGH:priced(HIGH,.21,10.),
                   AWAY:priced(AWAY,.25,8.,delta=-3.)}
        triad, _ = route(records, PATTERNS)
        self.assertEqual([pick['market_id'] for pick in triad.values()], [GG_FT, HT, GG])
        records[GG]['calibrated'] = .15999
        self.assertIsNone(route(records, PATTERNS)[0]['high_odds_shot'])
        records[AWAY]['features']['net_delta_pct'] = 5.
        self.assertEqual(route(records, PATTERNS)[0]['high_odds_shot']['market_id'], AWAY)
        records[HT]['ev_low'] = -0.0001
        self.assertIsNone(route(records, PATTERNS)[0]['recommended_alternative'])

    def test_all_four_niches_require_observed_inputs(self):
        from context_analysis import congruence_triggers
        profiles = deepcopy(PROFILES)
        profiles['home']['against_ft'] = {'xg_mean': 1.}
        means = {side: {'st': {'sample': 4}} for side in ('home', 'away')}
        prices = dict(home={'odd': 1.70}, gg_ht={'odd': 5.50, 'features': {'net_delta_pct': 5., 'oci': -51}},
                      over25_ft={'odd': 1.75, 'features': {'net_delta_pct': -1}},
                      over15_ht={'odd': 3.50})
        rates = dict(home_ht=.75, away_ht=.60, home_st=.80, away_st=.80, home_ft=1.55, away_ft=1.40)
        observed = congruence_triggers(profiles, means, rates, prices, {}, {}, None)
        self.assertTrue(all(value for key, value in observed.items() if key != 'balanced_1x2_inversion'))
        self.assertFalse(observed['balanced_1x2_inversion'])
        balanced = dict(rates, home_ht=.73, away_ht=.62)
        opening, current = {'1':2.2,'2':2.8}, {'1':2.3,'2':2.7}
        self.assertTrue(congruence_triggers(profiles, means, balanced, prices, opening, current, .44)
                        ['balanced_1x2_inversion'])
        self.assertFalse(congruence_triggers(profiles, means, balanced, prices, opening, opening, .44)
                         ['balanced_1x2_inversion'])
        prices['gg_ht']['features']['oci'] = -50
        prices['home']['odd'] = 1.701
        self.assertFalse(congruence_triggers(profiles, means, rates, prices, {}, {}, None)['rebound_gg'])
        self.assertFalse(congruence_triggers(profiles, means, rates, prices, {}, {}, None)['fav_home_pt_vulnerable'])
        self.assertFalse(congruence_triggers(profiles, {}, rates, prices, {}, {}, None)['pt_st_symmetry_11_22'])

    def test_combo_without_direct_odd_has_a_model_reference_only(self):
        assessment = build_matrix(dict(rates=RATES, profiles=PROFILES), AT)
        rows = {r['id']: r for r in assessment['matrix']['rows']}
        for key in (GG, FT):
            rows[key].update(row(json.loads(key)))
        snapshot = capture(assessment, META, AT)
        reference = snapshot['markets'][GG_CARRY]
        self.assertIsNone(reference['odd'])
        self.assertIsNone(reference['ev'])
        self.assertEqual([leg['market_id'] for leg in reference['reference_legs']], [GG, FT])
        self.assertAlmostEqual(reference['model_fair_odd'], 1/reference['calibrated'], places=5)
        rows[FT]['quote_observed_at'] = START
        self.assertNotIn('reference_legs', capture(assessment, META, AT)['markets'][GG_CARRY])


class EVRecovery(unittest.TestCase):
    def candidate(self, key=FT, *, p=.60, odd=1.60, fair=.58, low=-.05):
        spec = json.loads(key)
        source = row(spec, odd, p, fair)
        source.update(v7_supported=True, probability_model='arabsniper-v7.0', bookmaker='Single book',
                      selected_margin_pct=100*(1/(odd*fair)-1))
        record = dict(source_market_id=key, label=key, calibrated=p, statistics=.62, raw=.61, odd=odd,
                      fair=fair, ev=p*odd-1, ev_low=low, supported=True, tier=None, niche_id=None,
                      horizon='FT' if spec['period'] == 'ft' else 'PT', spec_kind=spec['kind'],
                      model_fair_odd=1/p, quote_state='stable', study_supported=True,
                      quote={'first_odd':odd}, features={'margin_pct':source['selected_margin_pct']})
        return record, source

    def recoveries(self, records, sources, **kwargs):
        return ev_recovery_candidates(records, sources, AT, START, AT, **kwargs)

    def fixture(self):
        a = assessment()
        a['rates'] = dict(home_ft=1.6, away_ft=1.5, home_ht=.7, away_ht=.6)
        _, source = self.candidate()
        a['matrix']['rows'] = [source, *cross_market_quotes()]
        return a

    def test_negative_ev_and_prudent_ev_remain_visible_and_unchanged(self):
        record, source = self.candidate()
        records, sources = {FT:record}, {FT:source}
        before = deepcopy((records,sources))
        ordinary, ordinary_signals = route(records, PATTERNS, study=True)
        triad, signals = route(records, PATTERNS, study=True, ev_recoveries=self.recoveries(records,sources))
        self.assertTrue(ordinary['most_probable']['study_only'])
        self.assertIsNone(ordinary_signals['primary'])
        pick = triad['most_probable']
        self.assertIs(signals['primary'],pick)
        self.assertEqual((pick['market_id'],pick['odd'],pick['probability'],pick['ev'],pick['ev_low']),
                         (FT,record['odd'],record['calibrated'],record['ev'],record['ev_low']))
        self.assertLess(pick['ev'],0)
        self.assertLess(pick['ev_low'],0)
        self.assertEqual(pick['tier'],'BLU')
        self.assertFalse(pick.get('study_only'))
        self.assertIn('EV originale -4,0%',pick['motivation'])
        self.assertFalse(signals['gold'] or signals['platinum'])
        self.assertEqual((records,sources),before)

    def test_configured_ev_band_has_exact_user_boundaries_and_no_margin_compensation(self):
        for ev, accepted in ((-.10000001,False),(-.10,True),(-.000001,True),(0.,False),(.01,False)):
            with self.subTest(ev=ev):
                record, source = self.candidate(p=(1+ev)/1.6,fair=.5,low=ev-.01)
                record['ev'] = ev
                self.assertEqual(bool(self.recoveries({FT:record},{FT:source})),accepted)
        record, source = self.candidate()
        for ev in (None,float('nan'),float('inf')):
            with self.subTest(ev=ev):
                self.assertFalse(self.recoveries({FT:{**record,'ev':ev}},{FT:source}))

    def test_requires_independent_statistics_prudent_probability_and_same_book_fair(self):
        record, source = self.candidate()
        for changes in ({'statistics':None},{'statistics':.57},{'ev_low':None},{'ev_low':-.08},
                        {'ev':-.02},{'ev_low':-.02},{'calibrated':.57},{'fair':.59},{'supported':False}):
            with self.subTest(changes=changes):
                self.assertFalse(self.recoveries({FT:{**record,**changes}},{FT:source}))
        for changes in ({'selected_margin_pct':None},{'selected_margin_pct':30.},
                        {'selected_market_fair_pct':None},{'quality':'limited'}, {'v7_supported':False},
                        {'probability_model':'other'},{'quote_source':'synthetic_combo'},
                        {'quote_executable':False},{'quote_status':'missing'},{'prematch_stable':True},
                        {'bookmaker_id':None},{'provider_updated_at':LATER},{'quote_observed_at':LATER}):
            with self.subTest(changes=changes):
                self.assertFalse(self.recoveries({FT:record},{FT:{**source,**changes}}))
        for statistics_at in (None,LATER):
            self.assertFalse(ev_recovery_candidates({FT:record},{FT:source},AT,START,statistics_at))
        self.assertFalse(ev_recovery_candidates({FT:record},{FT:source},START,START,AT))

    def test_flag_off_and_invalid_configuration_reproduce_ordinary_routing(self):
        record, source = self.candidate()
        for policy in ({**EV_RECOVERY_AGGIO_V1,'enabled':False},
                       {**EV_RECOVERY_AGGIO_V1,'min_ev':-.11},
                       {**EV_RECOVERY_AGGIO_V1,'min_ev':0},
                       {**EV_RECOVERY_AGGIO_V1,'roles':()}):
            with self.subTest(policy=policy):
                recoveries = self.recoveries({FT:record},{FT:source},policy=policy)
                self.assertFalse(recoveries)
                self.assertEqual(route({FT:record},PATTERNS,study=True,ev_recoveries=recoveries),
                                 route({FT:record},PATTERNS,study=True))

    def test_roi_and_duplicate_price_signals_cannot_supply_statistical_evidence(self):
        record, source = self.candidate()
        ordinary = self.recoveries({FT:record},{FT:source})
        for roi, oci in ((1e6,100),(-1e6,-100)):
            changed = {**record,'roi':roi,'features':{**record['features'],'oci':oci}}
            self.assertEqual(self.recoveries({FT:changed},{FT:{**source,'roi':roi}}),ordinary)
            self.assertFalse(self.recoveries({FT:{**changed,'statistics':None}},{FT:source}))

    def test_considered_roles_are_configured_separately(self):
        records, sources = {}, {}
        for key, p, odd, fair in ((FT,.60,1.60,.58),(HT,.38,2.50,.36),(GG,.23,4.,.21)):
            records[key],sources[key] = self.candidate(key,p=p,odd=odd,fair=fair,low=p*odd-1-.01)
        recoveries = self.recoveries(records,sources)
        self.assertEqual(set(recoveries),set(EV_RECOVERY_AGGIO_V1['roles']))
        _, signals = route(records,PATTERNS,study=True,ev_recoveries=recoveries)
        self.assertIsNotNone(signals['primary'])
        self.assertIsNotNone(signals['consigliata'])
        self.assertIsNotNone(signals['colpaccio'])
        for role in EV_RECOVERY_AGGIO_V1['roles']:
            policy = {**EV_RECOVERY_AGGIO_V1, 'roles': (role,)}
            self.assertEqual(set(self.recoveries(records,sources,policy=policy)), {role})

    def test_recommended_and_colpaccio_require_poisson_and_statistics_to_support_the_price(self):
        for role,key,p,odd,fair in (('recommended_alternative',HT,.38,2.50,.36),
                                    ('high_odds_shot',GG,.23,4.,.21)):
            with self.subTest(role=role):
                record,source = self.candidate(key,p=p,odd=odd,fair=fair,low=p*odd-1-.01)
                boundary = 1/odd
                record.update(raw=boundary,statistics=boundary)
                proofs = self.recoveries({key:record},{key:source})
                triad,signals = route({key:record},PATTERNS,study=True,ev_recoveries=proofs)
                pick = triad[role]
                self.assertFalse(pick.get('study_only'))
                self.assertEqual(pick['ev'],record['ev'])
                self.assertEqual(pick['probability'],p)
                self.assertEqual(pick['tier'],'BLU')
                self.assertIn('Poisson grezzo',pick['motivation'])
                self.assertIn('Pareggio alla quota',pick['motivation'])
                self.assertEqual(pick['ev_recovery']['break_even_probability'],boundary)
                for field in ('raw','statistics'):
                    for value in (None,float('nan'),0,boundary-1e-7):
                        self.assertFalse(self.recoveries({key:{**record,field:value}},{key:source}))
                self.assertFalse(signals['gold'] or signals['platinum'])

    def test_aggio_cannot_replace_price_support_for_the_new_roles(self):
        for key,p,odd,fair in ((HT,.38,2.50,.36),(GG,.23,4.,.21)):
            record,source = self.candidate(key,p=p,odd=odd,fair=fair,low=p*odd-1-.01)
            record.update(raw=(fair+1/odd)/2,statistics=(fair+1/odd)/2)
            self.assertFalse(self.recoveries({key:record},{key:source}))
            record.update(raw=.8,statistics=.8)
            self.assertTrue(self.recoveries({key:record},{key:source}))
            for roi in (1e6,-1e6):
                changed = {**record,'roi':roi}
                self.assertEqual(self.recoveries({key:changed},{key:{**source,'roi':roi}}),
                                 self.recoveries({key:record},{key:source}))

    def test_new_roles_cannot_promote_frozen_study_commitments(self):
        for role,key,p,odd,fair in (('recommended_alternative',HT,.38,2.50,.36),
                                    ('high_odds_shot',GG,.23,4.,.21)):
            record,source = self.candidate(key,p=p,odd=odd,fair=fair,low=p*odd-1-.01)
            records,sources = {key:record},{key:source}
            old,_ = route(records,PATTERNS,study=True)
            commitments = commit_priced_slots(old,AT,{})
            self.assertTrue(commitments[role]['study_only'])
            self.assertFalse(self.recoveries(records,sources,commitments=commitments))
            triad,_ = route(records,PATTERNS,ev_recoveries=self.recoveries(records,sources))
            new = commit_priced_slots(triad,AT,{})
            retained,_ = route(records,PATTERNS,locked={role:key},
                               ev_recoveries=self.recoveries(records,sources,commitments=new))
            self.assertEqual(retained[role],triad[role])

    def test_new_roles_keep_their_existing_probability_and_price_limits(self):
        for key,p,odd,fair in ((HT,.31,2.50,.28),(HT,.45,2.14,.40),
                               (GG,.15,6.,.14),(GG,.27,3.49,.25)):
            record,source = self.candidate(key,p=p,odd=odd,fair=fair,low=p*odd-1-.01)
            role = 'recommended_alternative' if key == HT else 'high_odds_shot'
            _,signals = route({key:record},PATTERNS,study=True,
                             ev_recoveries=self.recoveries({key:record},{key:source}))
            self.assertIsNone(signals['consigliata' if role == 'recommended_alternative' else 'colpaccio'])

    def test_new_roles_keep_the_exact_negative_ev_band(self):
        for role,key,odd in (('recommended_alternative',HT,2.5),('high_odds_shot',GG,4.)):
            for ev,accepted in ((-.10000001,False),(-.10,True),(-.000001,True),(0.,False),(.01,False)):
                with self.subTest(role=role,ev=ev):
                    record,source = self.candidate(key,p=(1+ev)/odd,odd=odd,fair=.8/odd,low=ev-.01)
                    record['ev'] = ev
                    self.assertEqual(bool(self.recoveries({key:record},{key:source})),accepted)

    def test_capture_recovers_both_new_roles_with_real_poisson_without_repricing(self):
        fixture = assessment()
        fixture['rates'] = dict(home_ft=1.7,away_ft=1.6,home_ht=.7,away_ht=.7)
        fixture['matrix']['rows'] = [row(json.loads(key),odd,.4,1/(odd*1.09))
                                     for key,odd in ((FT,1.8),(HT,2.5),(GG,4.))]
        for source in fixture['matrix']['rows']:
            source['selected_margin_pct'] = 9.
        before,after = deepcopy(fixture),deepcopy(fixture)
        with patch.dict(EV_RECOVERY_AGGIO_V1,roles=('most_probable',)):
            baseline = capture(before,META,AT,commitments={})
        changed = capture(after,META,AT,commitments={})
        for role,signal_key in (('recommended_alternative','consigliata'),('high_odds_shot','colpaccio')):
            self.assertTrue(baseline['triad'][role]['study_only'])
            self.assertIsNone(baseline['signals'][signal_key])
            promoted = changed['signals'][signal_key]
            self.assertFalse(promoted.get('study_only'))
            self.assertLess(promoted['ev'],0)
            self.assertEqual(promoted['ev'],baseline['triad'][role]['ev'])
            self.assertEqual(promoted['probability'],baseline['triad'][role]['probability'])
        self.assertEqual(changed['triad']['most_probable'],baseline['triad']['most_probable'])
        for key in ('statistics','raw_rates','market_projection','rates','weight','means','calibration'):
            self.assertEqual(changed[key],baseline[key])
        for key in baseline['markets']:
            omitted = ('tier','ev_recovery','confirmation','origin_badge','origin_tooltip')
            self.assertEqual({k:v for k,v in changed['markets'][key].items() if k not in omitted},
                             {k:v for k,v in baseline['markets'][key].items() if k not in omitted})
        self.assertEqual(before['matrix']['rows'],after['matrix']['rows'])
        self.assertTrue(valid_snapshot(changed,META,AT))

    def test_positive_ev_selections_for_every_role_are_identical(self):
        records, sources = {}, {}
        records[FT],sources[FT] = self.candidate()
        for key, p, odd, tier in ((GG_FT,.55,2.,'BLU'),(HT,.46,2.6,'GOLD'),(GG,.30,4.,'PLATINUM')):
            records[key],sources[key] = self.candidate(key,p=p,odd=odd,fair=.95/odd,low=.05)
            records[key]['tier'] = tier
        ordinary = route(records,PATTERNS,study=True)
        self.assertEqual(route(records,PATTERNS,study=True,ev_recoveries=self.recoveries(records,sources)),ordinary)
        self.assertTrue(all(pick for pick in ordinary[0].values()))

    def test_recovery_cannot_contradict_or_displace_an_existing_colpaccio(self):
        home = market_id(specification('result','ft','1'))
        record, source = self.candidate(home)
        away, away_source = self.candidate(AWAY,p=.25,odd=5.,fair=.18,low=.1)
        away.update(tier='BLU',features={'net_delta_pct':3.})
        records,sources = {home:record,AWAY:away},{home:source,AWAY:away_source}
        ordinary = route(records,PATTERNS)
        changed = route(records,PATTERNS,ev_recoveries=self.recoveries(records,sources))
        self.assertEqual(changed,ordinary)
        self.assertIsNone(changed[0]['most_probable'])
        self.assertEqual(changed[0]['high_odds_shot']['market_id'],AWAY)

    def test_recovery_ranks_by_probability_and_keeps_role_price_order(self):
        records,sources = {},{}
        records[FT],sources[FT] = self.candidate()
        records[GG_FT],sources[GG_FT] = self.candidate(GG_FT,p=.59,low=-.07)
        triad,_ = route(records,PATTERNS,ev_recoveries=self.recoveries(records,sources))
        self.assertEqual(triad['most_probable']['market_id'],FT)
        records,sources = {},{}
        records[FT],sources[FT] = self.candidate(p=.46,odd=2.15,fair=.44,low=-.04)
        records[HT],sources[HT] = self.candidate(HT,p=.5,odd=2.15,fair=.4,low=.05)
        records[HT]['tier'] = 'BLU'
        triad,_ = route(records,PATTERNS,ev_recoveries=self.recoveries(records,sources))
        self.assertIsNone(triad['most_probable'])
        self.assertEqual(triad['recommended_alternative']['market_id'],HT)

    def test_old_commitments_cannot_be_promoted_and_new_recoveries_can_be_retained(self):
        record,source = self.candidate()
        records,sources = {FT:record},{FT:source}
        old,_ = route(records,PATTERNS,study=True)
        old_commitments = commit_priced_slots(old,AT,{})
        self.assertFalse(self.recoveries(records,sources,commitments=old_commitments))
        triad,_ = route(records,PATTERNS,ev_recoveries=self.recoveries(records,sources))
        commitments = commit_priced_slots(triad,AT,{})
        before = deepcopy(commitments)
        recoveries = self.recoveries(records,sources,commitments=commitments)
        retained,_ = route(records,PATTERNS,locked={'most_probable':FT},ev_recoveries=recoveries)
        self.assertEqual(retained['most_probable'],triad['most_probable'])
        self.assertEqual(commit_priced_slots(retained,LATER,commitments),before)

    def test_capture_preserves_probabilities_prices_policies_and_snapshot_hash_contract(self):
        before,after = self.fixture(),self.fixture()
        with patch.dict(EV_RECOVERY_AGGIO_V1,enabled=False):
            baseline = capture(before,META,AT,commitments={})
        changed = capture(after,META,AT,commitments={})
        self.assertIsNone(baseline['signals']['primary'])
        self.assertIn('ev_recovery',changed['signals']['primary'])
        for key in ('statistics','raw_rates','market_projection','rates','weight','means','calibration'):
            self.assertEqual(changed[key],baseline[key])
        for key in baseline['markets']:
            # Qualification metadata changes; every estimate and price remains identical.
            presentation={'tier','ev_recovery','confirmation','origin_badge','origin_tooltip'}
            stripped = {k:v for k,v in changed['markets'][key].items() if k not in presentation}
            self.assertEqual(stripped,{k:v for k,v in baseline['markets'][key].items() if k not in presentation})
        self.assertEqual(after['matrix']['rows'],before['matrix']['rows'])
        self.assertFalse(changed['signals']['gold'] or changed['signals']['platinum'])
        self.assertTrue(valid_snapshot(changed,META,AT))
        after['matrix']['v7'] = changed
        offers = list(stored_offers(after,META,AT))
        self.assertEqual(len(offers),1)
        self.assertEqual(offers[0][1]['ev'],baseline['triad']['most_probable']['ev'])
        retained = capture(deepcopy(after),META,LATER,commitments=changed['triad_commitments'])
        self.assertIn('ev_recovery',retained['triad']['most_probable'])
        self.assertEqual(retained['triad_commitments']['most_probable']['captured_at'], retained['captured_at'])
        self.assertEqual(retained['triad_commitments']['most_probable']['market_id'],
                         changed['triad_commitments']['most_probable']['market_id'])
        self.assertEqual(changed['triad_commitments']['most_probable']['captured_at'], baseline['captured_at'])
        # Explicit rollback still preserves the legacy recovery gate on old locks.
        old = capture(self.fixture(),META,LATER,commitments=baseline['triad_commitments'],
                      recent_selection={'enabled': False})
        self.assertTrue(old['triad']['most_probable']['study_only'])
        self.assertIsNone(old['signals']['primary'])


class ArchiveAndWorkflow(unittest.TestCase):
    def test_shadow_uses_the_last_published_snapshot_at_or_before_one_hour(self):
        from decision_shadow import V7_VERSION

        def publication(captured, published, meta=META):
            snapshot = capture(assessment(), meta, captured, commitments={})
            self.assertTrue(valid_snapshot(snapshot, meta, published))
            return dict(fixture=meta, captured_at=published, publication_snapshot=True,
                        multimarket=dict(matrix=dict(v7=snapshot)))

        at_hour = '2026-11-09T22:45:00+01:00'
        after_hour = '2026-11-09T22:46:00+01:00'
        records = {'old': publication(AT, AT), 'hour': publication(at_hour, at_hour),
                   'late': publication(after_hour, after_hour)}
        store = {'analysis_updates': records}
        now = datetime.fromisoformat('2026-11-10T02:01:00+01:00')
        day = date(2026, 11, 9)
        score = {'321': dict(status='FT', home_ht=2, away_ht=1, home_ft=3, away_ft=2)}
        audited = results_for_day(store, day, now, score)['fixtures']['321']['decision_shadow']
        hour, latest = audited['before_hour'], audited['latest']
        self.assertEqual(hour['captured_at'], '2026-11-09T21:45:00+00:00')
        self.assertEqual(latest['captured_at'], '2026-11-09T21:46:00+00:00')
        self.assertEqual(hour['version'], V7_VERSION)
        self.assertTrue(any(pick and pick['v51'] is not None and pick['win'] is not None
                            for pick in hour['variants']['published'].values()))
        records['moved'] = publication(AT, AT, dict(META, kickoff='2026-11-10T00:45:00+01:00'))
        disputed = results_for_day(store, day, now, score)['fixtures']['321']['decision_shadow']
        self.assertEqual(disputed, {'status': 'kickoff_conflict'})

    def test_archive_uses_journal_order_for_republished_prematch_versions(self):
        old = capture(assessment(), META, AT, commitments={})
        new_at = '2026-11-09T22:40:00+01:00'
        new = capture(assessment(), META, new_at, commitments={})

        def publication(snapshot, at):
            return dict(fixture=META, captured_at=at, publication_snapshot=True,
                        multimarket=dict(matrix=dict(v7=snapshot)))

        store = {'analysis_updates': {
            # The order of iteration is deliberately not chronological.
            'duplicate': publication(old, '2026-11-09T23:40:00+01:00'),
            'post_start': publication(new, '2026-11-09T23:45:00+01:00'),
            'night': publication(old, AT),
            'fast': publication(new, new_at),
            'cached_before_hour': publication(old, '2026-11-09T22:44:00+01:00'),
            'cached_late': publication(old, '2026-11-09T23:39:00+01:00'),
        }}
        day = date(2026, 11, 9)
        now = datetime.fromisoformat('2026-11-10T02:01:00+01:00')
        scores = {'321': dict(status='FT', home_ht=2, away_ht=0, home_ft=2, away_ft=1)}
        output = results_for_day(store, day, now, scores)
        self.assertEqual(set(output['fixtures']), {'321'})
        self.assertEqual(output['rejected_forecasts'], 1)
        fixture = output['fixtures']['321']
        self.assertEqual(fixture['forecast_sha256'], old['sha256'])
        self.assertEqual(fixture['decision_shadow']['before_hour']['captured_at'], old['captured_at'])
        self.assertEqual(fixture['outcomes'][FT]['win'], 1.)
        market_ids = [row['market'] for row in output['samples']]
        self.assertEqual(len(market_ids), len(set(market_ids)))
        self.assertEqual(store['analysis_updates']['fast']['multimarket']['matrix']['v7'], new)

    def test_auditor_settles_the_committed_market_even_when_the_card_has_no_current_quote(self):
        commitment = dict(market_id=UNDER_ST, label='Under 1,5 ST', odd=2.54, horizon='ST',
                          captured_at=AT, study_only=True)
        a = assessment()
        snapshot = capture(a, META, LATER, commitments={'recommended_alternative': commitment},
                           recent_selection={'enabled': False})
        self.assertNotIn(UNDER_ST, snapshot['markets'])
        self.assertIsNone(snapshot['triad']['recommended_alternative'])
        record = dict(fixture=META, captured_at=LATER, publication_snapshot=True,
                      multimarket=dict(matrix=dict(v7=snapshot)))
        now = datetime.fromisoformat('2026-11-10T02:01:00+01:00')
        ledger = {'analysis_updates': {'saved': record}}
        late_goals = {'321': dict(status='FT', home_ht=1, away_ht=0, home_ft=3, away_ft=1)}
        evidence = results_for_day(ledger, date(2026, 11, 9), now, late_goals)['fixtures']['321']
        self.assertEqual(evidence['triad']['recommended_alternative'], commitment)
        self.assertEqual(evidence['outcomes'][UNDER_ST], {'win': 0., 'loss': 1., 'roi': -1.})
        early_goals = {'321': dict(status='FT', home_ht=2, away_ht=0, home_ft=3, away_ft=0)}
        evidence = results_for_day(ledger, date(2026, 11, 9), now, early_goals)['fixtures']['321']
        self.assertEqual(evidence['outcomes'][UNDER_ST], {'win': 1., 'loss': 0., 'roi': 1.54})

    def test_price_writers_cannot_select_a_different_engine(self):
        maintenance = (ROOT/'.github/workflows/v7-maintenance.yml').read_text()
        self.assertIn("V7_SHADOW_ONLY: ${{ vars.V7_SHADOW_ONLY || 'false' }}", maintenance)
        for filename in ('fast_scan.yml', 'night_scan.yml'):
            workflow = (ROOT/'.github/workflows'/filename).read_text()
            self.assertNotIn('V7_SHADOW_ONLY', workflow)

    def test_italian_midnight_partition_and_separate_results(self):
        snap = capture(assessment(), META, AT)
        record = dict(fixture=META, captured_at=AT, publication_snapshot=True, model_version='v5',
                      multimarket=dict(matrix=dict(v7=snap)))
        key = f'v5::321::publication::{AT}'
        now = datetime.fromisoformat('2026-11-10T00:01:00+01:00')
        self.assertEqual(forecast_day('analysis_updates',key,record,now),'2026-11-09')
        later = dict(record, fixture=dict(META,kickoff='2026-11-10T00:00:00+01:00'))
        self.assertEqual(forecast_day('analysis_updates',key,later,now),'2026-11-10')
        store = {'analysis_updates':{key:record}}
        pending = results_for_day(store, date(2026,11,9), now)
        self.assertEqual(pending['fixtures']['321']['status'], 'pending')
        self.assertFalse(pending['samples'])
        self.assertTrue(all(x is None for x in pending['fixtures']['321']['outcomes'].values()))
        final = results_for_day(store, date(2026,11,9), now+timedelta(hours=4),
                                {'321':dict(status='FT',home_ht=2,away_ht=0,home_ft=2,away_ft=1)}, pending)
        self.assertEqual(final['fixtures']['321']['outcomes'][FT]['win'], 1.)
        self.assertEqual(final['fixtures']['321']['forecast_sha256'], snap['sha256'])
        self.assertNotIn('settlement', record)
        cancelled = results_for_day(store, date(2026,11,9), now, {'321':{'status':'CANC'}})
        self.assertEqual(cancelled['fixtures']['321']['status'], 'void')

    def test_archive_price_points_exclude_future(self):
        snapshot = capture(assessment(), META, AT)
        valid = dict(observed_at=AT,provider_updated_at=AT,odds={'over':2.2},quote_executable=True,complete=False)
        future = dict(valid,observed_at=START,odds={'over':4.})
        evidence = quote_evidence(dict(kickoff=START,groups={'group|book':[valid,future]}), snapshot)
        self.assertEqual(len(evidence['groups']['group|book']), 1)
        self.assertEqual(evidence['groups']['group|book'][0]['prices']['over'], 2.2)

    def test_consolidation_is_idempotent_and_retains_archive_objects(self):
        class Storage:
            objects = {}
            def put_object(self, **kw):
                self.objects[kw['Key']] = kw['Body']
            def get_object(self, **kw):
                return {'Body':io.BytesIO(self.objects[kw['Key']])}
        storage = Storage()
        original = {'auditordata/prematch_2026-11-09.json':dict(sha256=sha(b'{}'),bytes=2)}
        write_manifest(storage, 'test', original)
        now = datetime(2026,11,10,0,1,tzinfo=ROME)
        self.assertEqual(consolidate(storage,'test',now),'consolidated_pending_verification')
        self.assertEqual(consolidate(storage,'test',now),'already_consolidated')
        index = json.loads(storage.objects['state/current.json'])['files']
        self.assertEqual(index[next(iter(original))], next(iter(original.values())))
        digest = index['data/arab_quote_v7_close_20261109.json']['sha256']
        payload = json.loads(storage.objects['state/objects/'+digest])
        self.assertEqual(payload['cutoff_utc'], '2026-11-09T23:00:00+00:00')
        self.assertEqual(payload['status'], 'pending_verification')

    def test_price_window_and_no_truncated_pages(self):
        now = datetime(2026,11,9,12,32,tzinfo=ROME)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/MARKER
            write_store(path,dict(status='complete',started_at=(now-timedelta(minutes=28)).isoformat(),
                                  completed_at=(now-timedelta(minutes=11)).isoformat()))
            self.assertTrue(price_window(tmp,now))
            self.assertFalse(price_window(tmp,now+timedelta(minutes=30)))
        class API:
            def get(self, name, params, use_cache=False):
                return {'paging':{'current':1,'total':2}, 'response':[{'fixture':321}]}
        self.assertIsNone(complete_price_pages(API(),321,lambda: False))
        self.assertIsNone(complete_price_pages(API(),321,lambda: True))


class TriadRevision(unittest.TestCase):
    role = 'recommended_alternative'
    candidate = GOAL['over35_ft']

    @staticmethod
    def priced(key, probability, odd, low, horizon):
        return dict(source_market_id=key, label=key, calibrated=probability, odd=odd,
                    ev=probability*odd-1, ev_low=low, tier='BLU', niche_id=None, horizon=horizon,
                    spec_kind=json.loads(key)['kind'], model_fair_odd=1/probability, supported=True,
                    fair=.40, quote={'quote_status': 'recent'}, features={})

    def setUp(self):
        original = self.priced(UNDER_ST, .45, 2.42, .01, 'ST')
        self.previous = commit_priced_slots({self.role: {**original, 'market_id': UNDER_ST,
                                                        'study_only': True}}, AT, {})
        self.records = {UNDER_ST: original, self.candidate: self.priced(self.candidate, .44, 2.70, .04, 'FT')}
        self.kickoff = datetime.fromisoformat(START)

    def revise(self, *, national=False, at=LATER, previous=None):
        return revise_priced_slots(self.records, PATTERNS, self.previous if previous is None else previous,
                                   datetime.fromisoformat(at), self.kickoff, national=national)

    def test_one_upgrade_retains_the_original_market_price_and_time(self):
        original = deepcopy(self.previous)
        updated = self.revise()
        self.assertEqual(self.previous, original)
        replacement = updated[self.role]
        self.assertEqual(replacement['market_id'], self.candidate)
        self.assertEqual(replacement['odd'], 2.70)
        self.assertEqual(datetime.fromisoformat(replacement['captured_at']), datetime.fromisoformat(LATER))
        self.assertFalse(replacement['study_only'])
        self.assertEqual(replacement['replaces'], original[self.role])
        self.records[HT] = self.priced(HT, .62, 2.75, .10, 'PT')
        self.assertEqual(self.revise(previous=updated), updated)

    def test_national_gain_and_prematch_cutoff(self):
        self.assertEqual(self.revise(national=True), self.previous)
        self.records[self.candidate]['ev_low'] = .05
        upgraded = self.revise(national=True, at='2026-11-09T22:45:00+01:00')
        self.assertEqual(upgraded[self.role]['market_id'], self.candidate)
        self.assertEqual(self.revise(at='2026-11-09T22:46:00+01:00'), self.previous)

    def test_candidate_requires_comparable_real_quotes_and_model_support(self):
        recent = self.records[self.candidate]
        for change in ({'quote': {'quote_status': 'cached_stable'}}, {'fair': None}, {'supported': False},
                       {'ev_low': .02}, {'ev': .01}):
            with self.subTest(change=change):
                self.records[self.candidate] = {**recent, **change}
                self.assertEqual(self.revise(), self.previous)
        self.records[self.candidate] = recent
        self.records[UNDER_ST]['ev_low'] = None
        self.assertEqual(self.revise(), self.previous)

    def test_primary_switch_must_keep_the_other_priced_slot(self):
        current = GOAL['over25_ft']
        self.records = {
            current: self.priced(current, .55, 1.98, .01, 'FT'),
            GG_FT: self.priced(GG_FT, .57, 2.15, .06, 'FT'),
            HT: self.priced(HT, .49, 2.15, .01, 'PT'),
        }
        previous = commit_priced_slots({
            'most_probable': {**self.records[current], 'market_id': current},
            self.role: {**self.records[HT], 'market_id': HT},
        }, AT, {})
        self.assertEqual(self.revise(previous=previous), previous)
        self.records[HT]['odd'] = 2.20
        upgraded = self.revise(previous=previous)
        self.assertEqual(upgraded['most_probable']['market_id'], GG_FT)
        self.assertEqual(upgraded[self.role], previous[self.role])


class TriadShadow(unittest.TestCase):
    def record(self, key, *, odd, probability, ev_low):
        spec = json.loads(key)
        return dict(source_market_id=key, label=key, spec_kind=spec['kind'], calibrated=probability,
                    odd=odd, ev=probability*odd-1, ev_low=ev_low, tier='BLU', horizon='FT', niche_id=None,
                    study_supported=True, model_fair_odd=1/probability, quote_state='observed',
                    quote={'quote_status':'recent'}, features={'margin_pct':5.}, v51=probability-.02)

    def variants(self, records, sources=None, *, legacy_locked=None):
        from decision_shadow import capture_v7

        published, _ = route(records, PATTERNS, study=True, locked=legacy_locked)
        saved = deepcopy(published)
        shadow = capture_v7(records, sources or {key:{} for key in records}, PATTERNS, published,
                            locked=False, allow_model_estimates=False)
        self.assertTrue(shadow['shadow_only'])
        self.assertEqual(published, saved)
        self.assertEqual(shadow['variants']['published'], shadow['variants']['without_lock'])
        return shadow['variants']

    def test_legacy_under_floor_respects_price_and_prudent_edge(self):
        for odd, ev_low, retained in ((1.74,.01,False),(1.75,-.01,False),(1.75,.01,True)):
            with self.subTest(odd=odd, ev_low=ev_low):
                # Replay an explicitly retained legacy choice. New weak studies
                # outside the role universe no longer populate the triad.
                result = self.variants({UNDER_ST:self.record(UNDER_ST, odd=odd, probability=.7, ev_low=ev_low)},
                                       legacy_locked={'most_probable':UNDER_ST})
                self.assertTrue(any(result['published'].values()))
                self.assertEqual(any(result['under_15_floor_175'].values()), retained)

    def test_recommended_market_and_price_are_compared_as_separate_hypotheses(self):
        for key, price, variant in ((HT,2.1,'recommended_185_260'),(GG_FT,2.3,'gg_ft_recommended')):
            with self.subTest(variant=variant):
                result = self.variants({key:self.record(key, odd=price, probability=.52, ev_low=.02)})
                baseline = result['published']['recommended_alternative']
                candidate = result[variant]['recommended_alternative']
                self.assertTrue(baseline is None or baseline.get('study_only'))
                self.assertEqual(candidate['market_id'], key)
                self.assertFalse(candidate['study_only'])
                self.assertEqual(candidate['v51'], .5)

    def test_flow_requires_positive_direction_agreement_margin_and_prudent_edge(self):
        movement = dict(delta_pct=-3., fair_delta_pp=1., persistence=.65, reversal=False)
        confirmed = dict(oci=25., selected_margin_pct=8., movement_confirmed=True, fair_direction_coherent=True,
                         paired_books=3, agreeing_books=2, selected_movement=movement)
        for source, ev_low, status, retained in (
                (confirmed,.01,'recent',True), ({**confirmed,'oci':24.9},.01,'recent',False),
                ({**confirmed,'selected_margin_pct':8.1},.01,'recent',False),
                ({**confirmed,'agreeing_books':1},.01,'recent',False),
                (confirmed,-.01,'recent',False), (confirmed,.01,'cached_stable',False)):
            with self.subTest(source=source, ev_low=ev_low, status=status):
                record = self.record(GG, odd=4., probability=.30, ev_low=ev_low)
                record['quote']['quote_status'] = status
                result = self.variants({GG:record}, {GG:source})
                self.assertEqual(any(result['goals_confirmed_flow_25'].values()), retained)


class Learning(unittest.TestCase):
    def test_nightly_reports_roi_stress_by_signal_and_intermediate_persistence(self):
        cutoff = datetime(2026, 11, 10, 0, 42, tzinfo=ROME)
        day = date(2026, 11, 9)
        at = '2026-11-09T20:00:00+01:00'
        profits = [8., 5., 4., 2., -1., -1.]
        persistence = [.5, 1., .75, 0., .3, None]
        samples = [dict(fixture_id=str(i), market=HIGH, date=str(day), kickoff=at,
                        observed_at='2026-11-09T22:00:00+01:00', outcome=int(profit > 0),
                        calibrated=.25, roi=-1., roles=['colpaccio', 'radar_sorprese'] if i == 0 else ['colpaccio'],
                        role_roi={'colpaccio': profit, 'radar_sorprese': 3.},
                        policy_exclusions=[], features={'persistence': value}, benchmark=False)
                   for i, (profit, value) in enumerate(zip(profits, persistence))]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_store(day_path(root, day), dict(version='arabsniper-v7.0', date=str(day),
                        counts={'settled': 6}, samples=[*samples, samples[0]]))
            report = run(root, cutoff)
            self.assertEqual(report, read_store(root/f'auditarchive/prematch_{day}_v7_learning.json'))
        signals = report['diagnostics']['signals']
        colpaccio = signals['colpaccio']
        self.assertEqual(colpaccio['roi'], sum(profits)/6)
        self.assertEqual(colpaccio['roi_without_three_largest_wins'], 0.)
        self.assertEqual(colpaccio['top_wins_removed'], 3)
        self.assertEqual(colpaccio['n_without_three_largest_wins'], 3)
        intermediate = colpaccio['persistence_intermediate']
        self.assertEqual((intermediate['n'], intermediate['top_wins_removed']), (3, 2))
        self.assertEqual(intermediate['roi_without_three_largest_wins'], -1.)
        radar = signals['radar_sorprese']
        self.assertEqual(radar['roi'], 3.)
        self.assertEqual(radar['persistence_intermediate']['n'], 1)
        self.assertIsNone(radar['roi_without_three_largest_wins'])

    def test_future_outcomes_cannot_enter_training_and_update_is_bounded(self):
        cutoff = datetime(2026,11,29,1,tzinfo=ROME)
        rows = []
        for offset in range(1,16):
            when = cutoff-timedelta(days=offset,hours=-12)
            for i in range(24):
                rows.append(dict(fixture_id=f'{offset}:{i}', market=FT, date=str(when.date()),
                    kickoff=when.isoformat(), observed_at=(when+timedelta(hours=2)).isoformat(),
                    outcome=1, raw=.50, corrected=.65, calibrated=.65, v51=.60, fair=.64,
                    variants={str(w):w for w in WEIGHTS}))
        future = dict(rows[0], fixture_id='future', observed_at=(cutoff+timedelta(minutes=1)).isoformat())
        self.assertEqual(len(deduplicated([*rows,rows[0],future],cutoff)),len(rows))
        report = fit(rows,cutoff,.65)
        self.assertEqual(report['weight'],.70)
        self.assertTrue(report['applied'])
        self.assertTrue(set(report['train_dates']).isdisjoint(report['holdout_dates']))
        self.assertEqual(fit(rows[:72],cutoff,.65)['reason'],'insufficient_disjoint_samples')
        blocked = [dict(r,fair=.99) for r in rows]
        self.assertFalse(fit(blocked,cutoff,.65)['applied'])

    def test_state_is_idempotent_and_cannot_apply_before_training(self):
        cutoff = datetime(2026,11,9,0,42,tzinfo=ROME)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            first=run(root,cutoff)
            saved=read_store(root/STATE)
            second=run(root,cutoff+timedelta(minutes=30))
            self.assertEqual(first,second)
            self.assertEqual(saved,read_store(root/STATE))
            self.assertEqual(active_weight(cutoff-timedelta(minutes=1),root),(BASE_WEIGHT,'baseline'))
            self.assertFalse(first['update']['improvement_demonstrated'])


if __name__ == '__main__':
    unittest.main()
