import json
import sys
import unittest
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

from v7_decision import (BOTH_GOALS, GG, GG_BOTH, GG_CARRY, GG_FT, GG_SH, GOAL,
                         NO_GOAL_FT, OVER_CARRY, RESULTS, UNDER15_FT, UNDER15_PT, UNDER25_FT,
                         UNDER35_FT, SIGNAL_ROLES, TRACK_PAIR_POLICY, _hard_safety_reasons,
                         _choice_reason, _origin_for_candidate, _studio_quality_allowed, _triad_certification,
                         capture, elect_two_track_slots, is_coherent_with_selected)
from decision_telemetry import _check_contracts, _count_by_match_state
from lateral_matrix import market_id, specification
from v7_learning import closed_track_pairs, validated_track_preferences
from v7_patterns import cell


def quote(event, odd, *, probability=.56, edge=2.0, rise=0.0, label=None,
          margin=4.0, oci=15.0, statistics=None):
    return market_id(json.loads(event)), {
        'odd': odd,
        'calibrated': probability,
        'statistics': probability if statistics is None else statistics,
        'fair': probability - edge / 100,
        'vs_market_pp': edge,
        'ev': probability * odd - 1,
        'supported': True,
        'quote': {'bookmaker_id': '4', 'provider_updated_at': '2026-12-08T07:55:00Z',
                  'quote_observed_at': '2026-12-08T07:56:00Z'},
        'features': {
            'margin_pct': margin,
            'oci': oci,
            'persistence': .2,
            'opening_delta_pct': rise,
            'net_delta_pct': rise,
            'delta_pct': rise,
            'without_peak_pct': 88.0,
        },
        'confirmation': {'label': label, 'opening_delta_pct': rise},
        'pattern_id': 'regression-fixture',
        'source_market_id': 'book-' + str(len(event)),
    }


def paths(field_verdict='APERTA_EQUILIBRATA', *, lambda_ft=2.70, lambda_pt=1.40,
          weaker=1.0, market_verdict='NEUTRA', neutral=True, favorite_odd=1.70,
          winner='1'):
    field = {
        'verdict': field_verdict,
        'lambda_ft': lambda_ft,
        'lambda_pt': lambda_pt,
        'weaker_side_lambda': weaker,
        'field_winner': winner,
        'symmetry_pt': .85,
        'accreditation': {'grade': 'FORTE', 'score': 90},
    }
    market = {
        'verdict': market_verdict,
        'neutral_stable': neutral,
        'favorite': {'side': winner, 'odd': favorite_odd},
        'captured_at': '2026-12-08T08:00:00Z',
        'kickoff': '2026-12-08T10:00:00Z',
        'accreditation': {'grade': 'NEUTRO' if market_verdict == 'NEUTRA' else 'FORTE', 'score': 0},
    }
    return {'field': field, 'market': market}


def selected(event_rows, *, field=None, market=None):
    records = dict(event_rows)
    context = paths() if field is None and market is None else {'field': field, 'market': market}
    rates = {'home_ht': .72, 'away_ht': .68, 'home_ft': 1.45, 'away_ft': 1.25}
    return elect_two_track_slots(records, rates, 1.70, context)


class TwoTrackTriadRegressionTests(unittest.TestCase):
    def test_field_reason_reaches_capture_from_real_statistics_first_snapshot_shape(self):
        from statistics_first import statistical_analysis
        from test_statistics_first import match
        from test_v7 import row as priced_row
        at, kickoff = '2026-12-08T08:00:00Z', '2026-12-08T15:00:00Z'
        fixture = match()
        fixture['fixture']['kickoff'] = kickoff
        assessment = statistical_analysis(fixture, at)
        self.assertNotIn('rows', assessment['profiles']['home'])
        self.assertEqual(len(assessment['inputs']['histories']['home']), 8)
        future = deepcopy(assessment['inputs']['histories']['home'][0])
        future.update(fixture_id='later', kickoff=kickoff, research_ft={'scored': 0, 'conceded': 0})
        assessment['inputs']['histories']['home'].append(future)
        row = priced_row(json.loads(GOAL['over25_ft']), odd=1.80)
        row.update(quote_observed_at=at, provider_updated_at=at)
        assessment['matrix'] = {'rows': [row]}
        def field(model):
            return capture(deepcopy(model), fixture['fixture'], at)['decision_paths']['field']
        path = field(assessment)
        self.assertEqual((path['verdict'], path['lambda_ft'], path['lambda_pt'], path['lambda_st']),
                         ('APERTA_EQUILIBRATA', 6., 2., 4.))
        self.assertEqual(path['accreditation']['sample_counts']['home'], {'ft': 8, 'pt': 4})
        self.assertEqual(path['accreditation']['grade'], 'FORTE')
        row.update(odd=2.90, delta_pct=35)
        self.assertEqual(field(assessment), path)
        assessment['inputs']['histories']['away'] = []
        self.assertIsNone(field(assessment).get('lambda_ft'))

    def test_viborg_sonderjyske_recommended_slot_uses_in_band_quote(self):
        rows = [
            quote(GOAL['over15_ht'], 2.20, probability=.48, edge=1.0),
            quote(GOAL['over35_ft'], 2.21, probability=.43, edge=1.5),
        ]
        context = paths(lambda_ft=3.33, lambda_pt=1.48)
        result = selected(rows, field=context['field'], market=context['market'])
        pick = result['recommended_alternative']
        self.assertIsNotNone(pick['key'])
        self.assertIn(pick['event'], (GOAL['over15_ht'], GOAL['over35_ft']))
        self.assertNotEqual(pick['reason'], 'Nessuna quota in fascia')

    def test_ofk_and_venezia_primary_slot_keeps_valid_quoted_candidates(self):
        fixtures = (
            [quote(RESULTS['1'], 1.90, probability=.50, edge=0.0),
             quote(RESULTS['x'], 3.40, probability=.28, edge=0.0),
             quote(RESULTS['2'], 4.30, probability=.22, edge=0.0),
             quote(GG_FT, 1.67, probability=.60, edge=1.0),
             quote(BOTH_GOALS, 1.67, probability=.58, edge=1.2),
             quote(GOAL['over25_ft'], 1.80, probability=.57, edge=1.5)],
            [quote(RESULTS['1'], 1.92, probability=.49, edge=0.0),
             quote(RESULTS['x'], 3.50, probability=.29, edge=0.0),
             quote(RESULTS['2'], 4.10, probability=.22, edge=0.0),
             quote(GG_FT, 1.75, probability=.59, edge=1.0),
             quote(BOTH_GOALS, 1.75, probability=.57, edge=1.2),
             quote(GOAL['over25_ft'], 1.80, probability=.56, edge=1.5)],
        )
        for rows, lambda_ft in zip(fixtures, (2.70, 2.69)):
            with self.subTest(lambda_ft=lambda_ft):
                context = paths(lambda_ft=lambda_ft, lambda_pt=1.35,
                                market_verdict='NEUTRA', neutral=True)
                pick = selected(rows, field=context['field'], market=context['market'])['most_probable']
                self.assertIsNotNone(pick['key'])
                self.assertIn(pick['event'], (GG_FT, BOTH_GOALS, GOAL['over25_ft']))
                self.assertIn(pick['origin'], ('PREVALENZA_CAMPO', 'STUDIO'))
                self.assertNotEqual(pick['reason'], 'Nessuna quota in fascia')

    def test_burgos_cadiz_rising_negative_1x_is_removed_when_alternative_exists(self):
        rising_one = quote(RESULTS['1'], 2.05, probability=.55, edge=-2.5, rise=6.8)
        rising_one[1]['first_odd'] = 1.92
        rows = [rising_one, quote(GG_FT, 1.67, probability=.65, edge=1.0)]
        context = paths(field_verdict='NEUTRA', lambda_ft=2.70, lambda_pt=1.25,
                        market_verdict='NEUTRA', neutral=False)
        pick = selected(rows, field=context['field'], market=context['market'])['most_probable']
        self.assertEqual(pick['event'], GG_FT)
        self.assertNotEqual(pick['event'], RESULTS['1'])

    def test_over35_requires_lambda_edge_and_confirmation_in_recommended(self):
        over35 = quote(GOAL['over35_ft'], 2.21, probability=.43, edge=1.0)
        over15 = quote(GOAL['over15_ht'], 2.20, probability=.48, edge=1.0)
        low_lambda = paths(lambda_ft=3.14, lambda_pt=1.45)
        pick = selected([over35, over15], field=low_lambda['field'], market=low_lambda['market'])['recommended_alternative']
        self.assertEqual(pick['event'], GOAL['over15_ht'])
        over35_only = quote(GOAL['over35_ft'], 2.21, probability=.43, edge=-.1)
        strong_field = paths(lambda_ft=3.33, lambda_pt=1.45)
        blocked = selected([over35_only], field=strong_field['field'], market=strong_field['market'])['recommended_alternative']
        self.assertEqual(blocked['reason'], 'Bloccato da paletti di sicurezza')

    def test_no_bet_reason_distinguishes_empty_band_from_safety_block(self):
        outside = [quote(GG_FT, 2.20, probability=.55, edge=2.0)]
        blocked = [quote(GOAL['over15_sh'], 1.80, probability=.55, edge=-.1)]
        no_band = selected(outside)['most_probable']
        safety = selected(blocked)['most_probable']
        self.assertEqual(no_band['reason'], 'Nessuna quota in fascia')
        self.assertEqual(safety['reason'], 'Bloccato da paletti di sicurezza')

    def test_intra_triad_sign_and_ah_half_win_conflicts(self):
        one_ah = market_id(specification('handicap', 'ft', 'home', -.5))
        away_ah = market_id(specification('handicap', 'ft', 'away', -.5))
        for superior, forbidden in (
            (RESULTS['1'], (RESULTS['2'], RESULTS['x'], away_ah)),
            (one_ah, (RESULTS['2'], RESULTS['x'], away_ah)),
            (RESULTS['2'], (RESULTS['1'], RESULTS['x'], one_ah)),
            (away_ah, (RESULTS['1'], RESULTS['x'], one_ah)),
            (RESULTS['x'], (RESULTS['1'], RESULTS['2'], one_ah, away_ah)),
        ):
            for candidate in forbidden:
                with self.subTest(superior=superior, candidate=candidate):
                    self.assertFalse(is_coherent_with_selected(candidate, [{'event': superior}]))
        self.assertTrue(is_coherent_with_selected(one_ah, [{'event': RESULTS['1']}]))

    def test_intra_triad_goal_direction_and_direct_opposites(self):
        under15_ft = market_id(specification('total', 'ft', 'under', 1.5))
        under05_pt = market_id(specification('total', 'ht', 'under', .5))
        under05_st = market_id(specification('total', 'sh', 'under', .5))
        no_goal_ft = market_id(specification('btts', 'ft', 'no'))
        no_goal_pt = market_id(specification('btts', 'ht', 'no'))
        over15_pt = market_id(specification('total', 'ht', 'over', 1.5))
        under15_pt = market_id(specification('total', 'ht', 'under', 1.5))
        over15_st = market_id(specification('total', 'sh', 'over', 1.5))
        under15_st = market_id(specification('total', 'sh', 'under', 1.5))

        for candidate in (GOAL['over25_ht'], GOAL['over25_ft'], GOAL['over35_ft'],
                          GOAL['over25_sh'], OVER_CARRY, GG_CARRY, GG_BOTH):
            with self.subTest(superior='under25_ft', candidate=candidate):
                self.assertFalse(is_coherent_with_selected(candidate, [UNDER25_FT]))
        self.assertTrue(is_coherent_with_selected(BOTH_GOALS, [UNDER25_FT]))

        high_goal_scenarios = (GOAL['over25_ft'], GOAL['over35_ft'], BOTH_GOALS,
                               OVER_CARRY, GG_CARRY, GG_BOTH)
        forbidden_under = (UNDER25_FT, under15_ft, under05_pt, under05_st, no_goal_ft)
        for superior in high_goal_scenarios:
            for candidate in forbidden_under:
                with self.subTest(superior=superior, candidate=candidate):
                    self.assertFalse(is_coherent_with_selected(candidate, [superior]))

        for superior in (GG_FT, GG):
            for candidate in (no_goal_ft, no_goal_pt, under15_ft):
                with self.subTest(superior=superior, candidate=candidate):
                    self.assertFalse(is_coherent_with_selected(candidate, [superior]))
        for candidate in (GG_FT, GG, GG_SH):
            self.assertFalse(is_coherent_with_selected(candidate, [no_goal_ft]))

        self.assertFalse(is_coherent_with_selected(under15_pt, [over15_pt]))
        self.assertFalse(is_coherent_with_selected(under15_st, [over15_st]))

    def test_selected_1_ft_blocks_2_ft_in_colpaccio(self):
        rows = [
            quote(RESULTS['1'], 1.90, probability=.58, edge=2.0),
            quote(GOAL['over15_ht'], 2.50, probability=.48, edge=1.5),
            quote(RESULTS['2'], 4.20, probability=.25, edge=0.0),
        ]
        context = paths(field_verdict='DOMINIO_FAVORITA', winner='1')
        result = selected(rows, field=context['field'], market=context['market'])
        self.assertEqual(result['most_probable']['event'], RESULTS['1'])
        self.assertEqual(result['recommended_alternative']['event'], GOAL['over15_ht'])
        self.assertIsNone(result['high_odds_shot']['key'])
        self.assertEqual(result['high_odds_shot']['reason'], 'Nessun mercato coerente')

    def test_under25_ft_leaves_over25_pt_and_over25_plus_slots_unfilled(self):
        rows = [
            quote(UNDER25_FT, 1.90, probability=.55, edge=1.5),
            quote(GOAL['over25_ft'], 2.20, probability=.45, edge=1.0),
            quote(GOAL['over35_ft'], 3.25, probability=.36, edge=1.0),
            quote(GOAL['over25_ht'], 5.00, probability=.24, edge=1.0),
        ]
        context = paths(field_verdict='GARA_CHIUSA', lambda_ft=3.33,
                        market_verdict='NEUTRA', neutral=True)
        result = selected(rows, field=context['field'], market=context['market'])
        self.assertEqual(result['most_probable']['event'], UNDER25_FT)
        for role in ('recommended_alternative', 'high_odds_shot'):
            with self.subTest(role=role):
                self.assertIsNone(result[role]['key'])
                self.assertEqual(result[role]['reason'], 'Nessun mercato coerente')

    def test_blooming_rise_never_gets_market_prevalence_and_is_removed_in_every_role(self):
        rising_one = quote(RESULTS['1'], 2.72, probability=.55, edge=1.0,
                           rise=11.5, margin=8.4)
        rising_one[1]['first_odd'] = 2.44
        active = paths(field_verdict='NEUTRA', lambda_ft=3.33,
                       market_verdict='RIALZO_CHIUSURA', neutral=False,
                       favorite_odd=1.90, winner='1')
        origin, _ = _origin_for_candidate('recommended_alternative', RESULTS['1'],
                                          rising_one[1], active['field'], active['market'])
        self.assertNotEqual(origin, 'PREVALENZA_MERCATO')
        blooming = selected([quote(UNDER35_FT, 1.75), rising_one,
                             quote(GG_BOTH, 9.40, edge=-3.6, margin=9.6)],
                            field=active['field'], market=active['market'])
        self.assertEqual(blooming['most_probable']['event'], UNDER35_FT)
        self.assertEqual(blooming['recommended_alternative']['reason'], 'Bloccato da rialzo quota')
        self.assertEqual(blooming['high_odds_shot']['reason'], 'Nessun mercato coerente')

        rows = [
            quote(RESULTS['1'], 1.90, probability=.55, edge=1.0, rise=11.5, margin=8.4),
            quote(GG_FT, 1.67, probability=.60, edge=1.0),
            quote(GOAL['over35_ft'], 2.21, probability=.43, edge=1.5, rise=11.5),
            quote(GOAL['over15_ht'], 2.20, probability=.48, edge=1.0),
            quote(RESULTS['2'], 4.20, probability=.25, edge=1.0, rise=6.8),
            quote(GOAL['over25_ht'], 5.00, probability=.24, edge=1.0),
        ]
        context = paths(field_verdict='APERTA_EQUILIBRATA', lambda_ft=3.33,
                        market_verdict='CONFERMA_GOL', neutral=False,
                        favorite_odd=1.90, winner='1')
        result = selected(rows, field=context['field'], market=context['market'])
        self.assertEqual(result['most_probable']['event'], GG_FT)
        self.assertEqual(result['recommended_alternative']['event'], GOAL['over15_ht'])
        self.assertEqual(result['high_odds_shot']['event'], GOAL['over25_ht'])
        self.assertTrue(all(pick['row']['features']['delta_pct'] < 4 for pick in result.values()))
        for role, odd in zip(SIGNAL_ROLES, (1.80, 2.72, 4.20)):
            for name in ('delta_pct', 'opening_delta_pct'):
                with self.subTest(role=role, movement=name):
                    one = quote(RESULTS['1'], odd)
                    one[1][name] = 4.0
                    pick = selected([one], field=active['field'], market=active['market'])[role]
                    self.assertEqual(pick['reason'], 'Bloccato da rialzo quota')

    def test_under35_blocks_high_rhythm_markets_and_reverse_high_scenarios_block_unders(self):
        under35_conflicts = (GOAL['over35_ft'], GG_BOTH, GOAL['over25_ht'], GOAL['over25_sh'])
        for candidate in under35_conflicts:
            with self.subTest(superior='under35', candidate=candidate):
                self.assertFalse(is_coherent_with_selected(candidate, [UNDER35_FT]))
        for superior in (GOAL['over35_ft'], GG_BOTH):
            for candidate in (UNDER35_FT, UNDER25_FT, UNDER15_FT, NO_GOAL_FT):
                with self.subTest(superior=superior, candidate=candidate):
                    self.assertFalse(is_coherent_with_selected(candidate, [superior]))
        rows = [
            quote(UNDER35_FT, 1.90, probability=.55, edge=1.5),
            quote(GOAL['over35_ft'], 2.20, probability=.43, edge=1.0),
            quote(GOAL['over25_ht'], 5.00, probability=.24, edge=1.0),
            quote(GOAL['over25_sh'], 5.00, probability=.24, edge=1.0),
            quote(GG_BOTH, 5.00, probability=.24, edge=1.0),
        ]
        context = paths(field_verdict='GARA_CHIUSA', lambda_ft=3.33,
                        market_verdict='NEUTRA', neutral=True)
        result = selected(rows, field=context['field'], market=context['market'])
        self.assertEqual(result['most_probable']['event'], UNDER35_FT)
        for role in ('recommended_alternative', 'high_odds_shot'):
            with self.subTest(role=role):
                self.assertIsNone(result[role]['key'])
                self.assertEqual(result[role]['reason'], 'Nessun mercato coerente')

    def test_superfavorite_blocks_all_gg_periods_and_gg_combinations(self):
        rows = [
            quote(GG_FT, 1.67, probability=.60, edge=1.0),
            quote(GG_SH, 2.20, probability=.45, edge=1.0),
            quote(GG, 4.00, probability=.25, edge=1.0),
            quote(GG_BOTH, 4.50, probability=.24, edge=1.0),
            quote(GG_CARRY, 4.50, probability=.24, edge=1.0),
        ]
        context = paths(lambda_ft=4.31, weaker=1.10, favorite_odd=1.14,
                        market_verdict='NEUTRA', neutral=True)
        result = selected(rows, field=context['field'], market=context['market'])
        for role in ('most_probable', 'recommended_alternative', 'high_odds_shot'):
            with self.subTest(role=role):
                self.assertIsNone(result[role]['key'])
                self.assertEqual(result[role]['reason'], 'Bloccato da paletti di sicurezza')
        for role in SIGNAL_ROLES:
            for event in (GG, GG_FT, GG_SH, GG_BOTH, GG_CARRY):
                with self.subTest(role=role, event=event):
                    market = {**context['market'], 'favorite': {'odd': 1.35},
                              'verdict': 'SOVRAPREZZO_CONTRARIAN'}
                    self.assertIn('gg_favorita_quota_fino_a_1_35', _hard_safety_reasons(
                        role, event, quote(event, 4.20, oci=-60)[1], context['field'], market))
        # A complete current 1X2 book may supply the favorite when the classified selection is partial.
        partial = paths(lambda_ft=4.31, weaker=1.10, favorite_odd=1.85)
        self.assertIsNone(elect_two_track_slots(dict(rows), {}, 1.14, partial)['most_probable']['key'])

    def test_studio_requires_nonnegative_edge_low_margin_and_non_second_half_market(self):
        neutral = paths(field_verdict='NEUTRA', market_verdict='NEUTRA', neutral=True)
        cases = (
            (quote(GOAL['over15_ht'], 2.20, edge=-3.6), 'recommended_alternative'),
            (quote(GOAL['over15_ht'], 2.20, edge=1.0, margin=8.01), 'recommended_alternative'),
            (quote(GG_BOTH, 9.40, edge=-3.6, margin=9.6), 'high_odds_shot'),
            (quote(GG_SH, 2.20, edge=1.0), 'recommended_alternative'),
        )
        for row, role in cases:
            with self.subTest(event=row[0], role=role, edge=row[1]['vs_market_pp'],
                              margin=row[1]['features']['margin_pct']):
                result = selected([row], field=neutral['field'], market=neutral['market'])
                pick = result[role]
                self.assertIsNone(pick['key'])
                self.assertEqual(pick['reason'],
                                 'Nessun candidato Studio conforme ai paletti di qualità')

        self.assertFalse(_studio_quality_allowed(GG_SH, quote(GG_SH, 2.2)[1]))
        self.assertFalse(_studio_quality_allowed(GOAL['over15_sh'], quote(GOAL['over15_sh'], 2.2)[1]))
        self.assertFalse(_studio_quality_allowed(GOAL['over25_sh'], quote(GOAL['over25_sh'], 5.0)[1]))

        active = paths(field_verdict='NEUTRA', market_verdict='CONFERMA_GOL', neutral=False)
        market_backed_st = selected([quote(GOAL['over25_sh'], 5.0, edge=1.0)],
                                    field=active['field'], market=active['market'])['high_odds_shot']
        self.assertEqual(market_backed_st['event'], GOAL['over25_sh'])
        self.assertEqual(market_backed_st['origin'], 'PREVALENZA_MERCATO')

    def test_second_half_convergence_requires_both_tracks_on_the_quoted_line(self):
        context = paths(market_verdict='CONFERMA_GOL', neutral=False)
        context['field']['lambda_st'] = 1.65
        for event, odd, role in ((GG_SH, 2.30, 'recommended_alternative'),
                                 (GOAL['over15_sh'], 1.86, 'most_probable'),
                                 (GOAL['over25_sh'], 4.20, 'high_odds_shot')):
            with self.subTest(event=event):
                key, row = quote(event, odd, statistics=.55)
                row['history_support'] = {'periods': {'ft':'supported', 'ht':'supported', 'sh':'supported'}}
                def elect(record, ctx=context):
                    return selected([(key, record)], **ctx)[role]
                result = elect(row)
                self.assertEqual(result['origin'], 'CONVERGENZA_AB')
                self.assertEqual(result['decision']['reason'], 'convergenza_sulla_linea_secondo_tempo')
                for changed in ({'statistics': None}, {'statistics': 1/odd-.01},
                                {'history_support': {'periods': {'ft':'supported', 'sh':'limited'}}},
                                {'supported': False}, {'features': {**row['features'], 'oci': None}},
                                {'features': {**row['features'], 'delta_pct': 1.0}}):
                    self.assertNotEqual(elect({**row, **changed})['origin'], 'CONVERGENZA_AB')
                self.assertNotEqual(elect(row, {**context, 'field': {**context['field'], 'lambda_st': None}})['origin'],
                                    'CONVERGENZA_AB')
                self.assertIsNone(elect({**row, 'vs_market_pp': -.1, 'fair': row['calibrated']+.001})['key'])
                self.assertIsNone(elect({**row, 'features': {**row['features'], 'delta_pct': 4.0}})['key'])

    def test_rising_filter_allows_only_explicit_oci_contrarian_gg_pt_niche(self):
        niche = quote(GG, 4.20, probability=.25, edge=1.0, rise=6.0, oci=-50.1)
        context = paths(field_verdict='NEUTRA', market_verdict='SOVRAPREZZO_CONTRARIAN',
                        neutral=False, favorite_odd=1.70)
        result = selected([niche], field=context['field'], market=context['market'])
        pick = result['high_odds_shot']
        self.assertEqual(pick['event'], GG)
        self.assertNotEqual(pick['origin'], 'PREVALENZA_MERCATO')

        not_niche = quote(GG, 4.20, probability=.25, edge=1.0, rise=6.0, oci=-49.9)
        blocked = selected([not_niche], field=context['field'], market=context['market'])['high_odds_shot']
        self.assertIsNone(blocked['key'])
        self.assertEqual(blocked['reason'], 'Bloccato da rialzo quota')
        niche[1]['features']['oci_state'] = 'historical'
        self.assertIsNone(selected([niche], field=context['field'], market=context['market'])['high_odds_shot']['key'])

    def test_whole_slip_must_share_a_winning_score_including_half_time(self):
        half_under = market_id(specification('total', 'ht', 'under', 1.5))
        for first, second in ((half_under, GG), (GG, half_under)):
            self.assertFalse(is_coherent_with_selected(json.loads(second), [first]))
        for last, first, second in ((RESULTS['1'], UNDER25_FT, GG_FT),
                                    (GG_FT, RESULTS['1'], UNDER25_FT),
                                    (UNDER25_FT, GG_FT, RESULTS['1'])):
            self.assertTrue(is_coherent_with_selected(last, [first]))
            self.assertTrue(is_coherent_with_selected(last, [second]))
            self.assertFalse(is_coherent_with_selected(last, [first, second]))
        self.assertTrue(is_coherent_with_selected(RESULTS['x'], [UNDER25_FT, GG_FT]))

    def test_strong_market_keeps_a_distinct_in_line_companion(self):
        context = paths('DOMINIO_FAVORITA', market_verdict='RIALZO_CHIUSURA', neutral=False)
        rows = [quote(RESULTS['1'], 1.90), quote(UNDER25_FT, 2.30),
                quote(GOAL['over25_ft'], 2.40, edge=5), quote(GOAL['over25_ht'], 5.0)]
        picks = elect_two_track_slots(dict(rows), {}, 1.90, context)
        self.assertEqual(picks['most_probable']['event'], RESULTS['1'])
        self.assertEqual(picks['recommended_alternative']['event'], UNDER25_FT)
        self.assertEqual(picks['high_odds_shot']['reason'], 'Nessun mercato coerente')
        self.assertEqual(elect_two_track_slots(dict(rows[:1]), {}, 1.90, context)
                         ['recommended_alternative']['reason'], 'Mercato già proposto')

    def test_benevento_padova_goal_closure_allows_the_documented_away_price(self):
        context = paths('GARA_CHIUSA', lambda_ft=2.142857, lambda_pt=1.166667,
                        market_verdict='RIALZO_CHIUSURA', neutral=False, favorite_odd=1.55)
        context['field']['field_winner'] = '2'
        context['market']['favorite']['delta_pct'] = 100 * (1.55 / 1.48 - 1)
        rows = dict([quote(UNDER25_FT, 2.08, probability=.47778071, edge=2.5149, margin=6.2165),
                     quote(RESULTS['1'], 1.55, rise=4.72973, edge=-2.1316),
                     quote(RESULTS['2'], 6.42, probability=.17530238, edge=2.9666, margin=6.9534,
                           rise=100 * (6.42 / 6.61 - 1)),
                     quote(GG, 5.0, probability=.17871896, edge=-1.0908),
                     quote(GOAL['over15_ht'], 2.75, rise=7.8431),
                     quote(GOAL['over25_ft'], 1.85, rise=6.3218)])
        rows[RESULTS['2']]['confirmation'].update(direction='down', value_qualified=True)
        picks = elect_two_track_slots(rows, {}, 1.55, context)
        self.assertEqual((picks['most_probable']['event'], picks['most_probable']['origin']),
                         (UNDER25_FT, 'PREVALENZA_MERCATO'))
        self.assertIsNone(picks['recommended_alternative']['event'])
        shot = picks['high_odds_shot']
        self.assertEqual((shot['event'], shot['origin']), (RESULTS['2'], 'STUDIO'))
        self.assertEqual(shot['decision']['reason'], 'calo_esito_documentato_in_gara_chiusa')

    def test_amarante_price_needs_evidence_on_the_ft_total(self):
        # The screenshot documents the two prices and probabilities, not the Under trajectory.
        # Test each possible trajectory against the same quoted contract, without using the result.
        ctx = paths('NEUTRA', lambda_ft=2.59, market_verdict='RIALZO_CHIUSURA',
                    neutral=False, favorite_odd=1.96)
        home = quote(RESULTS['1'], 1.96, probability=.50, edge=1.3, margin=4.9, rise=-2.0)
        halfrise = quote(GOAL['over15_ht'], 2.80, rise=5.0)
        def election(under_move, over_move, probability=.521):
            return selected([home, halfrise,
                             quote(UNDER25_FT, 1.85, probability=probability, edge=.8,
                                   margin=5.3, rise=under_move),
                             quote(GOAL['over25_ft'], 1.99, rise=over_move)], **ctx)
        for under_move, over_move in ((0., 0.), (None, 0.), (.5, 5.)):
            with self.subTest(under=under_move, over=over_move):
                picks = election(under_move, over_move)
                self.assertEqual(picks['most_probable']['event'], RESULTS['1'])
                self.assertNotIn(UNDER25_FT, [pick['event'] for pick in picks.values()])
        for under_move, over_move, reason in ((-1., 0., 'calo_under25_ft'),
                                               (0., 5., 'rialzo_over25_ft')):
            with self.subTest(reason=reason):
                under = next(p for p in election(under_move, over_move).values() if p['event'] == UNDER25_FT)
                self.assertEqual(under['origin'], 'PREVALENZA_MERCATO')
                self.assertEqual(under['decision']['under25_evidence'], reason)
                self.assertIn('2,5 FT', _choice_reason(under['origin'], **ctx, decision=under['decision']))
        valuable = election(0., 0., probability=.56)['recommended_alternative']
        self.assertEqual((valuable['event'], valuable['origin']), (UNDER25_FT, 'STUDIO'))
        self.assertEqual(valuable['decision']['reason'], 'chiusura_non_confermata_sulla_linea_ft')

    def test_replaced_or_unpriced_opposite_cannot_accredit_the_under(self):
        ctx = paths('GARA_CHIUSA', market_verdict='RIALZO_CHIUSURA', neutral=False)
        under = quote(UNDER25_FT, 1.85, probability=.52, edge=1.5)
        key, opposite = quote(GOAL['over25_ft'], 1.99, rise=6.)
        for unusable in ({**opposite, 'odd': None}, {**opposite, 'price_replaced_by': 'other'},
                         {**opposite, 'confirmation': {'opening_delta_pct': 6., 'value_qualified': True}}):
            with self.subTest(odd=unusable['odd'], replaced=unusable.get('price_replaced_by')):
                pick = selected([under, (key, unusable)], **ctx)['most_probable']
                self.assertIsNone(pick['key'])

    def test_closed_under_needs_a_current_quote_even_with_positive_ev(self):
        ctx = paths('GARA_CHIUSA', market_verdict='RIALZO_CHIUSURA', neutral=False)
        key, under = quote(UNDER25_FT, 2.05, probability=.52, statistics=.49, rise=-2.)
        over = quote(GOAL['over25_ft'], 2.05, rise=15.82)
        fallback = quote(UNDER15_PT, 1.50, probability=.71)
        expired_fallback = (fallback[0], {**fallback[1], 'quote': None})
        for observed_quote in (
            None,
            {**under['quote'], 'bookmaker_id': '8', 'provider_updated_at': '2026-12-06T19:00:00Z'},
            {**under['quote'], 'provider_updated_at': '2026-12-08T06:59:59Z'},
            {**under['quote'], 'quote_observed_at': '2026-12-08T08:00:01Z'},
        ):
            with self.subTest(quote=observed_quote):
                result = selected([(key, {**under, 'quote': observed_quote}), over, expired_fallback], **ctx)
                self.assertIsNone(result['most_probable']['event'])
                self.assertEqual(result['most_probable']['reason'], 'Quota di chiusura da aggiornare')
        result = selected([(key, {**under, 'quote': None}), over, fallback], **ctx)
        self.assertEqual(result['most_probable']['event'], UNDER15_PT)

    def test_opposite_closure_proof_needs_the_same_book_and_update(self):
        ctx = paths('GARA_CHIUSA', market_verdict='RIALZO_CHIUSURA', neutral=False)
        under = quote(UNDER25_FT, 2.05, statistics=.51)
        key, over = quote(GOAL['over25_ft'], 2.05, rise=6.)
        for different in ({'bookmaker_id': '8'}, {'provider_updated_at': '2026-12-08T07:54:00Z'}):
            with self.subTest(different=different):
                separate = {**over, 'quote': {**over['quote'], **different}}
                result = selected([under, (key, separate)], **ctx)['most_probable']
                self.assertEqual(result['event'], UNDER25_FT)
                self.assertEqual(result['origin'], 'STUDIO')
        aligned = selected([under, (key, over)], **ctx)['most_probable']
        self.assertEqual((aligned['event'], aligned['origin']), (UNDER25_FT, 'CONVERGENZA_AB'))
        self.assertEqual(aligned['decision']['under25_evidence'], 'rialzo_over25_ft')
        under_key, under_row = under
        without_field_value = selected([(under_key, {**under_row, 'statistics': .47}), (key, over)],
                                       **ctx)['most_probable']
        self.assertEqual(without_field_value['origin'], 'PREVALENZA_MERCATO')

    def test_first_half_study_needs_its_own_price_statistics_and_current_oci(self):
        ctx = paths('NEUTRA', market_verdict='RIALZO_CHIUSURA', neutral=False)
        for event, price, role in ((GG, 5., 'high_odds_shot'), (GOAL['over15_ht'], 2.75, 'recommended_alternative')):
            with self.subTest(event=event):
                key, row = quote(event, price, statistics=1/price+.02, rise=-3.)
                row['features']['oci_state'] = 'current'
                def elect(item, extra=()):
                    return selected([(key, item), *extra], **ctx)[role]
                study = elect(row)
                self.assertEqual((study['event'], study['origin']), (key, 'STUDIO'))
                self.assertEqual(study['decision']['reason'], 'calo_primo_tempo_documentato')
                self.assertIn('primo tempo', _choice_reason('STUDIO', **ctx, decision=study['decision']))
                for changed in ({'statistics': 1/price}, {'statistics': None}, {'supported': False},
                                {'opposite_conflict_flag': True},
                                {'quote': {**row['quote'], 'provider_updated_at': '2026-12-08T06:59:59Z'}},
                                {'confirmation': {'opening_delta_pct': None}},
                                {'features': {**row['features'], 'delta_pct': .1}},
                                {'features': {**row['features'], 'oci_state': 'historical'}},
                                {'features': {**row['features'], 'oci': 50.}},
                                {'features': {**row['features'], 'margin_pct': 8.01}},
                                {'vs_market_pp': -.01}):
                    self.assertIsNone(elect({**row, **changed})['key'], changed)
                if event == GG:
                    self.assertIsNone(elect(row, [quote(GOAL['over15_ht'], 2.75, rise=5.)])['key'])
                    opposite_key, opposite = quote(GOAL['over15_ht'], 2.75, rise=5.)
                    opposite['quote']['provider_updated_at'] = '2026-12-08T06:59:59Z'
                    self.assertEqual(elect(row, [(opposite_key, opposite)])['key'], GG)

    def test_documented_gg_pt_still_needs_one_joint_winning_score(self):
        ctx = paths('GARA_CHIUSA', market_verdict='RIALZO_CHIUSURA', neutral=False)
        gg = quote(GG, 5., statistics=.25, rise=-3.)
        gg[1]['features']['oci_state'] = 'current'
        picks = selected([quote(UNDER25_FT, 1.80, probability=.58, rise=-3.),
                          quote(RESULTS['1'], 2.20, rise=-2.), gg], **ctx)
        self.assertEqual(picks['most_probable']['event'], UNDER25_FT)
        self.assertEqual(picks['recommended_alternative']['event'], RESULTS['1'])
        self.assertEqual(picks['high_odds_shot']['reason'], 'Nessun mercato coerente')

    def test_closed_game_needs_its_own_result_evidence_in_both_orientations(self):
        for favorite, opponent in [('1', '2'), ('2', '1')]:
            for verdict, drift, direction, qualified, expected in (
                    ('RIALZO_CHIUSURA', 4.0, 'down', True, True),
                    ('RIALZO_CHIUSURA', 3.99, 'down', True, False),
                    ('RIALZO_CHIUSURA', -5.0, 'down', True, False),
                    ('RIALZO_CHIUSURA', None, 'down', True, False),
                    ('RIALZO_CHIUSURA', 5.0, 'stable', True, False),
                    ('RIALZO_CHIUSURA', 5.0, 'down', False, False),
                    ('DOMINIO_SENSO_UNICO', 5.0, 'down', True, False)):
                with self.subTest(favorite=favorite, verdict=verdict, drift=drift,
                                  direction=direction, qualified=qualified):
                    context = paths('GARA_CHIUSA', market_verdict=verdict, neutral=False,
                                    winner=favorite, favorite_odd=1.55)
                    context['market']['favorite']['delta_pct'] = drift
                    key, row = quote(RESULTS[opponent], 6.42, probability=.18)
                    row['confirmation'].update(direction=direction, value_qualified=qualified)
                    picks = elect_two_track_slots({key: row}, {}, 1.55, context)
                    self.assertEqual(picks['high_odds_shot']['event'], key if expected else None)

    def test_medium_divergence_uses_only_the_validated_paired_path(self):
        context = paths('DOMINIO_FAVORITA', market_verdict='CONFERMA_GOL', neutral=False)
        context['market']['accreditation']['grade'] = 'MEDIO'
        rows = dict([quote(RESULTS['1'], 1.80, statistics=.64), quote(GG_FT, 1.75)])
        def primary(preferences=None):
            return elect_two_track_slots(rows, {}, 1.75, context, preferences=preferences)['most_probable']
        baseline = primary()
        self.assertEqual(baseline['origin'], 'PREVALENZA_MERCATO')
        self.assertEqual(baseline['track_pair']['campo'], {'market_id': RESULTS['1'], 'odd': 1.80})
        self.assertEqual(baseline['track_pair']['mercato'], {'market_id': GG_FT, 'odd': 1.75})
        group = baseline['track_pair']['group']
        known = {group: {'winner': 'campo', 'validation_n': 80}}
        self.assertEqual((primary(known)['event'], primary(known)['origin']), (RESULTS['1'], 'PREVALENZA_CAMPO'))
        context['market']['accreditation']['grade'] = 'FORTE'
        self.assertEqual(primary(known)['event'], GG_FT)
        self.assertIsNone(primary(known)['track_pair'])

    def test_field_order_uses_independent_statistical_probability(self):
        rows = [quote(GG_FT, 1.70, probability=.55, edge=1.0, statistics=.66),
                quote(GOAL['over25_ft'], 1.75, probability=.62, edge=5.0, statistics=.54)]
        pick = selected(rows)['most_probable']
        self.assertEqual((pick['origin'], pick['event']), ('PREVALENZA_CAMPO', GG_FT))

    def test_certified_premium_is_retained_and_precedes_other_convergence(self):
        source = dict(bookmaker_id=1, odd=4., selected_margin_pct=5., selected_market_fair_pct=100/(4*1.05))
        row = dict(odd=4., statistics=.35, fair=.24, ev=.10, vs_market_pp=2.,
                   features=dict(margin_pct=5., without_peak_pct=88., bookmakers_count=2,
                                 oci_state='neutral', oci=0, persistence=.5, paired_books=2, reversal=False))
        history = cell(25, 10, 100.)
        def grade():
            return _triad_certification(row, source, history, 'CONVERGENZA_AB', {'decision_basis': 'CONVERGENZA'})['tier']
        self.assertEqual(grade(), 'PLATINUM')
        row['features']['reversal'] = True
        self.assertEqual(grade(), 'GOLD')
        row['ev'] = -.0001
        self.assertEqual(grade(), 'BLU')
        context = paths('APERTA_EQUILIBRATA', market_verdict='CONFERMA_GOL', neutral=False)
        records = dict([quote(GG_FT, 1.85, probability=.60, edge=3),
                        quote(GOAL['over25_ft'], 1.80, probability=.58, edge=1)])
        def evidence(key, event, record, origin, decision):
            return {'tier': 'PLATINUM' if event == GOAL['over25_ft'] else 'BLU'}
        pick = elect_two_track_slots(records, {}, 1.85, context, certify_candidate=evidence)['most_probable']
        self.assertEqual((pick['origin'], pick['event'], pick['proof']['tier']),
                         ('CONVERGENZA_AB', GOAL['over25_ft'], 'PLATINUM'))

    def test_archive_requires_two_verified_executable_prices_and_sealed_decision(self):
        role = 'most_probable'
        logged = '2026-12-01T10:00:00Z'
        group = role + '|DOMINIO_FAVORITA|CONFERMA_GOL'
        pair = dict(policy=TRACK_PAIR_POLICY, group=group, campo={'market_id': RESULTS['1'], 'odd': 2.05},
                    mercato={'market_id': GG_FT, 'odd': 1.80})
        explanation = dict(role=role, field_verdict='DOMINIO_FAVORITA', market_verdict='CONFERMA_GOL', track_pair=pair)
        fixture = dict(captured_at=logged, kickoff='2026-12-01T12:00:00Z', observed_at='2026-12-01T15:00:00Z',
                       status='settled', forecast_sha256='a'*64, outcomes={RESULTS['1']: dict(win=1, loss=0),
                       GG_FT: dict(win=0, loss=1)}, measurement={'markets': {arm['market_id']: {
                           'odd': arm['odd'], 'quote_usable': True} for arm in (pair['campo'], pair['mercato'])}},
                       triad={role: dict(captured_at=logged, forecast_sha256='a'*64, choice_explanation=explanation)})
        def settle(data):
            return list(closed_track_pairs({'date': '2026-12-01', 'fixtures': {'32': data}},
                                           datetime(2026, 12, 2, tzinfo=timezone.utc)))
        self.assertEqual(len(settle(fixture)), 1)
        self.assertAlmostEqual(settle(fixture)[0]['campo'], 1.05)
        self.assertEqual(settle(fixture)[0]['mercato'], -1)
        for target, key, value in ((('triad', role), 'forecast_sha256', 'other'),
                                   (('measurement', 'markets', GG_FT), 'odd', 1.79),
                                   (('measurement', 'markets', RESULTS['1']), 'quote_usable', False),
                                   (('outcomes', GG_FT), 'win', .5),
                                   ((), 'observed_at', '2026-12-03T10:00:00Z'),
                                   ((), 'kickoff_conflict', True)):
            copy = deepcopy(fixture)
            parent = copy
            for part in target:
                parent = parent[part]
            parent[key] = value
            self.assertFalse(settle(copy))

    def test_learning_requires_positive_paired_returns_on_later_independent_days(self):
        start = datetime(2026, 11, 1, 21, tzinfo=timezone.utc)
        rows = [dict(fid=f'{day}-{game}', group='group', date=(start + timedelta(days=day)).date().isoformat(),
                     observed=start + timedelta(days=day), campo=.25, mercato=-.1)
                for day in range(13) for game in range(13 if day < 8 else 16)]
        result = validated_track_preferences(rows + rows, set())['group']
        self.assertEqual((result['winner'], result['train_n'], result['validation_n']), ('campo', 104, 80))
        self.assertEqual(validated_track_preferences(rows, {rows[-1]['fid']}), {})
        self.assertEqual(validated_track_preferences([{**r, 'campo': -.2} if r['date'] >= '2026-11-09'
                                                      else r for r in rows], set()), {})
        for r in rows[:13]:
            r['observed'] = start + timedelta(days=12)
        self.assertEqual(validated_track_preferences(rows, set()), {})

    def test_telemetry_measures_actual_contracts_and_missing_slips(self):
        counts = Counter()
        def audit(*events):
            _check_contracts([{'tier': 'BLU', 'market_id': event} if event else {'tier': 'NO_BET'}
                              for event in events], counts)
        audit(RESULTS['1'], RESULTS['2'], None)
        audit(UNDER25_FT, GOAL['over25_ht'], None)
        audit(UNDER35_FT, GG_BOTH, None)
        audit(GG_FT, UNDER25_FT, RESULTS['1'])
        audit(GG_FT, UNDER25_FT, RESULTS['x'])
        audit(None)
        self.assertEqual((counts['checked'], counts['unchecked'], counts['no_joint_win']), (5, 1, 4))
        self.assertEqual((counts['opposite_1_2'], counts['under25_high'], counts['under35_four']), (1, 1, 1))

    def test_started_incompatible_photos_are_separate_from_current_prematch_offers(self):
        at = datetime(2026, 12, 8, 8, tzinfo=timezone.utc)
        counts = Counter()
        def count(kickoff, events, policy, status):
            match = {'fixture': {'kickoff': kickoff, 'status_short': status}, 'multimarket': {'matrix': {'v7': {
                'decision_paths': {'election_policy': policy, 'field': {'lambda_ft': 2.7}}}}}}
            picks = [{'tier': 'BLU', 'market_id': event} if event else {'tier': 'NO_BET'} for event in events]
            _count_by_match_state(match, picks, at, counts)
        count('2026-12-08T03:00:00Z', (UNDER35_FT, GG_BOTH, None), 'legacy', 'FT')
        count('2026-12-10T12:00:00Z', (GG_FT, RESULTS['1'], None), TRACK_PAIR_POLICY, 'NS')
        count('2026-12-10T17:00:00Z', (), None, 'PST')
        self.assertEqual((counts['checked'], counts['no_joint_win'], counts['started_no_joint_win']), (2,1,1))
        self.assertEqual((counts['prematch_checked'], counts['prematch_no_joint_win'],
                          counts['prematch_old_policy'], counts['prematch_field_measured']), (1,0,0,1))
        self.assertEqual((counts['unchecked'], counts['other_no_triad']), (1,1))


if __name__ == '__main__':
    unittest.main()
