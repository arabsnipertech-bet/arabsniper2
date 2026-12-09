from copy import deepcopy
import json
import unittest

from test_gold_triad_reserves import with_market
from test_v7_shortlist import CAPTURED, KICKOFF, publication, seal
from v7_decision import GG, GG_FT, GOAL, RESULTS, UNDER15_PT, UNDER25_FT, capture
from v7_triad import MARKET_FIRST_POLICY, elect_market_first, market_first_active


def offer(record, event, odd, p, *, before=None, stats=None):
    with_market(record, event, odd, p, before=before, stats=stats)
    matrix = record['multimarket']['matrix']
    source = matrix['rows'][-1]
    source['audit_partitions'] = matrix['v7']['measurement']['markets'][event]['partitions']
    return matrix['v7']['markets'][event], source


def choose(record, *, at=CAPTURED, field=None):
    matrix = record['multimarket']['matrix']
    return elect_market_first(matrix['v7']['markets'], {row['id']: row for row in matrix['rows']}, 1.65,
                            {'field': field or {}, 'market': {}}, as_of=at, kickoff=KICKOFF,
                            certify_candidate=lambda *args: {'tier': 'BLU'})


class MarketFirstTriad(unittest.TestCase):
    def test_selects_all_three_jointly_without_using_the_under(self):
        record = publication(markets=())
        offer(record, GOAL['over15_ht'], 2.0, .60, before=2.15)
        offer(record, GOAL['over25_ft'], 1.70, .67, before=1.82)
        offer(record, GOAL['over25_ht'], 4.20, .28, before=4.60)
        offer(record, UNDER15_PT, 1.55, .74, before=1.65)
        offer(record, UNDER25_FT, 2.40, .49, before=2.55)
        original = deepcopy(record)
        elected = choose(record)
        self.assertEqual([x['event'] for x in elected.values()],
                         [GOAL['over25_ft'], GOAL['over15_ht'], GOAL['over25_ht']])
        self.assertEqual(record, original)

    def test_every_requested_goal_line_is_admitted_in_its_price_band(self):
        for event, price, p in ((GOAL['over15_ht'], 2.15, .55), (GOAL['over25_ht'], 4.40, .28),
                                (GOAL['over25_ft'], 1.80, .62), (GOAL['over35_ft'], 2.45, .46), (GG, 4.0, .30)):
            with self.subTest(event=event):
                record = publication(markets=())
                offer(record, event, price, p, before=price * 1.08)
                self.assertIn(event, [c['event'] for c in choose(record).values()])

    def test_signs_only_from_three_to_five_and_never_opposed(self):
        for q, allowed in ((2.99, False), (3, True), (5, True), (5.01, False)):
            with self.subTest(odd=q):
                record = publication(markets=())
                offer(record, RESULTS['1'], q, .45, before=q * 1.10)
                self.assertEqual(allowed, RESULTS['1'] in {c['event'] for c in choose(record).values()})
        record = publication(markets=())
        offer(record, GOAL['over15_ht'], 1.85, .62)
        offer(record, RESULTS['1'], 3.10, .45, before=3.40)
        offer(record, RESULTS['2'], 4.25, .31, before=4.60)
        accepted = {c['event'] for c in choose(record).values()}
        self.assertEqual(len(accepted & {RESULTS['1'], RESULTS['2']}), 1)

    def test_market_and_field_retained_separately_and_model_p_does_not_decide_value(self):
        record = publication(markets=())
        event = GOAL['over15_ht']
        row, _ = offer(record, event, 2.05, .49, before=2.25, stats=.54)
        first = next(c for c in choose(record).values() if c['event'])
        row['calibrated'], row['ev'] = .36, -.262
        second = next(c for c in choose(record).values() if c['event'])
        self.assertEqual(first['decision'], second['decision'])
        tracks = second['decision']['independent_tracks']
        self.assertEqual(second['origin'], 'CONVERGENZA_AB')
        self.assertEqual(tracks['market']['probability'], row['fair'])
        self.assertEqual(tracks['field']['probability'], .54)
        self.assertEqual(tracks['break_even'], 1 / 2.05)

    def test_unmatched_movement_does_not_replace_the_independent_field_estimate(self):
        record = publication(markets=())
        row, source = offer(record, GOAL['over15_ht'], 2.05, .49, stats=.54)
        row['features'] = {'opening_delta_pct': 15}
        row['confirmation'] = {'label': 'Rialzo senza conferma'}
        self.assertIn('PREVALENZA_CAMPO', [c['origin'] for c in choose(record).values()])
        source['quote_observed_at'] = '2026-12-11T13:35:00+01:00'
        self.assertTrue(all(c['event'] is None for c in choose(record).values()))

    def test_blended_opposite_ev_cannot_veto_independent_positive_evidence(self):
        record = publication(markets=())
        first, _ = offer(record, GOAL['over15_ht'], 2.0, .45, before=2.15, stats=.57)
        second, _ = offer(record, GG, 4.0, .19, before=4.4, stats=.29)
        for row in (first, second):
            row.update(opposite_conflict_flag=True, opposite_ev=.08, ev=-.12)
        selected = [c for c in choose(record).values() if c['event']]
        self.assertEqual([c['event'] for c in selected], [GOAL['over15_ht'], GG])
        self.assertTrue(all(c['origin'] == 'CONVERGENZA_AB' for c in selected))

    def test_market_against_and_closure_against_ft_are_not_forced(self):
        record = publication(markets=())
        offer(record, GOAL['over15_ht'], 2.25, .56, before=1.90, stats=.60)
        self.assertTrue(all(c['event'] is None for c in choose(record).values()))
        record = publication(markets=())
        offer(record, GOAL['over25_ft'], 2.0, .53, before=2.2, stats=.36)
        self.assertTrue(all(c['event'] is None for c in choose(record, field={'verdict': 'GARA_CHIUSA'}).values()))

    def test_normal_capture_stamps_policy_without_qualifying_missing_prices(self):
        from statistics_first import statistical_analysis
        from test_statistics_first import match
        fixture = match()
        meta = {**fixture['fixture'], 'kickoff': KICKOFF}
        assessment = statistical_analysis({**fixture, 'fixture': meta}, CAPTURED)
        data = publication(markets=())
        offer(data, UNDER15_PT, 1.55, .76, before=1.70)
        assessment['matrix'] = {'rows': data['multimarket']['matrix']['rows']}
        snapshot = capture(assessment, meta, CAPTURED)
        self.assertTrue(market_first_active(CAPTURED))
        self.assertEqual(snapshot['decision_paths']['election_policy'], MARKET_FIRST_POLICY)
        self.assertNotIn(UNDER15_PT, snapshot['decision_paths']['priority_markets'])
        self.assertTrue(all(c.get('market_id') is None for c in snapshot['triad'].values()))

    def test_goal_fallback_does_not_displace_a_supported_priority(self):
        record = publication(markets=())
        offer(record, GG_FT, 1.65, .71, before=1.80)
        offer(record, GOAL['over15_ht'], 1.65, .68, stats=.63)
        self.assertEqual(choose(record)['most_probable']['event'], GOAL['over15_ht'])

    def test_exact_book_partition_is_a_study_when_campo_is_unavailable(self):
        record = publication(markets=())
        row, source = offer(record, GOAL['over15_ht'], 2.10, .45)
        row['supported'] = False
        pick = next(c for c in choose(record).values() if c['event'])
        self.assertEqual(pick['origin'], 'STUDIO')
        self.assertIsNone(pick['decision']['independent_tracks']['field']['probability'])
        source.pop('audit_partitions')
        self.assertTrue(all(c['event'] is None for c in choose(record).values()))

    def test_high_agio_only_survives_when_independent_campo_covers_price(self):
        record = publication(markets=())
        row, source = offer(record, GG, 4.0, .28, stats=.32)
        p = (1 / source['odd']) / 1.1
        row['fair'] = p
        source.update(selected_margin_pct=10., selected_market_fair_pct=100*p)
        pick = choose(record)['high_odds_shot']
        self.assertEqual(pick['origin'], 'PREVALENZA_CAMPO')
        row['statistics'] = .23
        self.assertIsNone(choose(record)['high_odds_shot']['event'])

    def test_verified_recent_window_precedes_the_old_opening(self):
        record = publication(markets=())
        row, source = offer(record, GOAL['over15_ht'], 2.08, .51, before=1.90, stats=.53)
        q0, q1, margin = 2.20, source['odd'], source['selected_margin_pct']
        source['selected_movement'] = {'observed_from': '2026-12-11T12:46:00+01:00',
            'observed_to': source['quote_observed_at'], 'reversal': False,
            'price_reference': {'basis': 'same_book_complete_partition', 'bookmaker_id': source['bookmaker_id'],
                                'odd_from': q0, 'odd_to': q1, 'margin_from_pct': margin, 'margin_to_pct': margin,
                                'fair_from': 1/q0/(1+margin/100), 'fair_to': row['fair']}}
        accepted = next(c for c in choose(record).values() if c['event'])
        track = accepted['decision']['independent_tracks']['market']
        self.assertGreater(track['movement_pp'], .5)
        self.assertLess(track['opening_movement_pp'], -.5)
        self.assertEqual(accepted['origin'], 'CONVERGENZA_AB')
        source['selected_movement']['reversal'] = True
        self.assertEqual(next(c for c in choose(record).values() if c['event'])['origin'], 'PREVALENZA_CAMPO')
        row['statistics'] = .45
        self.assertTrue(all(c['event'] is None for c in choose(record).values()))
