import sys, pathlib, unittest
sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / 'src'))
import session_policy as S


def cand(spec, label, odd, fair, **extra):
    base = dict(market_id=label, spec=spec, label=label, odd=odd, fair=fair,
                margin_pct=5.0, movement_pp=0.0, campo=None)
    base.update(extra)
    return base


OVER15PT = {'kind': 'total', 'period': 'ht', 'side': 'over', 'line': 1.5}
GGPT = {'kind': 'btts', 'period': 'ht', 'side': 'yes'}
RES2 = {'kind': 'result', 'period': 'ft', 'side': '2'}
PT = {'both_drought': True, 'peak_teams': 2, 'lambda_pt': 0.8}


class SessionPolicy(unittest.TestCase):
    def test_no_relation_is_motivated_no_bet(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(GGPT, 'GG PT', 4.5, .2),
                     cand(RES2, '2 FT', 3.5, .25)], {})
        self.assertEqual(r['level'], 'NO_BET')
        self.assertEqual(len(r['selections']), 3)
        self.assertTrue(all(s['level'] == 'DEBOLE' for s in r['selections']))
        self.assertIn('nessuna relazione provata', r['no_bet_reason'])

    def test_price_movement_is_one_relation_gold(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertEqual(r['level'], 'GOLD')
        self.assertEqual(r['selections'][0]['relations'], ['prezzo_movimento'])

    def test_two_independent_relations_platinum(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)],
                    {'pt_volatility': PT})
        self.assertEqual(r['level'], 'PLATINUM')
        self.assertEqual(len(r['selections'][0]['relations']), 2)

    def test_contrary_movement_vetoes(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4, movement_pp=-1.5)],
                    {'pt_volatility': PT})
        self.assertEqual(r['level'], 'NO_BET')
        self.assertIn('Movimento contrario', r['selections'][0]['reason'])

    def test_favorite_vulnerable_goal_markets_only(self):
        ctx = {'fav_vulnerable': True, 'favorite_movement_pp': 1.4}
        r = S.judge([cand(GGPT, 'GG PT', 4.5, .2), cand(RES2, '2 FT', 3.5, .25)], ctx)
        self.assertEqual(r['selections'][0]['level'], 'GOLD')
        self.assertEqual([s for s in r['selections'] if s['label'] == '2 FT'][0]['level'],
                         'DEBOLE')
        # No strong favourite drop: no relation.
        r = S.judge([cand(GGPT, 'GG PT', 4.5, .2)],
                    {'fav_vulnerable': True, 'favorite_movement_pp': .4})
        self.assertEqual(r['level'], 'NO_BET')

    def test_campo_above_fair_never_promotes(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4, campo=.65)], {})
        self.assertEqual(r['level'], 'NO_BET')

    def test_group_priority_and_highest_fair_in_group(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(GGPT, 'GG PT', 4.5, .2)], {})
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 ST')
        self.assertEqual(r['alternatives'][0]['label'], 'Over 1,5 PT')

    def test_relation_preferred_inside_group(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 PT')
        self.assertEqual(r['level'], 'GOLD')

    def test_group5_only_above_weak(self):
        under = {'kind': 'total', 'period': 'ft', 'side': 'under', 'line': 2.5}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(GGPT, 'GG PT', 4.5, .2),
                     cand(RES2, '2 FT', 3.5, .25),
                     cand(under, 'Under 2,5 FT', 2.5, .38,
                          movement_pp=.8, margin_pct=4.0)], {})
        self.assertEqual(r['level'], 'GOLD')
        self.assertIn('Under 2,5 FT', [s['label'] for s in r['selections']])
        # Weak group-5 never enters.
        r = S.judge([cand(under, 'Under 2,5 FT', 2.5, .38)], {})
        self.assertEqual(r['selections'], [])
        self.assertEqual(r['level'], 'NO_BET')

    def test_non_binary_and_out_of_band_discarded(self):
        ah = {'kind': 'handicap', 'period': 'ft', 'side': 'home', 'line': -.5}
        r = S.judge([cand(ah, 'Casa AH -0,5 FT', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 1.5, .63),
                     cand(GGPT, 'GG PT', 4.5, .2, margin_pct=9.0)], {})
        self.assertEqual(r['selections'], [])
        self.assertTrue(r['discarded_counts'])

    def test_coherence(self):
        under05pt = {'kind': 'total', 'period': 'ht', 'side': 'under', 'line': .5}
        self.assertFalse(S.coherent([OVER15PT, under05pt]))
        self.assertTrue(S.coherent([OVER15PT, GGPT, RES2]))

    def test_probability_is_fair(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4)], {})
        self.assertEqual(r['selections'][0]['probability'], .4)


if __name__ == '__main__':
    unittest.main()
