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
    def test_no_relation_is_blu_proposal_not_no_bet(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(GGPT, 'GG PT', 4.5, .2),
                     cand(RES2, '2 FT', 3.5, .25)], {})
        self.assertEqual(r['level'], 'BLU')
        self.assertFalse(r['promoted'])
        self.assertIsNone(r['no_bet_reason'])
        self.assertEqual(len(r['selections']), 3)
        self.assertTrue(all(s['level'] == 'BLU' for s in r['selections']))

    def test_price_movement_alone_is_blu_support_not_gold(self):
        # B 22/12/2026: price+movement alone never promotes; it stays a
        # visible support/tag and the old Gold label is shadow only.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertEqual(r['level'], 'BLU')
        self.assertFalse(r['promoted'])
        self.assertEqual(r['selections'][0]['level'], 'BLU')
        self.assertEqual(r['selections'][0]['relations'], [])
        self.assertEqual(r['selections'][0]['support'], ['prezzo_movimento'])
        self.assertIn('supporto, non Gold', r['selections'][0]['reason'])
        old = r['shadow']['shadow_old']
        self.assertEqual(old['level'], 'GOLD')
        self.assertEqual(old['selections'][0]['level'], 'GOLD')
        self.assertEqual(old['selections'][0]['relations'],
                         ['prezzo_movimento'])
        # Old Gold vs visible Blu: differs (bug fix 27/12, was always False).
        self.assertTrue(old['differs_from_visible'])

    def test_price_movement_beside_one_true_relation_is_gold_not_platinum(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)],
                    {'pt_volatility': PT})
        self.assertEqual(r['level'], 'GOLD')
        self.assertEqual(r['selections'][0]['relations'], ['pt_volatilita'])
        self.assertEqual(r['selections'][0]['support'], ['prezzo_movimento'])
        # Old rule would have called it Platinum: shadow only.
        self.assertEqual(r['shadow']['shadow_old']['level'], 'PLATINUM')

    def test_two_true_independent_relations_platinum(self):
        ctx = {'pt_volatility': PT, 'fav_vulnerable': True,
               'favorite_movement_pp': 1.4}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4)], ctx)
        self.assertEqual(r['level'], 'PLATINUM')
        self.assertEqual(sorted(r['selections'][0]['relations']),
                         ['favorita_vulnerabile', 'pt_volatilita'])

    def test_contrary_movement_vetoes(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4, movement_pp=-1.5)],
                    {'pt_volatility': PT})
        self.assertEqual(r['level'], 'BLU')
        self.assertIn('Movimento contrario', r['selections'][0]['reason'])

    def test_favorite_vulnerable_goal_markets_only(self):
        ctx = {'fav_vulnerable': True, 'favorite_movement_pp': 1.4}
        r = S.judge([cand(GGPT, 'GG PT', 4.5, .2), cand(RES2, '2 FT', 3.5, .25)], ctx)
        self.assertEqual(r['selections'][0]['level'], 'GOLD')
        self.assertEqual([s for s in r['selections'] if s['label'] == '2 FT'][0]['level'],
                         'BLU')
        # No strong favourite drop: no relation, Blu proposal.
        r = S.judge([cand(GGPT, 'GG PT', 4.5, .2)],
                    {'fav_vulnerable': True, 'favorite_movement_pp': .4})
        self.assertEqual(r['level'], 'BLU')

    def test_campo_above_fair_never_promotes(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4, campo=.65)], {})
        self.assertEqual(r['level'], 'BLU')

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
        # Preference unchanged: the support candidate still takes the
        # slot (choices not hidden/swapped), now labelled Blu.
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 PT')
        self.assertEqual(r['level'], 'BLU')

    def test_group5_only_above_weak(self):
        under = {'kind': 'total', 'period': 'ft', 'side': 'under', 'line': 2.5}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(GGPT, 'GG PT', 4.5, .2),
                     cand(RES2, '2 FT', 3.5, .25),
                     cand(under, 'Under 2,5 FT', 2.5, .38,
                          movement_pp=.8, margin_pct=4.0)], {})
        self.assertEqual(r['level'], 'BLU')  # support alone, not Gold
        self.assertIn('Under 2,5 FT', [s['label'] for s in r['selections']])
        # Group-5 without relation still fills an empty slot as Blu:
        # a sensible binary quote always yields a proposal.
        r = S.judge([cand(under, 'Under 2,5 FT', 2.5, .38)], {})
        self.assertEqual([s['label'] for s in r['selections']], ['Under 2,5 FT'])
        self.assertEqual(r['level'], 'BLU')

    def test_non_binary_and_out_of_band_discarded(self):
        ah = {'kind': 'handicap', 'period': 'ft', 'side': 'home', 'line': -.5}
        r = S.judge([cand(ah, 'Casa AH -0,5 FT', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 1.5, .63),
                     cand(GGPT, 'GG PT', 4.5, .2, margin_pct=9.0)], {})
        self.assertEqual(r['selections'], [])
        self.assertTrue(r['discarded_counts'])

    def test_alternatives_studio_then_osservazione(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(GGPT, 'GG PT', 4.5, .2),
                     cand(ggst, 'GG ST', 3.25, .29),
                     cand(RES2, '2 FT', 3.5, .25),
                     cand(res1, '1 FT', 2.2, .44)], {})
        self.assertEqual(r['level'], 'BLU')
        self.assertEqual([a['level'] for a in r['alternatives']],
                         ['STUDIO', 'OSSERVAZIONE', 'OSSERVAZIONE'])
        # Alternative with support only: Studio by position (first weak
        # alternative), never Gold; old rule Gold in shadow.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(GGPT, 'GG PT', 4.0, .24,
                          movement_pp=.6, margin_pct=4.0),
                     cand(ggst, 'GG ST', 3.25, .29,
                          movement_pp=.6, margin_pct=4.0),
                     cand(RES2, '2 FT', 3.5, .25)], {})
        self.assertEqual(r['alternatives'][0]['level'], 'STUDIO')
        self.assertEqual(r['alternatives'][0]['support'], ['prezzo_movimento'])
        self.assertEqual(r['alternatives'][1]['level'], 'OSSERVAZIONE')
        self.assertEqual(
            r['shadow']['shadow_old']['alternatives'][0]['level'], 'GOLD')

    def test_combo_05_margin_cap_10_5_only(self):
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        r = S.judge([cand(combo, 'Over 0,5 PT + Over 0,5 ST', 2.1, .43,
                          margin_pct=10.5)], {})
        self.assertEqual(r['level'], 'BLU')
        self.assertEqual(r['selections'][0]['group'], 4)
        r = S.judge([cand(combo, 'Over 0,5 PT + Over 0,5 ST', 2.1, .43,
                          margin_pct=10.6)], {})
        self.assertEqual(r['level'], 'NO_BET')
        self.assertIn('aggio sopra 10,5%', r['discarded_counts'])
        # Other combos and markets keep the 8% cap.
        other = {'kind': 'pt_ft_total', 'period': 'ft', 'side': 'over',
                 'line': 1.5, 'extra': 2.5}
        r = S.judge([cand(other, 'Over 1,5 PT + Over 2,5 FT', 3.0, .3,
                          margin_pct=9.0)], {})
        self.assertEqual(r['level'], 'NO_BET')
        self.assertIn('aggio sopra 8%', r['discarded_counts'])

    def test_combo_05_alternative_never_cut(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(GGPT, 'GG PT', 4.5, .2),
                     cand(ggst, 'GG ST', 3.25, .29),
                     cand(RES2, '2 FT', 3.5, .25),
                     cand(res1, '1 FT', 2.2, .44),
                     cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.9, .47,
                          margin_pct=10.0)], {})
        labels = [a['label'] for a in r['alternatives']]
        self.assertIn('Over 0,5 PT + Over 0,5 ST', labels)
        self.assertEqual(r['alternatives'][-1]['level'], 'OSSERVAZIONE')

    def test_no_bet_only_without_sensible_quote(self):
        r = S.judge([], {})
        self.assertEqual(r['level'], 'NO_BET')
        self.assertIn('nessuna quota binaria sensata', r['no_bet_reason'])
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, None)], {})
        self.assertEqual(r['level'], 'NO_BET')

    def test_coherence(self):
        under05pt = {'kind': 'total', 'period': 'ht', 'side': 'under', 'line': .5}
        self.assertFalse(S.coherent([OVER15PT, under05pt]))
        self.assertTrue(S.coherent([OVER15PT, GGPT, RES2]))

    def test_shadow_a_fair_first_relation_tiebreak_2pp(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        # Support 7pp below the best fair: visible preference keeps it
        # first (Blu), shadow A records the higher-fair Blu.
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .40,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 PT')
        self.assertEqual(r['level'], 'BLU')
        shadow = r['shadow']
        self.assertTrue(shadow['recording_only'])
        self.assertEqual(shadow['version'], 'SHADOW_EVIDENZA_20261227_V3')
        self.assertEqual(shadow['shadow_a']['selections'][0]['label'],
                         'Over 1,5 ST')
        self.assertEqual(shadow['shadow_a']['selections'][0]['level'], 'BLU')
        self.assertTrue(shadow['shadow_a']['differs_from_visible'])
        # Support within 2pp earns NO shadow A bonus since 27/12:
        # fair order wins even inside the old tie-break window.
        for fair in (.455, .45):
            r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                         cand(OVER15PT, 'Over 1,5 PT', 2.4, fair,
                              movement_pp=.6, margin_pct=4.0)], {})
            self.assertEqual(r['shadow']['shadow_a']['selections'][0]['label'],
                             'Over 1,5 ST')
            self.assertTrue(r['shadow']['shadow_a']['differs_from_visible'])
        # A TRUE relation within 2pp (and exactly at 2pp) still keeps
        # the tie-break bonus in shadow A.
        for fair in (.455, .45):
            r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                         cand(OVER15PT, 'Over 1,5 PT', 2.4, fair)],
                        {'pt_volatility': PT})
            self.assertEqual(r['shadow']['shadow_a']['selections'][0]['label'],
                             'Over 1,5 PT')
            self.assertFalse(r['shadow']['shadow_a']['differs_from_visible'])

    def test_shadow_b_combo_thresholds_visible_alternative_unchanged(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        base = [cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                cand(over15st, 'Over 1,5 ST', 2.0, .47),
                cand(GGPT, 'GG PT', 4.5, .2),
                cand(ggst, 'GG ST', 3.25, .29),
                cand(RES2, '2 FT', 3.5, .25),
                cand(res1, '1 FT', 2.2, .44)]
        # Boundary fair 48% / odd 1.95: recorded, still only alternative.
        r = S.judge(base + [cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.95, .48,
                                 margin_pct=10.0)], {})
        self.assertEqual(r['shadow']['shadow_b']['selection']['label'],
                         'Over 0,5 PT + Over 0,5 ST')
        self.assertEqual(r['shadow']['shadow_b']['selection']['level'], 'BLU')
        self.assertEqual(r['shadow']['shadow_b']['visible_slot'], 'alternative')
        self.assertNotIn('Over 0,5 PT + Over 0,5 ST',
                         [x['label'] for x in r['selections']])
        self.assertIn('Over 0,5 PT + Over 0,5 ST',
                      [x['label'] for x in r['alternatives']])
        self.assertEqual(r['level'], 'BLU')  # no Gold promotion from B
        # Just outside either threshold: no shadow B arm.
        for odd, fair in ((1.95, .479), (1.96, .48)):
            r = S.judge(base + [cand(combo, 'Over 0,5 PT + Over 0,5 ST',
                                     odd, fair, margin_pct=10.0)], {})
            self.assertIsNone(r['shadow']['shadow_b']['selection'])
            self.assertIsNone(r['shadow']['shadow_b']['visible_slot'])

    def test_prospective_tags_survive_veto_without_promotion(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertEqual(r['selections'][0]['tags'], ['prezzo_movimento'])
        self.assertEqual(r['shadow']['tags'], ['prezzo_movimento'])
        # PT volatility vetoed by contrary movement: tag recorded,
        # relations empty, level stays BLU.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4, movement_pp=-1.5)],
                    {'pt_volatility': PT})
        self.assertEqual(r['selections'][0]['tags'], ['pt_volatilita'])
        self.assertEqual(r['selections'][0]['relations'], [])
        self.assertEqual(r['level'], 'BLU')
        self.assertEqual(r['shadow']['tags'], ['pt_volatilita'])

    def test_combo_05_never_main_when_other_sensible_quote_exists(self):
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        # Only two sensible quotes: combo is the reserved alternative,
        # not the second main selection.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.85, .50,
                          margin_pct=10.0)], {})
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 PT'])
        self.assertIn('Over 0,5 PT + Over 0,5 ST',
                      [x['label'] for x in r['alternatives']])
        self.assertEqual(r['shadow']['shadow_b']['visible_slot'],
                         'alternative')
        # Sole sensible quote: propose always, main but Blu even with
        # a true relation beside it, never promoted.
        r = S.judge([cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.85, .50,
                          margin_pct=10.0)],
                    {'fav_vulnerable': True, 'favorite_movement_pp': 1.4})
        self.assertEqual(r['level'], 'BLU')
        self.assertFalse(r['promoted'])
        self.assertEqual(r['selections'][0]['level'], 'BLU')
        self.assertEqual(r['shadow']['shadow_b']['visible_slot'],
                         'selection')
        self.assertEqual(r['shadow']['shadow_b']['selection']['level'],
                         'BLU')

    def test_shadow_old_differs_only_when_old_labels_differ(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4)], {})
        self.assertFalse(r['shadow']['shadow_old']['differs_from_visible'])
        # Support in an alternative: old Gold vs visible Studio.
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertTrue(r['shadow']['shadow_old']['differs_from_visible'])

    def test_shadow_arms_recording_only_versioned(self):
        over35 = {'kind': 'total', 'period': 'ft', 'side': 'over', 'line': 3.5}
        over25 = {'kind': 'total', 'period': 'ft', 'side': 'over', 'line': 2.5}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        ctx = {'pt_volatility': {
            'both_drought': False, 'peak_teams': 0,
            'home': {'gg_pt_last8': {'sample': 8, 'frequency': .5}},
            'away': {'gg_pt_last8': {'sample': 7, 'frequency': .57}}}}
        r = S.judge([
            cand(over35, 'Over 3,5 FT', 3.4, .27, campo=.34),
            cand(res1, '1 FT', 2.6, .36, campo=.43),
            cand(RES2, '2 FT', 2.6, .36, campo=.43),
            cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.85, .50,
                 margin_pct=10.0),
            # Fair 56% is outside the visible odd band; the arm still
            # records it (specified range 42-58% must not truncate).
            cand(over25, 'Over 2,5 FT', 1.65, .56, campo=.63),
            cand(OVER15PT, 'Over 1,5 PT', 2.4, .40, campo=.52),
            cand(GGPT, 'GG PT', 4.5, .20, campo=.24)], ctx)
        arms = {a['arm']: a for a in r['shadow']['arms']}
        self.assertEqual(len(arms), 8)
        for arm in arms.values():
            self.assertTrue(arm['recording_only'])
            self.assertEqual(arm['version'], 'SHADOW_EVIDENZA_20261227_V3')
        self.assertEqual(arms['over35_ft_campo_forte']['selection']['label'],
                         'Over 3,5 FT')
        self.assertAlmostEqual(
            arms['over35_ft_campo_forte']['campo_minus_fair_pp'], 7.0)
        # Segno 1 only: the identical segno 2 never fires the arm.
        self.assertEqual(arms['segno1_campo']['selection']['label'], '1 FT')
        self.assertIsNotNone(arms['combo_05_stretta']['selection'])
        self.assertIsNotNone(arms['over25_ft_campo_5_10']['selection'])
        self.assertIsNone(arms['over25_ft_campo_0_2']['selection'])
        self.assertIsNone(arms['over25_ft_campo_2_5']['selection'])
        self.assertIsNotNone(arms['over15_pt_campo_10plus']['selection'])
        self.assertIsNotNone(arms['gg_pt_frequenza_ultime8']['selection'])
        # Recording only: no arm promoted the visible level by itself.
        self.assertNotIn('Over 3,5 FT',
                         [x['label'] for x in r['selections']
                          if x['level'] in ('GOLD', 'PLATINUM')])
        # GG frequency below 50% on one side, or Campo missing: no arm.
        ctx['pt_volatility']['away']['gg_pt_last8']['frequency'] = .43
        r = S.judge([cand(GGPT, 'GG PT', 4.5, .20, campo=.24)], ctx)
        arms = {a['arm']: a for a in r['shadow']['arms']}
        self.assertIsNone(arms['gg_pt_frequenza_ultime8']['selection'])
        ctx['pt_volatility']['away']['gg_pt_last8']['frequency'] = .57
        r = S.judge([cand(GGPT, 'GG PT', 4.5, .20, campo=None)], ctx)
        arms = {a['arm']: a for a in r['shadow']['arms']}
        self.assertIsNone(arms['gg_pt_frequenza_ultime8']['selection'])
        # Over 2,5 FT Campo bands are disjoint at the boundaries.
        for campo, expected in ((.51, 'over25_ft_campo_0_2'),
                                (.53, 'over25_ft_campo_2_5'),
                                (.57, 'over25_ft_campo_5_10')):
            r = S.judge([cand(over25, 'Over 2,5 FT', 1.9, .50,
                              campo=campo)], {})
            fired = [a['arm'] for a in r['shadow']['arms']
                     if a['arm'].startswith('over25_ft') and a['selection']]
            self.assertEqual(fired, [expected])

    def test_probability_is_fair(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4)], {})
        self.assertEqual(r['selections'][0]['probability'], .4)


if __name__ == '__main__':
    unittest.main()
