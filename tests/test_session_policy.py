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
        self.assertEqual(r['selections'][0]['reason'],
                         'Solo probabilità, nessuna conferma')
        old = r['shadow']['shadow_old']
        self.assertEqual(old['level'], 'GOLD')
        self.assertEqual(old['selections'][0]['level'], 'GOLD')
        self.assertEqual(old['selections'][0]['relations'],
                         ['prezzo_movimento'])
        self.assertTrue(old['differs_from_visible'])  # V3: old GOLD vs visible BLU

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
        self.assertIn('Quota in salita', r['selections'][0]['reason'])

    def test_favorite_vulnerable_goal_markets_only(self):
        ctx = {'fav_vulnerable': True, 'favorite_movement_pp': 1.4}
        r = S.judge([cand(GGPT, 'GG PT', 4.5, .2), cand(RES2, '2 FT', 3.5, .25)], ctx)
        # Probability order: 2 FT 25% before GG PT 20%+2pp relation.
        self.assertEqual([x['label'] for x in r['selections']],
                         ['2 FT', 'GG PT'])
        self.assertEqual(r['selections'][1]['level'], 'GOLD')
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
        # V7 PT/ST: PT 40% quota 2,4 vs ST quota 2,0 rapporto 1,20
        # sotto 1,30: PT alternativa visibile, non principale.
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 ST', 'GG PT'])
        self.assertIn('Over 1,5 PT', [x['label'] for x in r['alternatives']])

    def test_relation_preferred_inside_group(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        # Support alone is not precedence (29/12): higher fair wins.
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .4,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 ST')
        self.assertEqual(r['level'], 'BLU')
        # 30/12: a true relation is only a small +2pp bonus, it does
        # not hide a 7pp more probable choice; within 2pp it wins.
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .4)],
                    {'pt_volatility': PT})
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 ST')
        self.assertEqual(r['alternatives'][0]['label'], 'Over 1,5 PT')
        self.assertEqual(r['alternatives'][0]['level'], 'GOLD')
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .46)],
                    {'pt_volatility': PT})
        # V7: rapporto quota 1,20 < 1,30, ST principale e PT
        # alternativa Gold visibile, mai davanti allo ST.
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 ST')
        self.assertEqual(r['alternatives'][0]['label'], 'Over 1,5 PT')
        self.assertEqual(r['alternatives'][0]['level'], 'GOLD')
        self.assertEqual(r['level'], 'BLU')

    def test_group5_competes_by_probability(self):
        under = {'kind': 'total', 'period': 'ft', 'side': 'under', 'line': 2.5}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(GGPT, 'GG PT', 4.5, .2),
                     cand(RES2, '2 FT', 3.5, .25),
                     cand(under, 'Under 2,5 FT', 2.5, .38,
                          movement_pp=.8, margin_pct=4.0)], {})
        self.assertEqual(r['level'], 'BLU')  # support alone, not Gold
        # V6 unified list: 38% Under FT beats weaker GG/2 on
        # probability alone; support gives no bonus.
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 PT', 'Under 2,5 FT', '2 FT'])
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
        # 31/12/2026: Studio = da valutare (incomplete positive
        # signal, here the PT gate), Osservazione = non consigliata
        # only with no signal.
        self.assertTrue(r['alternatives'][0]['reason'].startswith(
            'Da valutare'))
        self.assertTrue(all(a['reason'].startswith('Non consigliata')
                            for a in r['alternatives'][1:]))
        # Alternative with support only: incomplete positive signal,
        # Studio da valutare, never Gold; old rule Gold in shadow.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4),
                     cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(GGPT, 'GG PT', 4.0, .24,
                          movement_pp=.6, margin_pct=4.0),
                     cand(ggst, 'GG ST', 3.25, .29,
                          movement_pp=.6, margin_pct=4.0),
                     cand(RES2, '2 FT', 3.5, .25)], {})
        self.assertEqual(r['alternatives'][0]['level'], 'STUDIO')
        # Support no longer hides the higher-fair group mate: GG ST
        # support is the main GG choice, GG PT is the alternative.
        gg_main = [x for x in r['selections'] if x['group'] == 2][0]
        self.assertEqual(gg_main['label'], 'GG ST')
        self.assertEqual(gg_main['support'], ['prezzo_movimento'])
        self.assertEqual(r['alternatives'][1]['level'], 'STUDIO')
        self.assertTrue(r['alternatives'][1]['reason'].startswith(
            'Da valutare'))
        old_gg = [a for a in r['shadow']['shadow_old']['alternatives']
                  if a['label'] == 'GG PT'][0]
        self.assertEqual(old_gg['level'], 'GOLD')

    def test_studio_incomplete_positive_osservazione_no_signal(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over',
                    'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        # Drought with a goal history on a PT goal market without a
        # true relation: incomplete positive signal, Studio da
        # valutare, drought detail in full, plain goal-history words.
        ctx = {'pt_volatility': {
            'both_drought': True, 'peak_teams': 2,
            'home': {'drought': 2, 'peak': True},
            'away': {'drought': 1, 'peak': True}}}
        r = S.judge([cand(over15st, 'Over 1,5 ST', 1.9, .49),
                     cand(ggst, 'GG ST', 2.9, .33),
                     cand(res1, '1 FT', 2.2, .44),
                     cand(OVER15PT, 'Over 1,5 PT', 3.1, .31)], ctx)
        alt = [a for a in r['alternatives']
               if a['label'] == 'Over 1,5 PT'][0]
        self.assertEqual(alt['level'], 'STUDIO')
        self.assertTrue(alt['reason'].startswith('Da valutare'))
        self.assertIn('Casa digiuno PT 2 gare', alt['reason'])
        self.assertIn('Ospite digiuno PT 1 gara', alt['reason'])
        self.assertIn('Entrambe hanno già fatto partite con tanti gol',
                      alt['reason'])
        # Drought without a goal history: no signal, Osservazione
        # non consigliata.
        ctx = {'pt_volatility': {
            'both_drought': True, 'peak_teams': 0,
            'home': {'drought': 2, 'peak': False},
            'away': {'drought': 1, 'peak': False}}}
        r = S.judge([cand(over15st, 'Over 1,5 ST', 1.9, .49),
                     cand(ggst, 'GG ST', 2.9, .33),
                     cand(res1, '1 FT', 2.2, .44),
                     cand(OVER15PT, 'Over 1,5 PT', 3.1, .31)], ctx)
        alt = [a for a in r['alternatives']
               if a['label'] == 'Over 1,5 PT'][0]
        self.assertEqual(alt['level'], 'OSSERVAZIONE')
        self.assertTrue(alt['reason'].startswith('Non consigliata'))
        self.assertIn('Nessuna storia con tanti gol', alt['reason'])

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
        # Reserved combo is an incomplete positive signal: Studio.
        combo_alt = [a for a in r['alternatives']
                     if a['label'] == 'Over 0,5 PT + Over 0,5 ST'][0]
        self.assertEqual(combo_alt['level'], 'STUDIO')
        self.assertTrue(combo_alt['reason'].startswith('Da valutare'))
        # Last alternative is the contrary 2 FT, with no signal.
        self.assertEqual(r['alternatives'][-1]['label'], '2 FT')
        self.assertEqual(r['alternatives'][-1]['level'], 'OSSERVAZIONE')

    def test_no_bet_only_without_sensible_quote(self):
        r = S.judge([], {})
        self.assertEqual(r['level'], 'NO_BET')
        self.assertEqual(r['no_bet_reason'], 'Nessuna quota sensata')
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, None)], {})
        self.assertEqual(r['level'], 'NO_BET')

    def test_coherence(self):
        under05pt = {'kind': 'total', 'period': 'ht', 'side': 'under', 'line': .5}
        self.assertFalse(S.coherent([OVER15PT, under05pt]))
        self.assertTrue(S.coherent([OVER15PT, GGPT, RES2]))

    def test_shadow_a_fair_first_relation_tiebreak_2pp(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        # Support 7pp below the best fair: since 29/12 visible order
        # is fair-first too, so visible and shadow A agree here.
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .40,
                          movement_pp=.6, margin_pct=4.0)], {})
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 ST')
        self.assertEqual(r['level'], 'BLU')
        shadow = r['shadow']
        self.assertTrue(shadow['recording_only'])
        self.assertEqual(shadow['version'], 'SHADOW_EVIDENZA_20261231_V7')
        self.assertEqual(shadow['shadow_a']['selections'][0]['label'],
                         'Over 1,5 ST')
        self.assertEqual(shadow['shadow_a']['selections'][0]['level'], 'BLU')
        # V7: visible keeps PT alternative, shadow A pure
        # probability records it main, so they differ.
        self.assertTrue(shadow['shadow_a']['differs_from_visible'])
        # V3: price+movement support earns no shadow A bonus, even
        # within 2pp: fair-first still records the higher-fair Blu.
        for fair in (.455, .45):
            r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                         cand(OVER15PT, 'Over 1,5 PT', 2.4, fair,
                              movement_pp=.6, margin_pct=4.0)], {})
            self.assertEqual(r['shadow']['shadow_a']['selections'][0]['label'],
                             'Over 1,5 ST')
            self.assertTrue(r['shadow']['shadow_a']['differs_from_visible'])
        # V7 shadow A is pure probability, no bonus and no PT/ST
        # gate: visible ST main + PT Gold alternative, shadow A
        # records PT main on probability.
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(OVER15PT, 'Over 1,5 PT', 2.4, .455)],
                    {'pt_volatility': PT})
        self.assertEqual(r['selections'][0]['label'], 'Over 1,5 ST')
        self.assertEqual(r['alternatives'][0]['label'], 'Over 1,5 PT')
        self.assertEqual(r['shadow']['shadow_a']['selections'][0]['label'],
                         'Over 1,5 ST')
        self.assertTrue(r['shadow']['shadow_a']['differs_from_visible'])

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

    def test_melbourne_coherence_20261229(self):
        # Real board 29/12 07:24, Melbourne Victory-Wellington:
        # Over 1,5 PT 2,68 fair 35,1% movement -2,39pp, Over 1,5 ST
        # 2,05 fair 46,1% contrary, Over 2,5 ST 4,10 fair 23,1%
        # movement -0,59pp. Absolute veto-last made the 23% long shot
        # main and hid PT entirely; bounded penalty must not.
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        over25st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 2.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        res2 = {'kind': 'result', 'period': 'ft', 'side': '2'}
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        over25 = {'kind': 'total', 'period': 'ft', 'side': 'over', 'line': 2.5}
        under25 = {'kind': 'total', 'period': 'ft', 'side': 'under', 'line': 2.5}
        r = S.judge([
            cand(OVER15PT, 'Over 1,5 PT', 2.68, .3511,
                 movement_pp=-2.391, margin_pct=6.279),
            cand(over15st, 'Over 1,5 ST', 2.05, .4605,
                 movement_pp=-1.17, margin_pct=5.923),
            cand(over25st, 'Over 2,5 ST', 4.10, .2308,
                 movement_pp=-.587, margin_pct=5.691),
            cand(ggst, 'GG ST', 3.00, .3119, margin_pct=6.863),
            cand(res1, '1 FT', 2.41, .4028,
                 movement_pp=-.719, margin_pct=3.015),
            cand(res2, '2 FT', 3.03, .3187,
                 movement_pp=.364, margin_pct=3.568),
            cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.70, .5491,
                 movement_pp=None, margin_pct=7.133),
            cand(over25, 'Over 2,5 FT', 1.87, .5130, margin_pct=4.237),
            cand(under25, 'Under 2,5 FT', 2.10, .46,
                 movement_pp=.8, margin_pct=4.0)],
            {'field_verdict': 'RITMO_PT_ALTO'})
        labels = [x['label'] for x in r['selections']]
        # V6 unified probability: Over 2,5 FT 51% is first, not an
        # alternative below weaker choices.
        self.assertEqual(labels, ['Over 2,5 FT', 'Over 1,5 ST', '1 FT'])
        alt_labels = [x['label'] for x in r['alternatives']]
        self.assertIn('Over 1,5 PT', alt_labels)
        self.assertNotIn('Over 2,5 ST', labels + alt_labels)
        self.assertNotIn('Under 2,5 FT', labels)
        # PT-rhythm ordering bonus is coherence only, never a relation.
        pt_alt = [x for x in r['alternatives']
                  if x['label'] == 'Over 1,5 PT'][0]
        self.assertEqual(pt_alt['relations'], [])
        self.assertNotIn(pt_alt['level'], ('GOLD', 'PLATINUM'))

    def test_low_relation_does_not_replace_sensible_blu(self):
        # Bounded relation bonus: a 23% group-5 relation must not
        # replace a sensible 46% Blu main selection.
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        under = {'kind': 'total', 'period': 'ft', 'side': 'over', 'line': 3.5}
        ctx = {'fav_vulnerable': True, 'favorite_movement_pp': 1.4}
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.05, .46),
                     cand(ggst, 'GG ST', 3.00, .31),
                     cand(res1, '1 FT', 2.41, .40),
                     cand(under, 'Over 3,5 FT', 4.10, .23)], ctx)
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 ST', '1 FT', 'GG ST'])

    def test_brisbane_20261230_probability_gg_contrary_drought_reading(self):
        # Brisbane-like board 30/12: low PT means but market less
        # closed, both drought without peak, second-half choices
        # pushed, 1 FT supported while 2 FT moved contrary and was
        # only in Studio. New rule: probability order, weak GG not
        # second, contrary sign visible, drought unconfirmed.
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        resx = {'kind': 'result', 'period': 'ft', 'side': 'x'}
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        over25 = {'kind': 'total', 'period': 'ft', 'side': 'over', 'line': 2.5}
        ctx = {'pt_volatility': {
            'both_drought': True, 'peak_teams': 0, 'lambda_pt': 0.9,
            'home': {'drought': 2, 'peak': False},
            'away': {'drought': 1, 'peak': False}}}
        r = S.judge([
            cand(OVER15PT, 'Over 1,5 PT', 2.5, .38),
            cand(over15st, 'Over 1,5 ST', 2.05, .46),
            cand(GGPT, 'GG PT', 4.4, .21),
            cand(ggst, 'GG ST', 3.25, .29),
            cand(res1, '1 FT', 2.15, .44, movement_pp=.8, margin_pct=4.0),
            cand(resx, 'X FT', 3.6, .26),
            cand(RES2, '2 FT', 3.1, .30, movement_pp=-1.4),
            cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.85, .52,
                 margin_pct=10.0),
            cand(over25, 'Over 2,5 FT', 1.72, .55)], ctx)
        # Brisbane regression: Over 2,5 FT 55% main first.
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 2,5 FT', 'Over 1,5 ST', '1 FT'])
        self.assertEqual(r['level'], 'BLU')
        one = r['selections'][2]
        self.assertEqual(one['reason'],
                         'Solo probabilità, nessuna conferma')
        alts = {x['label']: x for x in r['alternatives']}
        self.assertIn('2 FT', alts)  # contrary sign never hidden
        self.assertIn('segno contrario', alts['2 FT']['reason'])
        self.assertIn('quota in salita', alts['2 FT']['reason'])
        self.assertIn('Over 1,5 PT', alts)
        # Drought detail stays in full; the poem around it is gone.
        self.assertNotIn('senza conferma', alts['Over 1,5 PT']['reason'])
        self.assertIn('Casa digiuno PT 2 gare', alts['Over 1,5 PT']['reason'])
        self.assertIn('Ospite digiuno PT 1 gara', alts['Over 1,5 PT']['reason'])
        self.assertIn('Nessuna storia con tanti gol',
                      alts['Over 1,5 PT']['reason'])
        for entry in r['selections'] + r['alternatives']:
            # Real words only: '·' separators are not words. The
            # detailed drought text is the longest allowed reason.
            words = [w for w in entry['reason'].split() if w != '·']
            self.assertLessEqual(len(words), 17)
        self.assertEqual(alts['Over 1,5 PT']['relations'], [])
        self.assertEqual(r['reading']['label'], 'Primo tempo contrastante')
        self.assertTrue(r['reading']['contrastante'])
        arms = {a['arm']: a for a in r['shadow']['arms']}
        self.assertEqual(len(arms), 17)
        self.assertEqual(arms['segno_contrario']['selection']['label'], '2 FT')
        self.assertEqual(
            arms['medie_basse_mercato_aperto']['selection']['label'],
            'Over 1,5 PT')
        self.assertIsNone(arms['digiuno_forte_picco']['selection'])
        self.assertEqual(
            arms['ordine_probabilita_pura']['selection']['label'],
            'Over 2,5 FT')

    def test_drought_strong_peak_full_text_and_shadow(self):
        ctx = {'pt_volatility': {
            'both_drought': True, 'peak_teams': 2, 'lambda_pt': 0.9,
            'home': {'drought': 3, 'peak': True},
            'away': {'drought': 1, 'peak': True}}}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.5, .38)], ctx)
        self.assertEqual(r['level'], 'GOLD')
        reason = r['selections'][0]['reason']
        self.assertIn('Casa digiuno PT 3 gare', reason)
        self.assertIn('Ospite digiuno PT 1 gara', reason)
        self.assertIn('Entrambe hanno già fatto partite con tanti gol',
                      reason)
        self.assertTrue(r['drought']['strong'])
        arms = {a['arm']: a for a in r['shadow']['arms']}
        self.assertEqual(arms['digiuno_forte_picco']['selection']['label'],
                         'Over 1,5 PT')
        # Low means + market open (fair 38%): contrastante, not closed.
        self.assertEqual(r['reading']['label'], 'Primo tempo contrastante')
        # Market also closed: medie PT basse only.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 3.4, .27)], ctx)
        self.assertEqual(r['reading']['label'], 'Medie PT basse')

    def test_gg_strong_stays_second_weak_drops(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        combo = {'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                 'line': .5, 'extra': .5}
        # Strong GG 38% is second on probability.
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.05, .46),
                     cand(ggst, 'GG ST', 2.5, .38),
                     cand(res1, '1 FT', 3.1, .30)], {})
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 ST', 'GG ST', '1 FT'])
        # Weak GG 21% drops behind 1X2 and combo-other slot fill:
        # here 1X2 44% and the combo stays alternative, GG third.
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.05, .46),
                     cand(GGPT, 'GG PT', 4.4, .21),
                     cand(res1, '1 FT', 2.15, .44),
                     cand(combo, 'Over 0,5 PT + Over 0,5 ST', 1.85, .52,
                          margin_pct=10.0)], {})
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 ST', '1 FT', 'GG PT'])

    def test_1x2_support_no_bonus_contrary_sign_visible(self):
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        # Support on 1 does not push it over a more probable 2;
        # the supported 1 stays visible as contrary alternative.
        r = S.judge([cand(res1, '1 FT', 2.35, .40,
                          movement_pp=.9, margin_pct=4.0),
                     cand(RES2, '2 FT', 2.3, .41, movement_pp=-1.2)], {})
        self.assertEqual([x['label'] for x in r['selections']], ['2 FT'])
        self.assertEqual(r['selections'][0]['level'], 'BLU')
        alts = {x['label']: x for x in r['alternatives']}
        self.assertIn('1 FT', alts)
        self.assertIn('segno contrario', alts['1 FT']['reason'])

    def test_probability_is_fair(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .4)], {})
        self.assertEqual(r['selections'][0]['probability'], .4)


if __name__ == '__main__':
    unittest.main()

class PtAltoVisible(unittest.TestCase):
    def test_ritmo_pt_alto_pt_visible(self):
        over15st = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}
        ggst = {'kind': 'btts', 'period': 'sh', 'side': 'yes'}
        res1 = {'kind': 'result', 'period': 'ft', 'side': '1'}
        r = S.judge([cand(over15st, 'Over 1,5 ST', 2.0, .47),
                     cand(res1, '1 FT', 2.2, .44),
                     cand(ggst, 'GG ST', 3.0, .31),
                     cand(OVER15PT, 'Over 1,5 PT', 3.4, .27)],
                    {'pt_means_total': 1.5})
        self.assertEqual(r['reading']['label'], 'Ritmo PT alto')
        visible = r['selections'] + r['alternatives']
        self.assertIn('Over 1,5 PT', [x['label'] for x in visible])


class PtStRuleV7(unittest.TestCase):
    OVER15ST = {'kind': 'total', 'period': 'sh', 'side': 'over', 'line': 1.5}

    def test_pt_main_only_inside_gate_st_first(self):
        # PT 42% quota 2,45, ST 50% quota 1,85: diff 8pp,
        # rapporto 1,32: PT principale ma ST davanti.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.45, .42),
                     cand(self.OVER15ST, 'Over 1,5 ST', 1.85, .50)], {})
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 ST', 'Over 1,5 PT'])
        self.assertTrue(r['selections'][1]['pt_st']['main_allowed'])
        # Rapporto sotto 1,30: PT alternativa con motivo.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.4, .42),
                     cand(self.OVER15ST, 'Over 1,5 ST', 2.0, .47)], {})
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 ST'])
        self.assertEqual(r['alternatives'][0]['label'], 'Over 1,5 PT')
        self.assertIn('secondo tempo più probabile',
                      r['alternatives'][0]['reason'])
        self.assertNotIn('regola', r['alternatives'][0]['reason'])

    def test_pt_35_40_alternative_below_35_never_main(self):
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.65, .37),
                     cand(self.OVER15ST, 'Over 1,5 ST', 1.9, .49)], {})
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Over 1,5 ST'])
        alt = r['alternatives'][0]
        self.assertEqual(alt['label'], 'Over 1,5 PT')
        self.assertIn('secondo tempo più probabile', alt['reason'])
        self.assertNotIn('punti', alt['reason'])
        # Sotto 35% e 13pp+ sotto ST: mai principale.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 3.1, .31),
                     cand(self.OVER15ST, 'Over 1,5 ST', 1.9, .49),
                     cand(RES2, '2 FT', 3.5, .25)], {})
        self.assertNotIn('Over 1,5 PT',
                         [x['label'] for x in r['selections']])

    def test_pt_gold_only_both_drought_both_peak_band(self):
        both_peak = {'pt_volatility': {
            'both_drought': True, 'peak_teams': 2,
            'home': {'drought': 2, 'peak': True},
            'away': {'drought': 1, 'peak': True}}}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.5, .38),
                     cand(self.OVER15ST, 'Over 1,5 ST', 1.9, .49)],
                    both_peak)
        alt = r['alternatives'][0]
        self.assertEqual(alt['label'], 'Over 1,5 PT')
        self.assertEqual(alt['level'], 'GOLD')
        # Una sola squadra con picco: niente Gold PT.
        one_peak = {'pt_volatility': {
            'both_drought': True, 'peak_teams': 1,
            'home': {'drought': 1, 'peak': True},
            'away': {'drought': 1, 'peak': False}}}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.5, .38)], one_peak)
        self.assertEqual(r['level'], 'BLU')
        # Fuori fascia 2,30-2,99: niente Gold PT.
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 3.1, .31)], both_peak)
        self.assertEqual(r['level'], 'BLU')

    def test_one_strong_drought_veto_and_weak_shadow(self):
        ctx = {'pt_volatility': {
            'both_drought': False, 'peak_teams': 0,
            'home': {'drought': 3, 'peak': False},
            'away': {'drought': 0, 'peak': False}},
            'fav_vulnerable': True, 'favorite_movement_pp': 1.4}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.5, .38)], ctx)
        self.assertEqual(r['level'], 'BLU')
        self.assertEqual(r['selections'][0]['relations'], [])
        # Drought detail kept, internal veto wording gone.
        self.assertIn('Casa digiuno PT 3 gare',
                      r['selections'][0]['reason'])
        self.assertNotIn('promozione', r['selections'][0]['reason'])
        weak = {'pt_volatility': {
            'both_drought': False, 'peak_teams': 0,
            'home': {'drought': 1, 'peak': False},
            'away': {'drought': 0, 'peak': False}}}
        r = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.8, .34)], weak)
        arms = {a['arm']: a for a in r['shadow']['arms']}
        self.assertEqual(
            arms['digiuno_debole_quota_260_299']['selection']['label'],
            'Over 1,5 PT')
        self.assertTrue(
            arms['digiuno_debole_quota_260_299']['recording_only'])
        self.assertEqual(r['level'], 'BLU')

    def test_visible_pt_st_cup_final_coherence_no_penalty(self):
        base = [cand(OVER15PT, 'Over 1,5 PT', 2.4, .40)]
        plain = S.judge(base, {})
        ctx = {'lambda_pt': .7, 'lambda_st': 1.5,
               'lambda_home': {'pt': .6, 'st': .4},
               'lambda_away': {'pt': .1, 'st': 1.1},
               'competition_type': 'Cup', 'round': 'Final'}
        r = S.judge(base, ctx)
        # No probability penalty, but visible coherence: sole choice
        # stays proposed as Studio, never Gold, reason written.
        self.assertEqual(r['selections'][0]['fair'],
                         plain['selections'][0]['fair'])
        self.assertEqual(r['selections'][0]['level'], 'STUDIO')
        self.assertIn('Squadre con tempi gol diversi',
                      r['selections'][0]['reason'])
        self.assertIn('Finale di coppa, prudenza', r['reading']['text'])
        # With a coherent alternative, incoherent Over PT is Studio
        # alternative even beside the true drought+peak relation.
        over25 = {'kind': 'total', 'period': 'ft', 'side': 'over', 'line': 2.5}
        both_peak = {'pt_volatility': {
            'both_drought': True, 'peak_teams': 2,
            'home': {'drought': 2, 'peak': True},
            'away': {'drought': 1, 'peak': True}}}
        multi = S.judge([cand(OVER15PT, 'Over 1,5 PT', 2.5, .38),
                         cand(over25, 'Over 2,5 FT', 1.9, .50)],
                        {**ctx, **both_peak})
        self.assertEqual([x['label'] for x in multi['selections']],
                         ['Over 2,5 FT'])
        alt = multi['alternatives'][0]
        self.assertEqual((alt['label'], alt['level']),
                         ('Over 1,5 PT', 'STUDIO'))
        self.assertEqual(alt['relations'], [])
        self.assertIn('Da valutare', alt['reason'])
        self.assertTrue(r['shadow']['context']['st_heavy_extreme'])
        self.assertTrue(r['shadow']['context']['mismatch_strong'])
        self.assertTrue(r['shadow']['context']['cup_final'])
        arms = {a['arm']: a for a in r['shadow']['arms']}
        for arm in ('over15_pt_st_heavy_extremo',
                    'over15_pt_mismatch_pt_st', 'over15_pt_finale_coppa'):
            self.assertEqual(arms[arm]['selection']['label'], 'Over 1,5 PT')
            self.assertTrue(arms[arm]['recording_only'])
        # Semi-finals is not a final; missing context is inert.
        semi = S.judge(base, {**ctx, 'round': 'Semi-finals'})
        self.assertFalse(semi['shadow']['context']['cup_final'])
        self.assertIsNone(plain['shadow']['context']['pt_share'])
        self.assertFalse(plain['shadow']['context']['cup_final'])


class OpenMatchUnder20270101(unittest.TestCase):
    """Bruno 1/1/2027 Western Sydney-Macarthur screenshot."""

    def board(self):
        return [
            cand({'kind': 'total', 'period': 'ft', 'side': 'under',
                  'line': 3.5}, 'Under 3,5 FT', 1.76, .55),
            cand({'kind': 'total', 'period': 'ht', 'side': 'under',
                  'line': 1.5}, 'Under 1,5 PT', 1.80, .52),
            cand({'kind': 'total', 'period': 'ft', 'side': 'over',
                  'line': 3.5}, 'Over 3,5 FT', 2.19, .44),
            cand({'kind': 'total', 'period': 'sh', 'side': 'under',
                  'line': 1.5}, 'Under 1,5 ST', 2.22, .43),
            cand(OVER15PT, 'Over 1,5 PT', 2.20, .43)]

    def test_western_open_not_three_under(self):
        # Media FT 3,25, lambda PT 1,05 FT 2,77, tempi gol diversi.
        ctx = {'ft_means_total': 3.25, 'pt_means_total': 1.05,
               'lambda_pt': 1.05, 'lambda_st': 1.72, 'lambda_ft': 2.77,
               'lambda_home': {'pt': .75, 'st': .65},
               'lambda_away': {'pt': .30, 'st': 1.07}}
        r = S.judge(self.board(), ctx)
        self.assertEqual(r['policy'], 'SESSIONE_GIORNALIERA_20270101_V11')
        self.assertTrue(r['reading']['open'])
        self.assertTrue(r['reading']['open_applied'])
        labels = [x['label'] for x in r['selections']]
        self.assertEqual(labels, ['Under 1,5 PT', 'Over 3,5 FT'])
        self.assertEqual(
            sum(1 for x in labels if x.startswith('Under')), 1)
        over = r['selections'][1]
        self.assertEqual((over['fair'], over['reason']),
                         (.44, 'Partita aperta'))
        alts = {x['label']: x for x in r['alternatives']}
        # More probable alternative: Studio, reason written.
        self.assertEqual(alts['Under 3,5 FT']['level'], 'STUDIO')
        self.assertIn('partita aperta, Under in alternativa',
                      alts['Under 3,5 FT']['reason'])
        self.assertIn('partita aperta, Under in alternativa',
                      alts['Under 1,5 ST']['reason'])
        # Incoherent PT stays Studio alternative, never Gold/main.
        self.assertEqual(alts['Over 1,5 PT']['level'], 'STUDIO')
        self.assertIn('Squadre con tempi gol diversi',
                      alts['Over 1,5 PT']['reason'])
        # Probabilities unchanged, no invented penalty.
        self.assertEqual(alts['Under 3,5 FT']['fair'], .55)

    def test_balanced_and_closed_keep_probability_order(self):
        for ctx in ({'ft_means_total': 2.6, 'lambda_pt': 1.1,
                     'lambda_st': 1.4, 'field_verdict': 'NEUTRA'},
                    {'ft_means_total': 1.9, 'lambda_pt': .8,
                     'lambda_st': 1.2, 'field_verdict': 'GARA_CHIUSA'}):
            r = S.judge(self.board(), ctx)
            self.assertFalse(r['reading']['open'])
            self.assertFalse(r['reading']['open_applied'])
            self.assertEqual([x['label'] for x in r['selections']],
                             ['Under 3,5 FT', 'Under 1,5 PT',
                              'Under 1,5 ST'])
            alt = r['alternatives'][0]
            self.assertEqual(alt['label'], 'Over 3,5 FT')
            self.assertEqual(alt['level'], 'STUDIO')
            # 44% alternative above 43% main: reason written.
            self.assertIn('incoerente con le principali', alt['reason'])

    def test_open_no_goal_swap_and_cap(self):
        board = [
            cand({'kind': 'btts', 'period': 'ft', 'side': 'no'},
                 'No Goal FT', 1.76, .55),
            cand({'kind': 'total', 'period': 'ht', 'side': 'under',
                  'line': 1.5}, 'Under 1,5 PT', 1.80, .52),
            cand({'kind': 'btts', 'period': 'ft', 'side': 'yes'},
                 'GG FT', 2.19, .44),
            cand({'kind': 'total', 'period': 'sh', 'side': 'under',
                  'line': 1.5}, 'Under 1,5 ST', 2.22, .43)]
        r = S.judge(board, {'ft_means_total': 3.1, 'lambda_ft': 2.8})
        self.assertEqual([x['label'] for x in r['selections']],
                         ['Under 1,5 PT', 'GG FT'])
        alt = {x['label']: x for x in r['alternatives']}['No Goal FT']
        self.assertIn('partita aperta, No Goal in alternativa',
                      alt['reason'])

    def test_open_far_weaker_goal_does_not_swap(self):
        board = [
            cand({'kind': 'total', 'period': 'ft', 'side': 'under',
                  'line': 3.5}, 'Under 3,5 FT', 1.62 + .08, .60),
            cand({'kind': 'total', 'period': 'ht', 'side': 'under',
                  'line': 1.5}, 'Under 1,5 PT', 1.72, .58),
            cand({'kind': 'total', 'period': 'sh', 'side': 'under',
                  'line': 1.5}, 'Under 1,5 ST', 1.76, .55),
            cand({'kind': 'total', 'period': 'ft', 'side': 'over',
                  'line': 3.5}, 'Over 3,5 FT', 2.40, .40)]
        r = S.judge(board, {'ft_means_total': 3.1, 'lambda_ft': 2.8})
        self.assertFalse(r['reading']['open_applied'])
        self.assertEqual(len(r['selections']), 3)
        self.assertTrue(all(x['label'].startswith('Under')
                            for x in r['selections']))

    def test_open_without_goal_choice_always_proposes(self):
        board = [c for c in self.board()
                 if c['label'].startswith('Under')]
        r = S.judge(board, {'ft_means_total': 3.25, 'lambda_ft': 2.77})
        self.assertEqual(len(r['selections']), 3)
        self.assertEqual(r['level'], 'BLU')

    def test_ft_means_total_same_as_card(self):
        means = {
            'home': {'ft': {'trimmed_scored': 1.8, 'trimmed_conceded': 1.2,
                            'trimmed_sample': 6}},
            'away': {'ft': {'trimmed_scored': 1.5, 'trimmed_conceded': 1.7,
                            'trimmed_sample': 6}}}
        self.assertAlmostEqual(S.ft_means_total(means), 3.1)
        means['away']['ft']['trimmed_sample'] = 2
        self.assertIsNone(S.ft_means_total(means))

    def test_pt_means_total_same_as_card(self):
        # Wellington card: Media PT Casa 0,92, Trasferta 0,58.
        means = {
            'home': {'ht': {'trimmed_scored': 1.0,
                            'trimmed_conceded': .84,
                            'trimmed_sample': 6}},
            'away': {'ht': {'trimmed_scored': .32,
                            'trimmed_conceded': .84,
                            'trimmed_sample': 6}}}
        self.assertAlmostEqual(S.pt_means_total(means), 1.50)
        means['away']['ht']['trimmed_sample'] = 2
        self.assertIsNone(S.pt_means_total(means))


class RitmoPtAltoUnder20270101(unittest.TestCase):
    """Bruno 1/1/2027 Wellington-Newcastle screenshot."""

    def board(self, under_fair=.52, over_fair=.44):
        return [
            cand({'kind': 'total', 'period': 'ht', 'side': 'under',
                  'line': 1.5}, 'Under 1,5 PT', 1.80, under_fair),
            cand({'kind': 'total', 'period': 'ft', 'side': 'under',
                  'line': 3.5}, 'Under 3,5 FT', 1.88, .51),
            cand({'kind': 'result', 'period': 'ft', 'side': '1'},
                 '1 FT', 2.05, .48),
            cand({'kind': 'total', 'period': 'ft', 'side': 'over',
                  'line': 3.5}, 'Over 3,5 FT', 2.08, .45),
            cand(OVER15PT, 'Over 1,5 PT', 2.10, over_fair)]

    def test_wellington_over_pt_main_studio_under_alternative(self):
        # Aperta, Ritmo PT alto: media PT 1,50, media FT 3,17.
        # Real board 1/1/2027 22:51: card media PT 1,50 but lambda
        # PT 1,33 and a PT/ST coherence note; the judge reads the
        # card media, so Ritmo PT alto still governs the swap.
        ctx = {'ft_means_total': 3.17, 'pt_means_total': 1.50,
               'lambda_pt': 1.3333333333333333, 'lambda_st': 1.0,
               'lambda_ft': 2.3333333333333335,
               'lambda_home': {'pt': 1.0, 'st': .4},
               'lambda_away': {'pt': .3333333333333333, 'st': .6}}
        r = S.judge(self.board(), ctx)
        self.assertEqual(r['reading']['label'], 'Ritmo PT alto')
        self.assertIn('Squadre con tempi gol diversi',
                      r['reading']['coherence_notes'])
        self.assertTrue(r['reading']['open'])
        self.assertTrue(r['reading']['ritmo_pt_applied'])
        self.assertEqual([x['label'] for x in r['selections']],
                         ['1 FT', 'Over 3,5 FT', 'Over 1,5 PT'])
        over = r['selections'][2]
        self.assertEqual((over['level'], over['fair'], over['odd']),
                         ('STUDIO', .44, 2.10))
        self.assertEqual(over['relations'], [])
        self.assertIn('Da valutare', over['reason'])
        self.assertIn('Ritmo PT alto', over['reason'])
        alts = {x['label']: x for x in r['alternatives']}
        self.assertEqual(alts['Under 1,5 PT']['level'], 'STUDIO')
        self.assertEqual(alts['Under 1,5 PT']['fair'], .52)
        self.assertIn('partita aperta, ritmo PT alto',
                      alts['Under 1,5 PT']['reason'])
        self.assertNotEqual(r['level'], 'GOLD')

    def test_boundaries_keep_normal_composition(self):
        ctx = {'ft_means_total': 3.17, 'pt_means_total': 1.50,
               'lambda_ft': 2.92}
        # Over below 40%: no swap.
        r = S.judge(self.board(over_fair=.39), ctx)
        self.assertFalse(r['reading']['ritmo_pt_applied'])
        self.assertIn('Under 1,5 PT',
                      [x['label'] for x in r['selections']])
        # 13pp behind the Under: no swap.
        r = S.judge(self.board(under_fair=.53, over_fair=.40), ctx)
        self.assertFalse(r['reading']['ritmo_pt_applied'])
        self.assertIn('Under 1,5 PT',
                      [x['label'] for x in r['selections']])
        # Ritmo PT alto but match not open: no swap.
        r = S.judge(self.board(), {'ft_means_total': 2.6,
                                   'pt_means_total': 1.50,
                                   'lambda_ft': 2.4})
        self.assertEqual(r['reading']['label'], 'Ritmo PT alto')
        self.assertFalse(r['reading']['open'])
        self.assertFalse(r['reading']['ritmo_pt_applied'])
        # Open but no Ritmo PT alto reading: no swap.
        r = S.judge(self.board(), {'ft_means_total': 3.17,
                                   'pt_means_total': 1.20,
                                   'lambda_ft': 2.92})
        self.assertTrue(r['reading']['open'])
        self.assertFalse(r['reading']['ritmo_pt_applied'])
