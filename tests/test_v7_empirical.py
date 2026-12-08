import json
from copy import deepcopy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from gold_explorer import project_match
from lateral_matrix import market_id, specification
from multimarket_model import stamp
from test_v7 import assessment, META
from v7_decision import capture, GG, GOAL
from v7_learning import clean_pattern_days, summarize_patterns
from v7_patterns import cell, certify
from v7_probability import calibration_shadow
from v7_triad import in_band


class EmpiricalTriad(unittest.TestCase):
    at = '2026-11-30T10:00:00Z'
    start = '2026-11-30T12:00:00Z'

    def test_sparse_today_and_advance_model_selections_reach_explorer(self):
        for start in (self.start,'2026-12-04T12:00:00Z'):
            model=assessment()
            row=model['matrix']['rows'][0]
            row.update(odd=1.65,quote_observed_at=self.at,provider_updated_at=self.at,
                       selected_market_fair_pct=100/(1.65*1.05),bookmakers_count=1)
            model['matrix']['rows']=[row]
            meta=dict(META,kickoff=start)
            rejected=capture(deepcopy(model),meta,self.at,commitments={})
            self.assertLess(rejected['markets'][row['id']]['vs_market_pp'],0)
            self.assertEqual(rejected['triad']['most_probable']['tier'],'NO_BET')
            self.assertIn('Studio',rejected['triad']['most_probable']['no_bet_reason'])
            # Same sparse quote with stronger team rates legitimately reaches Explorer as Studio.
            model['rates']={**model['rates'],'home_ft':1.65,'away_ft':1.65}
            snap=capture(model,meta,self.at,commitments={})
            model['matrix']['v7']=snap
            self.assertEqual(snap['weight'],.8)
            self.assertEqual(len(snap['triad']),3)
            self.assertEqual(snap['field_verdict'],'DATI_INSUFFICIENTI')
            primary=snap['triad']['most_probable']
            self.assertEqual((primary['tier'],primary['decision_origin']),('BLU','STUDIO'))
            self.assertIsNotNone(primary['market_id'])
            for role in ('recommended_alternative','high_odds_shot'):
                self.assertEqual(snap['triad'][role]['tier'],'NO_BET')
                self.assertEqual(snap['triad'][role]['no_bet_reason'],'Nessuna quota in fascia')
            from refresh_opportunities import selection_coverage
            board={'matches':[dict(fixture=meta,multimarket=model)]}
            counts=selection_coverage(board,self.at)['counts']
            self.assertEqual(counts.get('most_probable_quoted',0),1)
            self.assertEqual(counts.get('most_probable_forbidden_st',0),0)
            rows=project_match(dict(fixture=meta,multimarket=model),stamp(self.at))
            role_rows=[r for r in rows if r['roles']]
            by_role={r['roles'][0]:r for r in role_rows}
            self.assertNotEqual(by_role['most_probable']['kind'],'no_offer')
            self.assertEqual(by_role['most_probable']['official_references']['most_probable']['decision_origin'],'STUDIO')
            self.assertTrue(all(by_role[role]['kind']=='no_offer' and by_role[role]['tier']=='NO_BET'
                                for role in ('recommended_alternative','high_odds_shot')))
            self.assertEqual({r['roles'][0] for r in role_rows},set(snap['triad']))

    def test_single_btts_partition_or_under_alone_anchors_the_market(self):
        for spec in (specification('btts','ft','yes'),specification('total','sh','under',1.5)):
            a=assessment()
            row=a['matrix']['rows'][0]
            row.update(id=market_id(spec),spec=spec,odd=1.7,bookmakers_count=1,
                       selected_market_fair_pct=100/(1.7*1.05),
                       quote_observed_at=self.at,provider_updated_at=self.at)
            a['matrix']['rows']=[row]
            snap=capture(a,dict(META,kickoff=self.start),self.at,commitments={})
            self.assertEqual(snap['weight'],.8)
            self.assertEqual(len(snap['triad']),3)
            self.assertTrue(all(p['tier']==('BLU' if p['playable'] else 'NO_BET') for p in snap['triad'].values()))
            if spec['kind']=='btts':
                self.assertEqual(snap['fair_inputs']['derived_totals']['ft']['source'],'same_book_btts')

    def test_no_team_model_but_real_price_retains_coverage(self):
        a=assessment()
        del a['rates']
        only=a['matrix']['rows'][0]
        only.update(quote_observed_at=self.at,provider_updated_at=self.at)
        a['matrix']['rows']=[only]
        snap=capture(a,dict(META,kickoff=self.start),self.at)
        self.assertEqual(snap['statistics_basis'],'league_prior')
        self.assertEqual(len(snap['triad']),3)

    def test_near_zero_sparse_model_still_has_three_documented_estimates(self):
        a=assessment()
        a['matrix']['rows']=[]
        a['rates']=dict(home_ft=1e-8,away_ft=0,home_ht=0,away_ht=0)
        snap=capture(a,dict(META,kickoff=self.start),self.at,commitments={})
        self.assertEqual(snap['statistics_basis_reason'],'below_model_resolution')
        self.assertEqual([p['fallback_level'] for p in snap['triad'].values()],[3,3,3])

    def test_empirical_thresholds_and_opposite_conflict(self):
        source=dict(bookmaker_id=1,odd=4.,selected_margin_pct=5.,selected_market_fair_pct=100/(4*1.05))
        row=dict(odd=4.,statistics=.35,fair=.24,opposite_conflict_flag=False,
                 features=dict(margin_pct=5.,without_peak_pct=80.,bookmakers_count=2,
                               oci_state='neutral',oci=0,persistence=.5,paired_books=2,reversal=False))
        history=cell(25,10,100)
        level=lambda:certify(row,source,history)['tier']
        self.assertEqual(level(),'PLATINUM')
        for k,v in (('persistence',1.),('oci',50),('reversal',True),('oci_state','historical')):
            with patch.dict(row['features'],{k:v}):
                self.assertEqual(level(),'GOLD')
        for k,v in (('bookmakers_count',1),('without_peak_pct',79.99)):
            with patch.dict(row['features'],{k:v}):
                self.assertEqual(level(),'BLU')
        row['opposite_conflict_flag']=True
        self.assertEqual(level(),'BLU')
        row['opposite_conflict_flag']=False
        for n,gap,tier in ((19,20,'BLU'),(20,3.99,'BLU'),(20,4,'GOLD'),(25,7.99,'GOLD'),(25,8,'PLATINUM')):
            with patch.dict(history,pattern_sample_n=n,pattern_hit_margin_pp=gap):
                self.assertEqual(level(),tier)
        with patch.dict(row,odd=3.49), patch.dict(history,pattern_hit_margin_pp=8.99):
            self.assertEqual(level(),'GOLD')

    def test_price_bands_shadow_and_aggregation(self):
        for role, low, high in [('most_probable',1.45,2.15),('recommended_alternative',1.85,3.5)]:
            self.assertTrue(in_band(role,low) and in_band(role,high))
            self.assertFalse(in_band(role,low-.01) or in_band(role,high+.01))
        self.assertTrue(in_band('high_odds_shot',3.) and in_band('high_odds_shot',22.))
        self.assertFalse(in_band('high_odds_shot',2.99))
        rates=dict(home_ft=.8,away_ft=1.2,home_st=.5,away_st=.6)
        gg=calibration_shadow(specification('btts','ft','yes'),rates,.50)
        self.assertEqual(gg['weaker_side_lambda'],.8)
        self.assertLess(gg['shadow_probability'],.50)
        over=calibration_shadow(specification('total','sh','over',2.5),rates,.10)
        under=calibration_shadow(specification('total','sh','under',2.5),rates,.90)
        self.assertAlmostEqual(over['shadow_probability']+under['shadow_probability'],1.)
        day='2026-11-29'
        days=clean_pattern_days({day:{('1',GG):dict(pattern_id='p',odd=5,outcome=1),
                                       ('2',GG):dict(pattern_id='p',odd=3,outcome=0)}},set())
        summary=summarize_patterns({day:days[day]},stamp(self.at).date())[GG]['p']
        self.assertEqual((summary['pattern_sample_n'],summary['pattern_hit_rate_pct'],
                          summary['pattern_break_even_pct'],summary['pattern_hit_margin_pp']),(2,50,25,25))

    def test_triad_only_release_reuses_prices_but_model_changes_recollect(self):
        from refresh_opportunities import cached_refresh_safe
        files=['src/v7_triad.py','src/refresh_opportunities.py','.github/workflows/policy_tests.yml',
               'tests/test_v7_empirical.py','scripts/check-v7-empirical.py']
        self.assertTrue(cached_refresh_safe(files))
        self.assertFalse(cached_refresh_safe(files+['src/statistics_first.py']))
        self.assertFalse(cached_refresh_safe(files+['src/odds_collection.py']))

    def test_partial_day_keeps_only_individually_settled_contracts(self):
        from v7_learning import clean_pattern_day
        fixture = dict(status='settled', kickoff=self.start, captured_at=self.at,
                       observed_at='2026-11-30T15:00:00Z', forecast_sha256='verified',
                       result=dict(status='FT', home_ft=2, away_ft=2, home_ht=1, away_ht=1),
                       pattern_proposals={GG:dict(odd=4., pattern_id='a+b+c', outcome=1)})
        data = dict(date='2026-11-30', incomplete_fixtures=1, rejected_forecasts=1,
                    fixtures={'1':fixture, '2':dict(fixture,status='pending'),
                              '3':dict(fixture,pattern_proposals={GG:dict(odd=4.,pattern_id='a+b',outcome=0)})})
        self.assertEqual(clean_pattern_day(data, stamp('2026-12-01T00:00:00Z')),
                         {('1', GG):dict(odd=4.,pattern_id='a+b',outcome=1)})

    def test_verified_seed_and_private_overlap(self):
        from v7_learning import seed_days
        from v7_patterns import proposal_key
        seed = seed_days()
        self.assertEqual(sum(r[0] for group in seed['2026-11-14'].values() for r in group.values()), 326)
        self.assertEqual(len({(m,p) for day in seed.values() for m,g in day.items() for p in g}), 67)
        day = '2026-11-14'
        pick = dict(odd=4., pattern_id='a+b', outcome=1)
        source = {day:{proposal_key(day,'1',GG):[GG,'a+b',1,4.]}}
        with patch('v7_learning.seed_catalogue', return_value={'proposals':source}):
            private = {day:{('1',GG):pick, ('2',GG):pick}}
            self.assertEqual(clean_pattern_days(private,set())[day][GG]['a+b'],[2,2,8.])
            self.assertEqual(clean_pattern_days(private,{'1'})[day][GG]['a+b'],[1,1,4.])
            private[day][('1',GG)] = dict(pick, odd=3.)
            self.assertEqual(clean_pattern_days(private,set())[day][GG]['a+b'],[1,1,4.])

    def test_under_second_half_never_enters_primary(self):
        for spec in [specification('btts','sh','no'), *(specification('total','sh','under',line)
                                                      for line in (.5,1.5,2.5,3.5,4.5))]:
            a=assessment()
            source=a['matrix']['rows'][0]
            source.update(spec=spec,id=market_id(spec),odd=1.6,quote_observed_at=self.at,provider_updated_at=self.at)
            a['matrix']['rows']=[source]
            snap=capture(a,dict(META,kickoff=self.start),self.at)
            self.assertNotEqual(snap['triad']['most_probable']['market_id'],source['id'])
            self.assertEqual(len(snap['triad']),3)
            # The production refresh counter must also detect a violating older board.
            from refresh_opportunities import selection_coverage
            model={'matrix':{'v7':dict(snap,triad={'most_probable':dict(market_id=source['id'])})}}
            before=selection_coverage({'matches':[dict(fixture=dict(META,kickoff=self.start),multimarket=model)]},self.at)
            self.assertEqual(before['counts']['most_probable_forbidden_st'],1)


class StrictSlotElection(unittest.TestCase):
    @staticmethod
    def market(odd, probability=.60, margin=8.):
        return dict(odd=odd,calibrated=probability,model_fair_odd=1/probability,
                    features=dict(margin_pct=margin,without_peak_pct=88.))

    def test_price_tiers_tactical_preference_and_exact_boundaries(self):
        from v7_decision import strict_slot_choices, GG, GOAL, RESULTS, UNDER35_FT, UNDER15_PT
        rates=dict(home_ht=.65,away_ht=.65,home_ft=1.4,away_ft=1.2)
        options=lambda role,rows:strict_slot_choices(role,rows,rates,1.70)
        rows={GOAL['over15_ht']:self.market(2.25,.49,10),GOAL['over25_ft']:self.market(2.6,.58,4),
              RESULTS['2']:self.market(8.,.8),UNDER35_FT:self.market(9.),RESULTS['x']:self.market(12.)}
        rec=options('recommended_alternative',rows)
        self.assertEqual(rec[0][2],GOAL['over15_ht'])
        self.assertNotIn(UNDER35_FT,[v[2] for v in rec])
        self.assertNotIn(RESULTS['x'],[v[2] for v in rec])
        rows[GG]=self.market(5.,.20)
        self.assertEqual(options('high_odds_shot',rows)[0][2],RESULTS['2'])
        rows[GG]['calibrated']=.19999
        self.assertNotIn(GG,[v[2] for v in options('high_odds_shot',rows)])
        rows={UNDER35_FT:self.market(1.8),UNDER15_PT:self.market(1.8)}
        self.assertEqual(options('most_probable',rows),[])
        rates.update(home_ft=1.39,home_ht=.49)
        self.assertEqual({v[2] for v in options('most_probable',rows)},set(rows))

    def test_priority_outranks_reserves_and_ignores_offlist_shots(self):
        from v7_decision import strict_triad, compatible, RESULTS, GG, GOAL, UNDER35_FT
        rates=dict(home_ht=.7,away_ht=.65,home_ft=1.3,away_ft=1.2)
        records={GG:self.market(4.,.21),RESULTS['x']:self.market(20.,.8),
                 GOAL['over25_ft']:self.market(1.61,.46),UNDER35_FT:self.market(2.19,.96),
                 GOAL['over15_ht']:self.market(2.5,.38),GOAL['over25_sh']:self.market(12.,.7)}
        for line in (.5,1.5,2.5):
            key=market_id(specification('total','sh','under',line))
            records[key]=self.market(4.1)
        triad=strict_triad(records,rates,None)
        self.assertEqual([v[2] for v in triad],[GOAL['over25_ft'],GOAL['over15_ht'],GOAL['over25_sh']])
        self.assertTrue(compatible(*(v[2] for v in triad)))

    def test_under_primary_excludes_same_period_over_even_when_scores_overlap(self):
        from v7_decision import strict_triad, UNDER35_FT, GOAL, RESULTS, GG
        rates=dict(home_ht=.50,away_ht=.50,home_ft=1.2,away_ft=1.1)
        rows={UNDER35_FT:self.market(1.80), GOAL['over25_ft']:self.market(2.50),
              GOAL['over15_ht']:self.market(2.21),RESULTS['2']:self.market(5.,.27),GG:self.market(6.,.20)}
        chosen=strict_triad(rows,rates,1.56)
        self.assertEqual([x[2] for x in chosen[:2]],[UNDER35_FT,GOAL['over15_ht']])

class LinearElectionTests(unittest.TestCase):
    def election(self, ft=3, shot=6, ev=-.02, certified=False, alternate=True):
        from v7_decision import linear_election, UNDER25_FT, UNDER15_PT, RESULTS
        def row(odd, probability, ev):
            return dict(odd=odd, calibrated=probability, fair=probability, ev=ev, model_fair_odd=1/probability,
                        features=dict(margin_pct=5.,without_peak_pct=88))
        over35 = GOAL['over35_ft']
        rows = {GOAL['over25_ft']:row(1.7,.64,.088),over35:row(2.4,.42,ev),
                UNDER25_FT:row(1.4,.67,-.06),UNDER15_PT:row(1.65,.62,.023),
                RESULTS['2']:row(shot,.22,.10)}
        if alternate:rows[GOAL['over15_sh']]=row(2.2,.36,-.03)
        rates = dict(home_ft=ft/2,away_ft=ft/2,home_ht=.65,away_ht=.65)
        return list(linear_election(rows,rates,None,{over35} if certified else set()))

    def test_closed_and_nested_risk(self):
        from v7_decision import UNDER25_FT, UNDER15_PT
        self.assertTrue(all(r[3] in (UNDER25_FT,UNDER15_PT) and r[4] for r in self.election(ft=2.39)))
        self.assertEqual(self.election()[1][3],GOAL['over15_sh'])
        self.assertEqual(self.election(ev=0)[1][3],GOAL['over35_ft'])
        self.assertEqual(self.election(certified=True)[1][3],GOAL['over35_ft'])
        self.assertIsNotNone(self.election(alternate=False)[1][4])

    def test_ft_combo_and_second_half_priorities(self):
        from v7_decision import BOTH_GOALS, GG_FT, linear_election
        rates = dict(home_ft=1.5, away_ft=1.5, home_ht=.7, away_ht=.6)
        over, pt, st = (GOAL[k] for k in ('over25_ft', 'over15_ht', 'over15_sh'))
        def pick(rows):
            return [r[3] for r in linear_election(rows,rates,None,set())]
        market = StrictSlotElection.market
        rows = {over:market(1.49,.62), BOTH_GOALS:market(1.8,.55), st:market(2.,.8)}
        self.assertEqual(pick(rows)[:2], [BOTH_GOALS, st])
        rows[over]['odd'] = 1.50
        self.assertEqual(pick(rows)[0], over)
        rows = {over:market(1.7,.6), pt:market(2.4,.4), GG_FT:market(2.1,.42), st:market(2.2,.8)}
        self.assertEqual(pick(rows)[:2], [over, pt])
        rows[pt].update(ev=-.12, opposite_ev=.1)
        self.assertEqual(pick(rows)[1], GG_FT)
        rates.update(home_ht=.55,away_ht=.55)
        rows[pt].update(ev=.05)
        self.assertEqual(pick(rows)[1], GG_FT)
        del rows[GG_FT]
        self.assertEqual(pick(rows)[1], st)

    def test_unused_ft_at_recommended_lower_boundary_beats_second_half(self):
        from v7_decision import RESULTS, linear_election
        market = StrictSlotElection.market
        rates = dict(home_ft=1.5, away_ft=1.5, home_ht=.55, away_ht=.55)
        over, st = GOAL['over25_ft'], GOAL['over15_sh']
        rows = {RESULTS['1']:market(1.7,.75), over:market(1.85,.55), st:market(2.0,.90)}
        for odd, expected in ((1.85,over),(1.84,st)):
            rows[over]['odd'] = odd
            slots = list(linear_election(rows,rates,None,set()))
            self.assertEqual([slot[3] for slot in slots[:2]], [RESULTS['1'],expected])

    def test_recommended_over35_requires_high_lambda_and_nonnegative_edge(self):
        from v7_decision import linear_election
        over, st = GOAL['over35_ft'], GOAL['over15_sh']
        rows = {over:dict(StrictSlotElection.market(2.6,.4), fair=.4),
                st:StrictSlotElection.market(2.2,.55)}
        def recommended(ft):
            rates = dict(home_ft=ft/2,away_ft=ft/2,home_ht=.6,away_ht=.6)
            return list(linear_election(rows,rates,None,set()))[1][3]
        self.assertEqual(recommended(2.65), over)
        self.assertEqual(recommended(2.64), st)
        for fair in (.401,None):
            rows[over]['fair'] = fair
            self.assertEqual(recommended(3), st)

    def test_shot_result_cap_is_inclusive(self):
        from v7_decision import RESULTS
        self.assertEqual(self.election(shot=7.50)[2][3:5],(RESULTS['2'],None))
        picks=self.election(shot=7.51,alternate=False)
        self.assertEqual(picks[2][3:5],(None,'Quota fuori fascia'))
        self.assertEqual(picks[1][3:5],(None,'Nessuna quota in fascia'))

    def test_extreme_result_replacements_require_book_statistics_and_market_fair(self):
        from v7_decision import RESULTS, linear_election
        rates = dict(home_ft=1.6, away_ft=1.5, home_ht=.7, away_ht=.6)
        over = GOAL['over25_sh']
        for result in (RESULTS['1'], RESULTS['2']):
            rows = {key:dict(StrictSlotElection.market(odd, p), supported=True,
                             fair=p, quote={'bookmaker_id': 1})
                    for key,odd,p in ((result,50.,.25),(GG,3.50,.25),(over,5.,.40))}
            def shot():
                return list(linear_election(rows,rates,None,set()))[-1][3:5]
            self.assertEqual(shot(),(GG,None))
            for changes in ({'odd':6.50}, {'odd':6.51}, {'odd':3.49}, {'fair':.251},
                            {'fair':None}, {'supported':False}, {'quote':None}):
                with self.subTest(result=result, changes=changes), patch.dict(rows[GG],changes):
                    expected = GG if changes == {'odd':6.50} else over
                    self.assertEqual(shot(),(expected,None))
            del rows[GG]
            with patch.dict(rows[over],fair=None):
                self.assertEqual(shot(),(None,'Quota fuori fascia'))
            rows[GOAL['over35_ft']] = rows.pop(over)
            self.assertEqual(shot(),(GOAL['over35_ft'],None))

class ExecutablePriceTests(unittest.TestCase):
    def test_isolated_price_uses_an_actual_book_and_one_book_remains_valid(self):
        from matrix_quotes import executable_offers
        for odds, expected in [([22],22),([15,22],15),([14,15,22],15),([15,16,18],18),([15,22,22],22)]:
            prices = [dict(odd=odd,bookmaker_id=i) for i,odd in enumerate(odds)]
            chosen = max(executable_offers(prices),key=lambda p:p['odd'])
            self.assertEqual(chosen,prices[odds.index(expected)])

class VisselKobeRegression(unittest.TestCase):
    def test_vissel_kobe_newcastle_jets_extreme_away_is_excluded(self):
        from matrix_quotes import executable_offers
        from v7_decision import RESULTS, linear_election
        # Public prematch card: FT lambda 3.82, PT 1.64, away P 6.2%.
        # Bookmaker panels below exercise both an isolated and a supported 22.
        rates = dict(home_ft=3.12, away_ft=.70, home_ht=1.30, away_ht=.34)
        for prices, expected in [([15.,15.,22.],15.),([21.,22.,22.],22.)]:
            offers = [dict(odd=price,bookmaker_id=i) for i,price in enumerate(prices)]
            away = max(o['odd'] for o in executable_offers(offers))
            self.assertEqual(away,expected)
            records = {GOAL['over15_sh']:StrictSlotElection.market(1.53,.640),
                       RESULTS['2']:StrictSlotElection.market(away,.062)}
            slots = {role:(key,reason) for role,_,key,_,reason,_ in linear_election(records,rates,1.15,set())}
            self.assertEqual(slots['recommended_alternative'],(None,'Nessuna quota in fascia'))
            self.assertEqual(slots['high_odds_shot'],(None,'Quota fuori fascia'))
