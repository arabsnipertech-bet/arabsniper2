import json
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
            snap=capture(model,meta,self.at,commitments={})
            model['matrix']['v7']=snap
            self.assertEqual(snap['weight'],.8)
            self.assertEqual(len(snap['triad']),3)
            self.assertEqual(snap['triad']['most_probable']['odd'],1.65)
            from refresh_opportunities import selection_coverage
            board={'matches':[dict(fixture=meta,multimarket=model)]}
            counts=selection_coverage(board,self.at)['counts']
            self.assertEqual(counts['most_probable_quoted'],1)
            self.assertEqual(counts['most_probable_forbidden_st'],0)
            self.assertEqual(counts['recommended_alternative_estimate'],1)
            for role,pick in snap['triad'].items():
                why=pick['choice_explanation']
                self.assertEqual(pick['tier'],'BLU')
                self.assertIn(len(why['factors_triggered']),(2,3))
                if role!='most_probable':
                    self.assertEqual(pick['fallback_level'],3)
                    self.assertIsNone(pick['odd'])
            rows=project_match(dict(fixture=meta,multimarket=model),stamp(self.at))
            self.assertEqual({r['roles'][0] for r in rows if r['roles']},snap['triad'].keys())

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
            self.assertEqual({p['tier'] for p in snap['triad'].values()},{'BLU'})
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
        self.assertTrue(in_band('most_probable',1.5) and in_band('most_probable',2.2))
        self.assertFalse(in_band('recommended_alternative',2.) or in_band('high_odds_shot',3.5))
        rates=dict(home_ft=.8,away_ft=1.2,home_st=.5,away_st=.6)
        gg=calibration_shadow(specification('btts','ft','yes'),rates,.50)
        self.assertEqual(gg['weaker_side_lambda'],.8)
        self.assertLess(gg['shadow_probability'],.50)
        over=calibration_shadow(specification('total','sh','over',2.5),rates,.10)
        under=calibration_shadow(specification('total','sh','under',2.5),rates,.90)
        self.assertAlmostEqual(over['shadow_probability']+under['shadow_probability'],1.)
        day='2026-11-29'
        days=clean_pattern_days({day:{('1',GG):dict(pattern_id='p',odd=5,outcome=1),
                                       ('2',GG):dict(pattern_id='p',odd=3,outcome=0)}},set(),set())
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
