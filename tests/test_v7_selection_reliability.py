"""Window semantics, horizon support and selection safeguards; no outcome fit."""
from copy import deepcopy
from datetime import date, datetime
from pathlib import Path
import json
import importlib.util
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

sys.path[:0] = [str(Path(__file__).parents[1]/'src'), str(Path(__file__).parent)]
from audit_storage import write_store
from test_v7 import assessment, META, AT, FT, HT
from test_v7_surgical_quality import record
from v7_decision import (GG_FT, GOAL, capture, features, complete_prematch_slots,
                         market_history_support, prefer_reliable_half_over)
from v7_learning import deduplicated, market_calibration, run
from v7_archive import ROME, day_path
from v7_probability import BASE_WEIGHT


class MovementWindows(unittest.TestCase):
    def source(self):
        return dict(first_odd=4., odd=4.5, first_observed_at='2026-11-28T09:00:00Z',
            quote_observed_at='2026-11-28T12:00:00Z', bookmaker_id='1',
            prematch_stable=True, quote_status='cached_stable', oci=0.)

    def test_retained_quote_preserves_its_real_opening_movement(self):
        source=self.source();original=deepcopy(source)
        value=features(source,True,'2026-11-28T13:00:00Z')
        self.assertEqual(value['net_delta_pct'],12.5)
        self.assertEqual(value['opening_delta_pct'],12.5)
        self.assertTrue(value['latest_quote_retained'])
        self.assertEqual((value['opening_state'],value['last_leg_state']),('up','missing'))
        self.assertEqual(source,original)

    def test_one_observation_is_not_a_zero_movement(self):
        source=self.source();source.update(odd=4.,first_observed_at=source['quote_observed_at'])
        value=features(source,True,'2026-11-28T13:00:00Z')
        self.assertIsNone(value['net_delta_pct'])
        self.assertEqual(value['opening_state'],'missing')

    def test_two_unchanged_quotes_are_a_measured_zero(self):
        source=self.source();source['odd']=4.
        value=features(source,True,'2026-11-28T13:00:00Z')
        self.assertEqual(value['net_delta_pct'],0.)
        self.assertEqual(value['opening_state'],'stable')

    def test_opening_rise_and_last_drop_stay_distinct(self):
        source=self.source();source['selected_movement']=dict(delta_pct=-3.,
            observed_from='2026-11-28T11:00:00Z',observed_to='2026-11-28T12:00:00Z')
        value=features(source,True,'2026-11-28T13:00:00Z')
        self.assertEqual((value['opening_state'],value['last_leg_state']),('up','down'))
        self.assertEqual((value['net_delta_pct'],value['delta_pct']),(12.5,-3.))
        self.assertEqual(value['oci'],0.,'A historical move cannot manufacture current OCI')

    def test_future_observation_and_unusable_price_do_not_supply_a_trend(self):
        source=self.source();source['quote_observed_at']='2026-11-28T14:00:00Z'
        self.assertIsNone(features(source,True,'2026-11-28T13:00:00Z')['net_delta_pct'])
        self.assertEqual(features(source,False,'2026-11-28T13:00:00Z'),{})


class HorizonAndSlots(unittest.TestCase):
    def test_ft_support_does_not_depend_on_missing_ht_history(self):
        a=deepcopy(assessment())
        for team in a['profiles'].values():team['for_ht']['sample']=0
        self.assertTrue(market_history_support(a,json.loads(FT))['supported'])
        self.assertTrue(market_history_support(a,json.loads(GG_FT))['supported'])
        self.assertFalse(market_history_support(a,json.loads(HT))['supported'])
        self.assertEqual(market_history_support(a,json.loads(FT))['periods'],{'ft':'supported'})

    def test_st_and_joint_periods_require_their_actual_period_evidence(self):
        a=deepcopy(assessment());spec=json.loads(GOAL['over15_sh'])
        self.assertFalse(market_history_support(a,spec)['supported'])
        a['observed_goal_means']={'teams':{s:{'st':{'sample':3}} for s in ('home','away')}}
        self.assertTrue(market_history_support(a,spec)['supported'])
        a['observed_goal_means']['teams']['away']['st']['sample']=0
        self.assertFalse(market_history_support(a,spec)['supported'])

    def test_horizon_admission_changes_no_probability_lambda_price_or_ev(self):
        a=deepcopy(assessment())
        for team in a['profiles'].values():team['for_ht']['sample']=0
        with patch('v7_decision.market_history_support',return_value={'supported':False,'periods':{'ft':'supported','ht':'prior_only'}}):
            baseline=capture(deepcopy(a),META,AT)
        revised=capture(deepcopy(a),META,AT)
        self.assertFalse(baseline['markets'][FT]['supported'])
        self.assertTrue(revised['markets'][FT]['supported'])
        for field in ('raw_rates','statistics','market_projection','rates','weight'):
            self.assertEqual(baseline[field],revised[field],field)
        for key,old in baseline['markets'].items():
            for field in ('raw','statistics','calibrated','fair','odd','ev','ev_low'):
                self.assertEqual(old[field],revised['markets'][key][field],(key,field))
        self.assertEqual(BASE_WEIGHT,.8)

    def test_completion_prefers_a_real_quote_to_an_equally_admissible_estimate(self):
        rows={k:record(json.loads(k),p,odd)[1] for k,p,odd in [(FT,.6,1.8),(GG_FT,.55,1.9)]}
        rows[FT].update(odd=None,ev=None,ev_low=None,model_fair_odd=1/.6)
        triad=dict.fromkeys(('most_probable','recommended_alternative','high_odds_shot'))
        complete_prematch_slots(triad,rows)
        self.assertEqual(triad['most_probable']['market_id'],GG_FT)
        self.assertEqual(triad['most_probable']['odd'],1.9)

    def test_a_more_probable_negative_ev_line_cannot_demote_a_qualified_recommendation(self):
        high,low=GOAL['over25_ht'],GOAL['over15_ht']
        rows={k:record(json.loads(k),p,odd)[1] for k,p,odd in [(high,.4,3.),(low,.5,1.8)]}
        for row in rows.values():row['fair']=1/row['odd']/1.05
        current=dict(market_id=high,probability=.4,tier='GOLD',study_only=False)
        for status in ('recent','cached_stable'):
            with self.subTest(status=status):
                rows[high]['quote']['quote_status']=status
                triad={'recommended_alternative':current};signals={'consigliata':current}
                prefer_reliable_half_over(triad,signals,rows)
                self.assertIs(triad['recommended_alternative'],current)
                self.assertIs(signals['consigliata'],current)


def sample(fid='1',day='2026-11-12',market=FT,**extra):
    return dict(fixture_id=fid,date=day,kickoff=day+'T18:00:00Z',observed_at=day+'T21:00:00Z',
        market=market,outcome=1,raw=.35,statistics=.38,corrected=.4,calibrated=.4,
        fair=.42,v51=.3,variants={},features={},policy_exclusions=[],roles=[],**extra)


class LearningEvidence(unittest.TestCase):
    cutoff=datetime(2026,11,15,1,tzinfo=ROME)

    def test_conflicting_kickoffs_are_excluded_across_all_markets_without_rewriting_history(self):
        rows=[sample(),sample(day='2026-11-13'),sample(market=HT),sample(fid='2')]
        before=deepcopy(rows);result=deduplicated(rows,self.cutoff)
        self.assertEqual([r['fixture_id'] for r in result],['2'])
        self.assertEqual(rows,before)

    def test_future_conflict_is_not_used_to_exclude_a_valid_past_forecast(self):
        good=sample();future=sample(day='2026-11-13');future['observed_at']='2026-11-16T21:00:00Z'
        self.assertEqual(deduplicated([good,future],self.cutoff),[good])

    def test_an_explicit_postmatch_capture_is_not_a_training_forecast(self):
        invalid=sample(captured_at='2026-11-12T18:00:00Z')
        self.assertEqual(deduplicated([invalid],self.cutoff),[])

    def test_pending_conflicting_fixture_also_stays_out_of_learning(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for day,rows in [('2026-11-12',[sample()]),('2026-11-13',[])]:
                write_store(day_path(root,date.fromisoformat(day)),dict(version='arabsniper-v7.0',date=day,
                    counts={'settled':1} if rows else {'pending':1},samples=rows,
                    fixtures={'1':dict(captured_at=day+'T15:00:00Z',kickoff=day+'T18:00:00Z',
                                       observed_at=day+'T21:00:00Z')}))
            original={p:p.read_bytes() for p in root.glob('auditarchive/*')}
            report=run(root,self.cutoff)
            self.assertEqual(report['verified_fixtures'],0)
            self.assertEqual(report['learning_data_quality']['kickoff_conflict_fixtures'],1)
            self.assertFalse(report['update']['applied'])
            self.assertEqual(original,{p:p.read_bytes() for p in original})

    def test_calibration_is_separate_by_market_configuration_and_probability_origin(self):
        rows=[sample(measurement_config_sha256='A'),sample(fid='2',market=HT,measurement_config_sha256='A'),
              sample(fid='3',measurement_config_sha256='B')]
        rows[0].pop('statistics');before=deepcopy(rows)
        report=market_calibration(rows,date(2026,11,15))
        self.assertEqual(len(report['cells']),3)
        cell=report['cells'][FT+'|A']
        self.assertEqual(cell['available']['statistics']['n'],0)
        self.assertEqual(cell['matched_origins']['raw']['n'],0)
        self.assertEqual(cell['available']['calibrated']['n'],1)
        self.assertFalse(report['automatic_promotion'])
        self.assertFalse(report['roi_selection_criterion'])
        self.assertEqual(rows,before)

    def test_archive_keeps_latest_selection_distinct_from_missing_original_official_p(self):
        from test_v7_research_trace import inputs, archive, AT as at
        a,meta=inputs();snapshot=capture(a,meta,at,commitments={});before=deepcopy(snapshot)
        data=archive(snapshot,meta)
        self.assertTrue(data['samples'])
        for row in data['samples']:
            self.assertEqual(row['measurement_config_sha256'],snapshot['measurement']['config_sha256'])
            self.assertEqual(row['model_weight'],snapshot['weight'])
            self.assertEqual(row['statistics'],snapshot['markets'][row['market']]['statistics'])
            self.assertIn(row['selection_population'],('selected','unselected','unavailable'))
        self.assertEqual(snapshot,before)


class ReleasePreflight(unittest.TestCase):
    def test_this_release_reuses_saved_quotes_without_provider_collection(self):
        from refresh_opportunities import cached_refresh_safe
        files=['src/v7_decision.py','src/v7_learning.py','src/v7_archive.py',
            'src/refresh_opportunities.py','scripts/v7-selection-reliability-preflight.py',
            '.github/workflows/policy_tests.yml','tests/test_v7_selection_reliability.py']
        self.assertTrue(cached_refresh_safe(files))
        self.assertFalse(cached_refresh_safe([*files,'src/v7_probability.py']))
        self.assertFalse(cached_refresh_safe([*files,'src/odds_collection.py']))

    def test_replay_uses_the_original_frozen_numbers_and_changes_no_source(self):
        spec=importlib.util.spec_from_file_location('v7_reliability_preflight',
            Path(__file__).parents[1]/'scripts/v7-selection-reliability-preflight.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        from test_v7_research_trace import inputs, AT as at
        a,meta=inputs();snapshot=capture(a,meta,at,commitments={})
        a['matrix']['v7']=snapshot;match={'fixture':meta,'multimarket':a};before=deepcopy(match)
        report=module.compare(match,types.SimpleNamespace(capture=capture))
        self.assertEqual(report['status'],'verified')
        self.assertEqual(match,before)
        snapshot['sha256']='invalid'
        self.assertEqual(module.compare(match,types.SimpleNamespace(capture=capture))['status'],'unverified_snapshot')


if __name__=='__main__':unittest.main()
