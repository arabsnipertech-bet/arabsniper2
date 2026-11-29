"""Grades need value and genuine prices, never an OCI threshold or replay."""
from copy import deepcopy
from datetime import timedelta
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path[:0] = [str(Path(__file__).parents[1]/'src'),str(Path(__file__).parent)]
from lateral_matrix import market_id, specification
from multimarket_model import fair, stamp
from quote_cache import mark_stable, remember, restore
from selected_qualification import (EVIDENCE_ID,POLICY_ID,evaluate_selected,current_tier,
                                     premium_until,price_corroboration,current_pick)
from v7_decision import TRIAD_LIMITS, capture
from v7_probability import VERSION

AT='2026-11-29T10:00:00Z'
KICKOFF='2026-11-29T18:00:00Z'
FIRST='2026-11-29T09:00:00Z'
LAST='2026-11-29T09:30:00Z'


def case():
    spec=specification('btts','ft','yes');key=market_id(spec)
    odds={'yes':2.1,'no':1.8};probabilities,margin=fair(odds)
    points=[dict(bookmaker_id='1',bet_id=8,spec=spec,complete=True,odds=dict(odds),
                 provider_updated_at=at,observed_at=at) for at in (FIRST,LAST)]
    source=dict(id=key,spec=spec,quality='supported',v7_supported=True,probability_model=VERSION,
        odd=2.1,first_odd=2.1,bookmaker_id='1',bookmaker='A',bet_id=8,quote_executable=True,
        provider_updated_at=LAST,quote_observed_at=LAST,quote_status='recent',
        statistical_pct=55.,ev_pct=15.5,ev_low_pct=5.,win_weight=.55,loss_weight=.45,selected_margin_pct=margin,
        selected_market_fair_pct=100*probabilities['yes'],sensitivity_weights=[[.55,.45],[.5,.5]],
        price_observation_evidence=dict(id=EVIDENCE_ID,source_market_id=key,spec=spec,observations=points))
    mark_stable(source,KICKOFF)
    record=dict(source_market_id=key,odd=2.1,calibrated=.55,statistics=.55,ev=.155,ev_low=.05,
        supported=True,quote={k:source[k] for k in ('bookmaker_id','quote_observed_at','provider_updated_at')})
    pick=dict(market_id=key,source_market_id=key,odd=2.1,probability=.55,tier='BLU',study_only=True)
    sensitivity=dict(complete=True,scenarios=1,verified_contexts=1)
    return pick,record,source,sensitivity


def qualify(pick,record,source,sensitivity,at=AT,coherent=True):
    return evaluate_selected('most_probable',pick,record,source,at,KICKOFF,sensitivity,TRIAD_LIMITS,coherent)


class SelectedQualification(unittest.TestCase):
    def test_adapter_retains_genuine_complete_price_points_without_restamping(self):
        from matrix_quotes import analyse_prices, partition
        _,record,source,_=case()
        original=deepcopy(source)
        group,token,_=partition(source['spec'])
        def offer(book,clock):
            return dict(bookmaker_id=book,bookmaker='Book '+book,bet_id=8,complete=True,
                group=group,token=token,odd=2.1,first_odd=2.1,first_at=FIRST,
                observed_at=clock,provider_updated_at=clock,odds={'yes':2.1,'no':1.8},
                trace=[dict(odds={'yes':2.1,'no':1.8},provider_updated_at=t,observed_at=t)
                       for t in (FIRST,clock)])
        source.update(family='btts',period='ft')
        analyse_prices(source,[offer('1',LAST),offer('2','2026-11-29T09:15:00Z')],AT,KICKOFF,True)
        points=source['price_observation_evidence']['observations']
        self.assertEqual(len(points),3)
        self.assertTrue(all(p['provider_updated_at']==p['observed_at']!=AT and p['complete'] for p in points))
        self.assertEqual({p['bookmaker_id'] for p in points},{'1','2'})
        self.assertEqual(source['odd'],original['odd'])
        proof=price_corroboration(record,source,AT,KICKOFF,2.)
        self.assertTrue(proof['confirmed'])

    def test_oci_direction_size_missing_and_perfect_persistence_never_grant_or_veto_a_grade(self):
        pick,record,source,sensitivity=case();original=deepcopy((pick,record,source,sensitivity))
        for oci in (None,-80.,0.,35.,50.,90.):
            candidate=deepcopy(source);candidate.update(oci=oci,selected_movement={'persistence':1.})
            result=qualify(pick,record,candidate,sensitivity)
            self.assertEqual(result['tier'],'PLATINUM',result)
            self.assertEqual(result['oci_role'],'descriptive_only')
        self.assertEqual((pick,record,source,sensitivity),original)

    def test_gold_needs_fresh_quoted_value_but_no_observable_movement(self):
        pick,record,source,sensitivity=case()
        source['price_observation_evidence']['observations']=source['price_observation_evidence']['observations'][-1:]
        result=qualify(pick,record,source,sensitivity)
        self.assertEqual(result['tier'],'GOLD',result)
        self.assertIn('price_corroboration_missing',result['platinum_reasons'])
        record['ev_low']=.019
        self.assertEqual(qualify(pick,record,source,sensitivity)['tier'],'BLU')

    def test_platinum_requires_pre_market_value_and_fully_verified_sensitivity(self):
        pick,record,source,sensitivity=case()
        record['statistics']=.45
        self.assertEqual(qualify(pick,record,source,sensitivity)['tier'],'GOLD')
        record['statistics']=.55;sensitivity['complete']=False
        self.assertEqual(qualify(pick,record,source,sensitivity)['tier'],'GOLD')

    def test_two_distinct_books_work_without_an_oci_or_price_drop(self):
        pick,record,source,sensitivity=case()
        points=source['price_observation_evidence']['observations']
        points[0]=deepcopy(points[-1]);points[0]['bookmaker_id']='2'
        points[0]['odds']={'yes':2.05,'no':1.8}
        result=qualify(pick,record,source,sensitivity)
        self.assertEqual(result['tier'],'PLATINUM',result)
        self.assertEqual(result['price_corroboration']['books'],2)

    def test_cache_rereads_and_partial_or_wrong_market_evidence_cannot_confirm_a_price(self):
        pick,record,source,sensitivity=case()
        for patch_point in ({'provider_updated_at':LAST}, {'complete':False},
                            {'spec':specification('btts','ht','yes')}, {'bet_id':34},
                            {'provider_updated_at':'2026-11-29T11:00:00Z'},
                            {'odds':{'yes':2.1}}, {'odds':{'yes':2.,'no':1.8}}):
            with self.subTest(patch_point=patch_point):
                candidate=deepcopy(source)
                candidate['price_observation_evidence']['observations'][0].update(patch_point)
                self.assertEqual(qualify(pick,record,candidate,sensitivity)['tier'],'GOLD')

    def test_identity_opposite_role_and_data_quality_still_reject_a_promotion(self):
        for kind in ('price','probability','opposite','history','future','coherence'):
            with self.subTest(kind=kind):
                pick,record,source,sensitivity=case()
                if kind=='price':pick['odd']=2.2
                elif kind=='probability':pick['probability']=.9
                elif kind=='opposite':record['opposite_conflict_flag']=True
                elif kind=='history':source['v7_supported']=False
                elif kind=='future':source['provider_updated_at']='2026-11-29T11:00:00Z'
                result=qualify(pick,record,source,sensitivity,coherent=kind!='coherence')
                self.assertEqual(result['tier'],'BLU',result)

    def test_expiry_demotes_platinum_to_gold_then_blu_and_keeps_historical_badges(self):
        pick,record,source,sensitivity=case()
        source['price_observation_evidence']['observations'][0].update(
            provider_updated_at='2026-11-29T08:45:00Z',observed_at='2026-11-29T08:45:00Z')
        proof=qualify(pick,record,source,sensitivity)
        self.assertEqual(proof['gold_valid_until'],'2026-11-29T15:00:00+00:00')
        self.assertEqual(proof['platinum_valid_until'],'2026-11-29T14:45:00+00:00')
        pick.update(tier='PLATINUM',selected_qualification=proof,study_only=False)
        self.assertEqual(current_pick(pick,'2026-11-29T14:50:00Z')['tier'],'GOLD')
        expired=current_pick(pick,'2026-11-29T15:00:00Z')
        self.assertEqual(expired['tier'],'BLU');self.assertEqual(expired['odd'],pick['odd'])
        self.assertEqual(pick['tier'],'PLATINUM')
        self.assertEqual(current_pick(pick,'2026-11-30T10:00:00Z',historical=True)['tier'],'PLATINUM')

    def test_new_price_evidence_survives_cache_restore_without_new_observation_times(self):
        pick,record,source,sensitivity=case();remember(source)
        preserved=deepcopy(source['price_observation_evidence'])
        restored=dict(source,odd=None,quote_status='missing',price_observation_evidence=None)
        self.assertTrue(restore(restored,AT,KICKOFF,True))
        self.assertEqual(restored['price_observation_evidence'],preserved)
        self.assertEqual(restored['quote_observed_at'],LAST)

    def test_post_selection_qualification_changes_no_market_price_probability_or_lambda(self):
        from test_v7 import assessment, META, AT as OLD_AT
        a=deepcopy(assessment())
        with patch('v7_decision.evaluate_selected',return_value=dict(tier='BLU',gold_reasons=['baseline'],platinum_reasons=['baseline'])):
            baseline=capture(deepcopy(a),META,OLD_AT)
        candidate=capture(deepcopy(a),META,OLD_AT)
        self.assertEqual({r:tuple(p.get(k) for k in ('market_id','source_market_id','odd','probability','ev')) if p else None
                          for r,p in baseline['triad'].items()},
                         {r:tuple(p.get(k) for k in ('market_id','source_market_id','odd','probability','ev')) if p else None
                          for r,p in candidate['triad'].items()})
        for field in ('raw_rates','statistics','market_projection','rates','weight'):
            self.assertEqual(baseline[field],candidate[field])
        for key,row in baseline['markets'].items():
            self.assertEqual({k:row.get(k) for k in ('raw','statistics','calibrated','fair','odd','ev','ev_low')},
                             {k:candidate['markets'][key].get(k) for k in ('raw','statistics','calibrated','fair','odd','ev','ev_low')})


if __name__=='__main__':unittest.main()
