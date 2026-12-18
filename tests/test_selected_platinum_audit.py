"""Exercise the publication journal with genuine selected-price qualification.

Synthetic fixtures; no provider access and no legacy OCI exception is added.
"""
from copy import deepcopy
import json
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path[:0] = [str(Path(__file__).parents[1]/'src'),str(Path(__file__).parent)]
from audit_journal import capture_policies
from audit_storage import read_store, write_store
from gold_competitions import SCOPE_ID
from lateral_matrix import MODEL_ID
from platinum_audit import capture, report
from platinum_policy import POLICY_ID as FLOW_POLICY, evaluate as legacy_evaluate
from selected_qualification import POLICY_ID, evaluate_selected
from v7_patterns import POLICY as EMPIRICAL_POLICY, cell, certify_triad
from test_selected_qualification import case, AT, KICKOFF
from v7_decision import TRIAD_LIMITS, fingerprint
from v7_probability import VERSION


def fixture():
    pick,record,source,sensitivity = case()
    key = pick['market_id']
    proof = evaluate_selected('most_probable',pick,record,source,AT,KICKOFF,sensitivity,TRIAD_LIMITS,True)
    assert proof['tier'] == 'PLATINUM'
    pick.update(tier='PLATINUM',study_only=False,observation_only=False,selected_qualification=proof)
    record.update(tier='PLATINUM',selected_qualification=proof)
    snapshot = dict(version=VERSION,status='published',fixture_id='701',kickoff=KICKOFF,captured_at=AT,
        selected_badge_policy=POLICY_ID,sensitivity=sensitivity,markets={key:record},
        triad=dict(most_probable=pick,recommended_alternative=None,high_odds_shot=None),
        signals=dict(platinum=pick),tier='PLATINUM',horizon='FT',niche_id=None,badge='★ PLATINUM')
    snapshot['sha256'] = fingerprint(snapshot)
    return dict(gold_scope=dict(policy_id=SCOPE_ID,allowed=True),
        fixture=dict(fixture_id=701,kickoff=KICKOFF,status_short='NS',home='QA Casa',away='QA Ospite',
                     country='Italy',league='Serie A'),
        multimarket=dict(model_id=MODEL_ID,captured_at=AT,matrix=dict(rows=[source],v7=snapshot,
            platinum_policy=dict(id=FLOW_POLICY,evaluated_at=AT,published_market_id=key,best_market_id=None),
            opportunity_policy=dict(id='gold-goals-v6.1',evaluated_at=AT,best_market_id=None))))


def resign(match):
    snap = match['multimarket']['matrix']['v7']
    snap['sha256'] = fingerprint({k:v for k,v in snap.items() if k != 'sha256'})


class SelectedPlatinumAudit(unittest.TestCase):
    def test_new_platinum_is_validated_under_its_saved_policy_without_legacy_oci(self):
        match = fixture(); original = deepcopy(match)
        source = match['multimarket']['matrix']['rows'][0]
        self.assertFalse(legacy_evaluate(source,AT)['eligible'])
        store = {}
        self.assertTrue(capture(store,match,AT))
        frozen = deepcopy(store)
        snapshot = store['fixtures']['701']['snapshots'][0]
        self.assertEqual(snapshot['policy_id'],POLICY_ID)
        self.assertEqual(snapshot['legacy_flow_policy_id'],FLOW_POLICY)
        self.assertEqual(snapshot['forecast_sha256'],match['multimarket']['matrix']['v7']['sha256'])
        self.assertEqual(snapshot['choice']['odd'],2.1)
        self.assertEqual(snapshot['choice']['price_observation_evidence'],source['price_observation_evidence'])
        self.assertEqual(len(snapshot['selected_choices']),1)
        self.assertFalse(capture(store,match,AT))
        self.assertEqual(match,original);self.assertEqual(store,frozen)
        self.assertEqual(report(store,AT)['snapshot_policy_ids'],[POLICY_ID])

    def test_empirical_two_engine_platinum_reproduces_generation_proof(self):
        pick,record,source,sensitivity = case(); key = pick['market_id']
        record.update(fair=.50,statistics=.55,ev=.10,vs_market_pp=5.,two_track_convergent=True,
            decision_basis='CONVERGENZA',decision_spec=source['spec'],
            two_engines=dict(policy_id='two-engines-test',label_id='both',penalties=[]),
            features=dict(bookmakers_count=2,without_peak_pct=90.,margin_pct=5.,oci=10.,
                          oci_state='current',persistence=.5,paired_books=2,reversal=False))
        history = cell(10,6,21.)
        decision = dict(decision_basis='CONVERGENZA',two_engines=record['two_engines'],
                        independent_tracks=dict(market={},field={}))
        proof = {**history, **certify_triad(record,source,history,'CONVERGENZA_AB',decision),
                 'evaluated_at':AT,'gold_valid_until':KICKOFF,'platinum_valid_until':KICKOFF,
                 'decision_origin':'CONVERGENZA_AB'}
        self.assertEqual(proof['tier'],'PLATINUM',proof)
        explanation = dict(policy_id=EMPIRICAL_POLICY,price_basis='bookmaker',
            decision_basis='CONVERGENZA',decision_origin='CONVERGENZA_AB',
            independent_tracks=decision['independent_tracks'],certification=proof)
        pick.update(tier='PLATINUM',study_only=False,observation_only=False,
                    selected_qualification=proof,choice_explanation=explanation)
        record.update(tier='PLATINUM',selected_qualification=proof,choice_explanation=explanation)
        snapshot = dict(version=VERSION,status='published',fixture_id='701',kickoff=KICKOFF,captured_at=AT,
            selected_badge_policy=EMPIRICAL_POLICY,sensitivity=sensitivity,markets={key:record},
            triad=dict(most_probable=pick,recommended_alternative=None,high_odds_shot=None),
            signals=dict(platinum=pick),tier='PLATINUM')
        snapshot['sha256'] = fingerprint(snapshot)
        match = dict(gold_scope=dict(policy_id=SCOPE_ID,allowed=True),
            fixture=dict(fixture_id=701,kickoff=KICKOFF,status_short='NS',home='QA Casa',away='QA Ospite',country='Italy',league='Serie A'),
            multimarket=dict(model_id=MODEL_ID,captured_at=AT,matrix=dict(rows=[source],v7=snapshot,
                platinum_policy=dict(id=EMPIRICAL_POLICY,evaluated_at=AT,published_market_id=key))))
        self.assertTrue(capture({},match,AT))

    def test_full_policy_freeze_archives_the_new_badge_and_exact_v7_snapshot_offline(self):
        match = fixture(); original = deepcopy(match)
        with tempfile.TemporaryDirectory() as directory, patch.object(socket.socket,'connect',side_effect=AssertionError('No network')):
            root = Path(directory)
            write_store(root/'data/arab_quote_day1.json',dict(date='2026-11-29',matches=[match]))
            paths = capture_policies(root,AT)
            self.assertEqual(len(paths),1)
            journal = read_store(paths[0])
            saved = journal['platinum']['fixtures']['701']['snapshots'][0]
            self.assertEqual(saved['policy_id'],POLICY_ID)
            updates = list(journal['analysis_updates'].values())
            self.assertEqual(len(updates),1)
            self.assertEqual(updates[0]['multimarket']['matrix']['v7'],original['multimarket']['matrix']['v7'])
            self.assertEqual(read_store(root/'data/arab_quote_day1.json')['matches'][0],original)

    def test_equivalent_rome_and_utc_clocks_are_valid_but_a_changed_decision_time_is_not(self):
        match = fixture(); snapshot = match['multimarket']['matrix']['v7']
        proof = snapshot['triad']['most_probable']['selected_qualification']
        proof['evaluated_at'] = '2026-11-29T11:00:00+01:00'
        resign(match)
        self.assertTrue(capture({},match,AT))
        proof['evaluated_at'] = '2026-11-29T11:01:00+01:00'
        resign(match)
        with self.assertRaises(ValueError):capture({},match,AT)

    def test_corrupt_source_evidence_seal_signal_or_published_id_still_blocks_publication(self):
        for kind in ('seal','price','missing_source','one_observation','proof','signal','published'):
            with self.subTest(kind=kind):
                match = fixture(); matrix = match['multimarket']['matrix']; saved = matrix['v7']
                source = matrix['rows'][0]; pick = saved['triad']['most_probable']
                if kind == 'seal':saved['sha256'] = '0'*64
                elif kind == 'price':source['odd'] = 99
                elif kind == 'missing_source':matrix['rows'] = []
                elif kind == 'one_observation':source['price_observation_evidence']['observations'] = source['price_observation_evidence']['observations'][-1:]
                elif kind == 'proof':pick['selected_qualification']['price_corroboration']['observations'] = 999;resign(match)
                elif kind == 'signal':saved['signals']['platinum'] = None;resign(match)
                elif kind == 'published':matrix['platinum_policy']['published_market_id'] = 'other'
                store = {}
                with self.assertRaises(ValueError):capture(store,match,AT)
                self.assertEqual(store,{})

    def test_separate_legacy_and_selected_cohorts_preserve_old_choices_and_withdrawals(self):
        from test_platinum_policy import fixture as legacy_fixture, NOW
        store = {};capture(store,legacy_fixture(),NOW)
        legacy = deepcopy(store['fixtures']['100'])
        match = fixture();capture(store,match,AT)
        first = deepcopy(store['fixtures']['701']['snapshots'][0])
        matrix = match['multimarket']['matrix']
        matrix['v7']['captured_at'] = '2026-11-29T10:30:00Z'
        matrix['v7']['triad']['most_probable'] = None
        matrix['v7']['signals']['platinum'] = None
        matrix['platinum_policy']['published_market_id'] = None
        resign(match)
        self.assertTrue(capture(store,match,'2026-11-29T10:30:00Z'))
        self.assertIsNone(store['fixtures']['701']['snapshots'][-1]['choice'])
        self.assertEqual(store['fixtures']['701']['snapshots'][0],first)
        self.assertEqual(store['fixtures']['100'],legacy)
        self.assertEqual(set(report(store,AT)['snapshot_policy_ids']),{POLICY_ID,FLOW_POLICY})
        selected = [g for g in report(store,AT)['groups'] if g['policy_id']==POLICY_ID]
        self.assertEqual([g['snapshot'] for g in selected],['first'])
        self.assertFalse(capture({},fixture(),KICKOFF))
        self.assertFalse(capture({},fixture(),'2026-11-29T09:00:00Z'))


if __name__ == '__main__':unittest.main()
