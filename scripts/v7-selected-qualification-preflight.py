"""Release-only, read-only comparison on sealed prematch Gold inputs.

No provider access or remote mutation. Export aggregate qualification evidence
only, and prove that the selected contracts and all forecast numbers survive.
"""
import argparse
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import types
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'src'))
from audit_storage import read_store
from gold_storage import client, previous_manifest, restore_subset
from multimarket_model import stamp
from selected_qualification import POLICY_ID
from v7_archive import ROME, valid_snapshot
from v7_decision import capture

spec = importlib.util.spec_from_file_location('readonly_release', ROOT/'scripts/v7-selection-reliability-preflight.py')
readonly = importlib.util.module_from_spec(spec)
spec.loader.exec_module(readonly)
NUMBERS = readonly.NUMBERS
PICK_FIELDS = ('market_id','source_market_id','probability','odd','ev','ev_low','model_fair_odd','quote_state')


def compare(match, baseline, *, verify_policy_journal=False):
    meta = match.get('fixture') or {}
    assessment = match.get('multimarket') or {}
    saved = (assessment.get('matrix') or {}).get('v7') or {}
    at = saved.get('captured_at')
    if not valid_snapshot(saved, meta, at):
        return dict(status='unverified_snapshot')
    if meta.get('result') or meta.get('status_short') not in ('NS','TBD'):
        return dict(status='not_unstarted')
    if saved.get('weight') != .8:
        return dict(status='different_saved_weight')
    original = deepcopy(match)
    options = dict(weight=saved['weight'], calibration=saved.get('calibration'),
                   commitments=deepcopy(saved.get('triad_commitments') or {}))
    with patch.object(socket.socket,'connect',side_effect=AssertionError('Replay network forbidden')):
        before = baseline.capture(deepcopy(assessment),deepcopy(meta),at,**deepcopy(options))
        candidate = deepcopy(assessment)
        after = capture(candidate,deepcopy(meta),at,**deepcopy(options))
    assert match == original, 'Frozen source was mutated'
    assert before and after, 'A valid snapshot failed to replay'
    for field in ('raw_rates','statistics','market_projection','rates','weight'):
        assert before[field] == after[field], 'Forecast distribution changed'
    assert before['markets'].keys() == after['markets'].keys(), 'Market universe changed'
    for key, old in before['markets'].items():
        assert all(old.get(k) == after['markets'][key].get(k) for k in NUMBERS), 'Price or probability changed'
        if key in saved['markets'] and any(old.get(k) != saved['markets'][key].get(k) for k in NUMBERS):
            return dict(status='compact_inputs_not_numerically_reproducible')
    journal_choices = 0
    if verify_policy_journal:
        from platinum_audit import capture as archive_platinum
        candidate['matrix']['v7'] = after
        # Mirror the publication fields which build_board writes after capture.
        for name,field in (('gold','opportunity_policy'),('platinum','platinum_policy')):
            candidate['matrix'][field]['published_market_id'] = ((after.get('signals') or {}).get(name) or {}).get('source_market_id')
        with patch.object(socket.socket,'connect',side_effect=AssertionError('Replay network forbidden')):
            journal = {}
            assert archive_platinum(journal,dict(match,multimarket=candidate),at), 'Platinum journal did not freeze the decision'
        frozen = journal['fixtures'][str(meta['fixture_id'])]['snapshots'][0]
        assert frozen['policy_id'] == POLICY_ID and frozen['forecast_sha256'] == after['sha256']
        journal_choices = len(frozen['selected_choices'])
    changes, gold, platinum, corroboration = Counter(), Counter(), Counter(), Counter()
    for role, old in before['triad'].items():
        new = after['triad'].get(role)
        assert bool(old) == bool(new), 'Slot presence changed'
        if not old:
            continue
        assert all(old.get(k) == new.get(k) for k in PICK_FIELDS), 'Elected contract or numerical terms changed'
        changes[old['tier']+' -> '+new['tier']] += 1
        proof = new.get('selected_qualification') or {}
        gold.update(proof.get('gold_reasons') or [])
        platinum.update(proof.get('platinum_reasons') or [])
        evidence = proof.get('price_corroboration') or {}
        corroboration['confirmed' if evidence.get('confirmed') else 'missing_or_insufficient'] += 1
    return dict(status='verified', markets=len(after['markets']), transitions=dict(changes),
                journal_verified=verify_policy_journal,journal_platinum_choices=journal_choices,
                gold_reasons=dict(gold), platinum_reasons=dict(platinum), price_evidence=dict(corroboration))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--base-ref',required=True)
    parser.add_argument('--target-day',required=True)
    parser.add_argument('--max-fixtures',type=int,default=192)
    parser.add_argument('--verify-policy-journal',action='store_true')
    args = parser.parse_args()
    assert re.fullmatch('[a-f0-9]{40}',args.base_ref) and 1 <= args.max_fixtures <= 256
    code = subprocess.check_output(['git','show',args.base_ref+':src/v7_decision.py'],cwd=ROOT,text=True)
    baseline = types.ModuleType('qualification_control')
    baseline.__file__ = str(ROOT/'src/v7_decision.py')
    exec(compile(code,baseline.__file__,'exec'),baseline.__dict__)
    source = readonly.ReadOnly(client(fast_restore=True))
    index = previous_manifest(source,'arabsniper-gold')
    target = date.fromisoformat(args.target_day)
    now = datetime.now(timezone.utc)
    ahead = (target-now.astimezone(ROME).date()).days
    assert 0 <= ahead <= 4
    path = f'data/arab_quote_day{ahead+1}.json'
    assert path in index, 'Target feed absent from checkpoint'
    states, transitions, gold, platinum, evidence = (Counter() for _ in range(5))
    checked = markets = attempted = journals = platinum_choices = 0
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        restore_subset(source,'arabsniper-gold',root,index,[path],fast_restore=True)
        initial = hashlib.sha256((root/path).read_bytes()).hexdigest()
        feed = read_store(root/path)
        assert feed.get('date') == str(target)
        for match in feed.get('matches',[]):
            kickoff = stamp((match.get('fixture') or {}).get('kickoff'))
            if not kickoff or kickoff <= now or kickoff.astimezone(ROME).date() != target:
                continue
            attempted += 1
            result = compare(match,baseline,verify_policy_journal=args.verify_policy_journal)
            states[result['status']] += 1
            if result['status'] == 'verified':
                checked += 1
                markets += result['markets']
                journals += result['journal_verified']
                platinum_choices += result['journal_platinum_choices']
                transitions.update(result['transitions'])
                gold.update(result['gold_reasons'])
                platinum.update(result['platinum_reasons'])
                evidence.update(result['price_evidence'])
            if attempted >= args.max_fixtures:
                break
        assert hashlib.sha256((root/path).read_bytes()).hexdigest() == initial
    report = dict(policy=POLICY_ID,base_ref=args.base_ref,target_day=str(target),
        measured_at=now.isoformat(),source_sha256=initial,fixtures=checked,markets=markets,
        coverage_states=dict(states),transitions=dict(transitions),gold_reasons=dict(gold),
        verified_policy_journals=journals,verified_platinum_choices=platinum_choices,
        platinum_reasons=dict(platinum),price_evidence=dict(evidence),
        selections_probabilities_prices_lambdas_unchanged=True,base_market_weight=.8,
        football_requests=0,remote_writes=0,originals_unchanged=True,r2_gets=source.gets,r2_bytes=source.bytes)
    output = ROOT/'test-artifacts/v7-selected-qualification-preflight.json'
    output.parent.mkdir(exist_ok=True)
    output.write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
    assert checked, 'No reproducible future snapshots in target feed'


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        message = ': '+str(error) if isinstance(error,AssertionError) else ''
        raise SystemExit('Selected qualification preflight failed: '+type(error).__name__+message)
