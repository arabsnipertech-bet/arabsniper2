"""Release-only replay of tomorrow's frozen inputs. R2 reads, no provider/writes.

Only aggregate metadata is emitted. The caller supplies the pre-release source
commit; both selectors receive identical captured inputs, times and weight.
"""
import argparse
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import types
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from audit_storage import read_store
from gold_storage import client, previous_manifest, restore_subset, read_checkpoint_object, sha
from multimarket_model import stamp
from v7_archive import ROME, valid_snapshot
from v7_decision import capture, DECISION_QUALITY_POLICY

NUMBERS=('raw','statistics','corrected','calibrated','fair','odd','ev','ev_low')


class ReadOnly:
    def __init__(self,storage):
        self.storage=storage;self.gets=0;self.bytes=0

    def get_object(self,**kwargs):
        if (kwargs['Bucket']!='arabsniper-gold' or not
                (kwargs['Key']=='state/current.json' or kwargs['Key'].startswith('state/objects/'))):
            raise ValueError('R2 read outside release scope')
        result=self.storage.get_object(**kwargs)
        self.gets+=1;self.bytes+=result.get('ContentLength',0)
        return result


def storage_probe(source,index):
    """Diagnose the existing Fast restore failure without exposing SDK messages."""
    path='data/arab_quote_price_history_20261128_e.json'
    info=index.get(path)
    if info is None:return {'status':'not_referenced'}
    try:
        raw=read_checkpoint_object(source,'arabsniper-gold','state/objects/'+info['sha256'])
        return {'status':'verified' if len(raw)==info['bytes'] and sha(raw)==info['sha256'] else 'checksum_failure',
                'expected_bytes':info['bytes']}
    except Exception as error:
        response=getattr(error,'response',{})
        code=str(response.get('Error',{}).get('Code',''))
        return {'status':'read_failed','expected_bytes':info['bytes'],'exception':type(error).__name__,
                'code':code if re.fullmatch('[A-Za-z0-9_-]{1,60}',code) else 'unavailable',
                'http_status':response.get('ResponseMetadata',{}).get('HTTPStatusCode')}


def compare(match,baseline):
    meta=match.get('fixture') or {};assessment=match.get('multimarket') or {}
    saved=(assessment.get('matrix') or {}).get('v7') or {}
    at=saved.get('captured_at')
    if not valid_snapshot(saved,meta,at):return {'status':'unverified_snapshot'}
    if meta.get('result') or meta.get('status_short') not in ('NS','TBD'):
        return {'status':'not_unstarted'}
    if saved.get('weight')!=.8:return {'status':'different_saved_weight'}
    original=deepcopy(match)
    options=dict(weight=saved['weight'],calibration=saved.get('calibration'),
                 commitments=deepcopy(saved.get('triad_commitments') or {}))
    # A replay has no access to the provider or any other network operation.
    with patch.object(socket.socket,'connect',side_effect=AssertionError('Replay network forbidden')):
        before=baseline.capture(deepcopy(assessment),deepcopy(meta),at,**deepcopy(options))
        after=capture(deepcopy(assessment),deepcopy(meta),at,**deepcopy(options))
    assert match==original,'Frozen input was modified'
    assert before and after,'Valid frozen input cannot be replayed'
    for field in ('raw_rates','statistics','market_projection','rates','weight'):
        assert before[field]==after[field],'Forecast distribution changed'
    assert before['markets'].keys()==after['markets'].keys(),'Market universe changed'
    movement=support=0
    for key,old in before['markets'].items():
        new=after['markets'][key]
        assert all(old.get(k)==new.get(k) for k in NUMBERS),'Price or probability changed'
        if key in saved['markets']:
            # Numeric comparisons use the actual sealed source, not a fabricated
            # reconstruction with today's statistics or a replacement price.
            if any(old.get(k)!=saved['markets'][key].get(k) for k in NUMBERS):
                return {'status':'compact_inputs_not_numerically_reproducible'}
        a,b=old.get('features') or {},new.get('features') or {}
        movement+=a.get('net_delta_pct')==0 and b.get('net_delta_pct') not in (None,0)
        support+=old.get('supported')!=new.get('supported')
    changed=Counter()
    for role,pick in before['triad'].items():
        other=after['triad'].get(role)
        if (pick or {}).get('market_id')!=(other or {}).get('market_id'):changed[role]+=1
    return dict(status='verified',markets=len(after['markets']),movement_restored=movement,
                horizon_support_changes=support,slot_changes=dict(changed),
                filled_slots=sum(p is not None for p in after['triad'].values()))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--base-ref',required=True)
    parser.add_argument('--target-day',required=True)
    parser.add_argument('--max-fixtures',type=int,default=24)
    args=parser.parse_args()
    if not re.fullmatch('[a-f0-9]{40}',args.base_ref) or not 1<=args.max_fixtures<=32:
        raise ValueError('Invalid release scope')
    code=subprocess.check_output(['git','show',args.base_ref+':src/v7_decision.py'],cwd=ROOT,text=True)
    baseline=types.ModuleType('v7_release_control');baseline.__file__=str(ROOT/'src/v7_decision.py')
    exec(compile(code,baseline.__file__,'exec'),baseline.__dict__)
    source=ReadOnly(client(fast_restore=True));index=previous_manifest(source,'arabsniper-gold')
    restore_probe=storage_probe(source,index)
    target=date.fromisoformat(args.target_day)
    now=datetime.now(timezone.utc)
    ahead=(target-now.astimezone(ROME).date()).days
    assert 0<=ahead<=4,'Target date outside existing Gold horizon'
    path=f'data/arab_quote_day{ahead+1}.json'
    assert path in index,'Tomorrow feed is absent from the checkpoint'
    totals=Counter();changes=Counter();states=Counter();checked=attempted=0
    with tempfile.TemporaryDirectory() as folder:
        root=Path(folder);restore_subset(source,'arabsniper-gold',root,index,[path],fast_restore=True)
        feed=read_store(root/path);initial=hashlib.sha256((root/path).read_bytes()).hexdigest()
        assert feed.get('date')==str(target),'Feed date does not match the release target'
        for match in feed.get('matches',[]):
            kickoff=stamp((match.get('fixture') or {}).get('kickoff'))
            if not kickoff or kickoff<=now or kickoff.astimezone(ROME).date()!=target:continue
            attempted+=1
            result=compare(match,baseline);states[result['status']]+=1
            if result['status']!='verified':
                if attempted>=2*args.max_fixtures:break
                continue
            checked+=1
            for key in ('markets','movement_restored','horizon_support_changes','filled_slots'):
                totals[key]+=result[key]
            changes.update(result['slot_changes'])
            if checked>=args.max_fixtures:break
        assert hashlib.sha256((root/path).read_bytes()).hexdigest()==initial,'Source feed changed'
    report=dict(policy=DECISION_QUALITY_POLICY,base_ref=args.base_ref,
        status='verified' if checked else 'no_reproducible_future_snapshots',
        target_day=str(target),
        source_sha256=initial,fixtures=checked,coverage_states=dict(states),totals=dict(totals),
        slot_changes=dict(changes),probabilities_and_prices_unchanged=True,base_market_weight=.8,
        football_requests=0,remote_writes=0,originals_unchanged=True,r2_gets=source.gets,r2_bytes=source.bytes,
        fast_restore_probe=restore_probe)
    output=ROOT/'test-artifacts/v7-selection-reliability-preflight.json'
    output.parent.mkdir(exist_ok=True);output.write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
    assert checked,'No numerically reproducible future snapshots in the real feed'


if __name__=='__main__':
    try:main()
    except Exception as error:
        raise SystemExit('Selection reliability preflight failed: '+type(error).__name__)
