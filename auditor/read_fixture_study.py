"""Export one requested, already-started fixture from the private Gold publication."""
from contextlib import closing
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import ijson

from published_gold_export import encrypt_report
from gold_browser_feed import read_triad_history
from gold_storage import client, previous_manifest, restore_subset
from audit_storage import open_verified_json
from multimarket_model import stamp
from v7_archive import valid_snapshot

FID = '1601644'
KICKOFF = '2026-12-08T16:15:00+00:00'
DAY = '2026-12-08'


def targeted(f):
    return str(f.get('fixture_id')) == FID and stamp(f.get('kickoff')) == stamp(KICKOFF)


def select(section, board):
    with board.open('rb') as stream:
        for item in ijson.items(stream, section + '.item', use_float=True):
            if targeted(item.get('fixture') or {}):
                return item
    return {}


def trim(m):
    meta = m.get('fixture') or {}
    matrix = (m.get('multimarket') or {}).get('matrix') or {}
    v7 = matrix.get('v7') or {}
    source = {'fixture':meta, 'display':m.get('_gold_history'), 'available':list(v7),
              'verified':bool(v7 and valid_snapshot(v7,meta,v7.get('captured_at')))}
    if not v7 or stamp(v7.get('captured_at')) is None or stamp(v7['captured_at']) >= stamp(KICKOFF):
        return source
    return {**source,'v7':{k:v for k,v in v7.items() if k not in ('decision_shadow','measurement','baseline_model')},
            'sources':[{k:v for k,v in r.items() if k in ('id','spec','label','odd','first_odd',
                'first_observed_at','provider_updated_at','quote_observed_at','selected_movement','bookmaker_id',
                'selected_margin_pct','oci','oci_state','quote_status','quote_bookmaker','market_fair','fair',
                'calibrated_probability','probability','probability_model','last_observed_at','price_fingerprint')}
                for r in matrix.get('rows',[]) if r.get('spec')],
            'saved_profiles':(m.get('multimarket') or {}).get('profiles')}


def main():
    if datetime.now(timezone.utc)<=stamp(KICKOFF):
        raise ValueError('Fixture is still prematch')
    storage, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    with TemporaryDirectory() as d:
        root=Path(d)
        obj=storage.get_object(Bucket=bucket, Key='arab_quote_day1.json')
        board=root/'board.json'
        digest=hashlib.sha256()
        with closing(obj['Body']) as stream, board.open('wb') as out:
            for block in iter(lambda:stream.read(2**20), b''):
                out.write(block)
                digest.update(block)
        report={'board_sha256':digest.hexdigest(),'board_modified':obj['LastModified'].isoformat(),'records':{}}
        for name,path in [('frozen','current_day_archive.matches'),('board','matches')]:
            m=select(path,board)
            if m:
                report['records'][name]=trim(m)
        if not any(r.get('verified') for r in report['records'].values()):
            index=previous_manifest(storage,bucket)
            path=f'auditordata/prematch_{DAY}.json'
            if path in index:
                restore_subset(storage,bucket,root,index,[path],fast_restore=True)
                latest_at=None
                with open_verified_json(root/path) as stream:
                    for _,record in ijson.kvitems(stream, 'analysis_updates', use_float=True):
                        if (not record.get('publication_snapshot') or record.get('retrospective')
                                or not targeted(record.get('fixture') or {})):
                            continue
                        snap=((record.get('multimarket') or {}).get('matrix') or {}).get('v7') or {}
                        if not valid_snapshot(snap, record['fixture'],record.get('captured_at')):
                            continue
                        at=stamp(record['captured_at'])
                        if latest_at is None or at>latest_at:
                            report['records']['journal']=trim(record)
                            latest_at=at
                            report['journal_published_at']=record['captured_at']
        try:
            history = read_triad_history(storage,bucket)
            report['prior_versions']=history.get(FID+'::'+KICKOFF)
        except Exception as exc:
            report['history_status']=type(exc).__name__
        try:
            with closing(storage.get_object(Bucket=bucket,Key='live-scores/provider-relay.json')['Body']) as stream:
                relay=json.load(stream)
            values=relay.get('fixtures',relay.get('matches',relay.get('scores',[])))
            if isinstance(values,dict):
                values=list(values.values())
            if isinstance(values,list):
                report['relay']=[r for r in values if isinstance(r,dict)
                  and str(r.get('id',r.get('fixture_id',(r.get('fixture') or {}).get('id'))))==FID]
        except Exception as exc:
            report['relay_status']=type(exc).__name__
        destination=Path('encrypted-review/private-fixture.enc.json')
        recipient=Path(__file__).with_name('fixture-study-receiver.pem')
        encrypt_report(report,recipient,destination)
        # A compact encrypted receipt also survives expiration of volatile artifacts.
        shortened={**report,'records':{}}
        for k,r in report['records'].items():
            v=r.get('v7') or {}
            col=('label','odd','calibrated','statistics','fair','ev','vs_market_pp','price_upgrade_control_market',
                 'price_replaced_by','supported','edge_exclusions','features','confirmation','history_support',
                 'quote','opposite_conflict_flag','opposite_ev','source_market_id','decision_bases','quote_state')
            slim={**{fld:v.get(fld) for fld in ('captured_at','kickoff','sha256','rates','statistics','market_projection','decision_paths','field_verdict','market_verdict','weight','fair_inputs')},
                  'markets':{event:{fld:row[fld] for fld in col if fld in row} for event,row in (v.get('markets') or {}).items()},
                  'triad':{role:{fld:(p or {}).get(fld) for fld in ('market_id','label','odd','tier','decision_origin','no_bet_reason','probability','price_state','decision_basis','choice_explanation')} for role,p in (v.get('triad') or {}).items()}}
            shortened['records'][k]={'fixture':r['fixture'],'verified':r['verified'],'v7':slim,
                                     'sources':r.get('sources', [])}
        small=root/'receipt'
        encrypt_report(shortened,recipient,small)
        serialized=small.read_text()
        for pos in range(0,len(serialized),900):
            print('SEALED_FIXTURE',pos//900,serialized[pos:pos+900])
        print('Private review finished; no provider calls and no checkpoint writes.')


if __name__=='__main__':
    main()
