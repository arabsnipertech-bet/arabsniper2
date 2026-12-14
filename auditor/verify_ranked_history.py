"""Reconcile the archived 4–6 December Gold book, without provider calls or remote writes."""
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'src'))
from audit_storage import read_store
from gold_storage import client, previous_manifest, restore_subset
from v7_probability import finite, stamp
from v7_ranked import BANDS
from triad_studies import settlement


def counts():
    return dict(fixtures=0, slots=0, proposals=0, ev_known=0, settled_priced=0, ev_negative=0,
                negative_graded=0, negative_units=0., total_units=0., missing_price=0, pending=0,
                no_bet=0, undated_or_conflict=0, alternatives_recorded=0)


def reconcile(archive, day, seen):
    totals = counts()
    for fid, event in (archive.get('fixtures') or {}).items():
        ko, captured = stamp(event.get('kickoff')), stamp(event.get('captured_at'))
        if (not event.get('forecast_sha256') or not ko or not captured or captured >= ko
                or ko.astimezone(ZoneInfo('Europe/Rome')).date().isoformat() != day
                or event.get('kickoff_conflict')):
            totals['undated_or_conflict'] += 1
            continue
        totals['fixtures'] += 1
        for role in BANDS:
            if (fid,role) in seen:
                raise ValueError('Duplicate official fixture and role')
            seen.add((fid,role))
            totals['slots'] += 1
            pick = (event.get('triad') or {}).get(role) or {}
            if not pick.get('market_id') or pick.get('tier') == 'NO_BET':
                totals['no_bet'] += 1
                continue
            totals['proposals'] += 1
            totals['alternatives_recorded'] += bool(pick.get('alternatives'))
            ev = pick.get('ev')
            totals['ev_known'] += finite(ev)
            totals['ev_negative'] += bool(finite(ev) and ev < 0)
            out = settlement(pick, event.get('result') or {})
            if out['net_units'] is None:
                totals['missing_price' if out['status']=='unpriced' else 'pending'] += 1
                continue
            totals['settled_priced'] += 1
            totals['total_units'] += out['net_units']
            if finite(ev) and ev < 0:
                totals['negative_graded'] += 1
                totals['negative_units'] += out['net_units']
    return totals


def main():
    s3, bucket = client(), os.environ['R2_BUCKET']
    index = previous_manifest(s3,bucket)
    days, seen = {}, set()
    for day in ('2026-12-04','2026-12-05','2026-12-06'):
        path = f'auditarchive/prematch_{day}_v7.json'
        if path not in index:
            days[day] = {'missing':path}
            continue
        with TemporaryDirectory() as folder:
            root = Path(folder)
            restore_subset(s3,bucket,root,index,[path])
            archive = read_store(root/path,{})
            days[day] = {'counts':reconcile(archive,day,seen), 'sha256':index[path]['sha256']}
            for fid, event in (archive.get('fixtures') or {}).items():
                picked = (event.get('triad') or {}).get('most_probable') or {}
                ko, at = stamp(event.get('kickoff')), stamp(event.get('captured_at'))
                if picked.get('market_id') and ko and at and at < ko and not event.get('kickoff_conflict'):
                    days[day]['example'] = {'fixture_id':fid,'role':'most_probable','captured_at':event['captured_at'],
                        'kickoff':event['kickoff'],'forecast_sha256':event.get('forecast_sha256'),
                        'market_id':picked['market_id'],'odd':picked.get('odd'),'ev':picked.get('ev'),
                        'settlement':settlement(picked,event.get('result') or {})}
                    break
    result = {k:round(sum(d.get('counts',{}).get(k,0) for d in days.values()),4) for k in counts()}
    print('GOLD_RECONCILIATION '+json.dumps({'dates':days,'counts':result,
          'difference':{'negative_slots':result['negative_graded']-733,
                        'negative_units':round(result['negative_units']+146.85,4),
                        'total_units':round(result['total_units']+151.44,4)},
          'at':datetime.now(ZoneInfo('Europe/Rome')).isoformat()}),flush=True)


if __name__ == '__main__':
    main()
