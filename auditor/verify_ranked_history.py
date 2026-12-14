"""Reconcile frozen Gold cards and the R2 Auditor, with no writes or provider calls."""
import argparse
from collections import defaultdict
from datetime import datetime
import gzip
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

ROME = ZoneInfo('Europe/Rome')
DATES = ('2026-12-04','2026-12-05','2026-12-06')


def blank():
    return dict(fixtures=0, slots=0, proposals=0, ev_known=0, settled_priced=0, ev_negative=0,
                negative_graded=0, negative_units=0., total_units=0., missing_price=0, pending=0,
                void=0, no_bet=0, undated_or_conflict=0, alternatives_recorded=0)


def accumulate(t, event):
    t['fixtures'] += 1
    for role in BANDS:
        t['slots'] += 1
        pick = (event.get('triad') or {}).get(role) or {}
        if not pick.get('market_id') or pick.get('tier') in ('NO_BET','NO BET'):
            t['no_bet'] += 1
            continue
        t['proposals'] += 1
        t['alternatives_recorded'] += bool(pick.get('alternatives'))
        ev = pick.get('ev')
        t['ev_known'] += finite(ev)
        t['ev_negative'] += bool(finite(ev) and ev < 0)
        out = settlement(pick, event.get('result') or {})
        if out['status'] == 'void':
            t['void'] += 1
        elif out['net_units'] is None:
            t['missing_price' if out['status']=='unpriced' else 'pending'] += 1
        else:
            t['settled_priced'] += 1
            t['total_units'] += out['net_units']
            if finite(ev) and ev < 0:
                t['negative_graded'] += 1
                t['negative_units'] += out['net_units']


def compact(event):
    result = {k:event.get(k) for k in ('kickoff','captured_at','published_at','forecast_sha256',
                                        'kickoff_conflict','result','match')}
    result['triad'] = {r:{k:p.get(k) for k in ('market_id','label','tier','odd','ev','alternatives')}
                       for r,p in (event.get('triad') or {}).items() if p}
    return result


def compare(by_day, sources):
    groups = defaultdict(list)
    raw, totals, samples = {}, {}, {}
    for day, entries in by_day.items():
        raw[day], totals[day] = blank(), blank()
        for fid, event in entries:
            ko, captured = stamp(event.get('kickoff')), stamp(event.get('captured_at'))
            published = stamp(event.get('published_at') or event.get('captured_at'))
            if (not event.get('forecast_sha256') or not ko or not published or not captured
                    or not captured <= published < ko or event.get('kickoff_conflict')
                    or ko.astimezone(ROME).date().isoformat()!=day):
                raw[day]['undated_or_conflict'] += 1
                totals[day]['undated_or_conflict'] += 1
                continue
            accumulate(raw[day],event)
            groups[str(fid)].append((day,ko,published,event))
    repeated, unresolved = [], []
    for fid, entries in groups.items():
        if len(entries)>1:
            repeated.append(fid)
        starts = {e[1] for e in entries}
        if len(starts)>1:
            authority = {stamp((e[3].get('result') or {}).get('provider_kickoff')) for e in entries} - {None}
            if len(authority)!=1 or not authority <= starts:
                unresolved.append(fid)
                continue
            entries = [e for e in entries if e[1] in authority]
        day, _, _, event = max(entries,key=lambda e:(e[2],e[3]['forecast_sha256']))
        accumulate(totals[day],event)
        p = event['triad'].get('most_probable') or {}
        if day not in samples and p.get('tier') not in ('NO_BET','NO BET') and p.get('market_id'):
            samples[day] = dict(fixture_id=fid, match=event.get('match'), role='most_probable',
                published_at=event.get('published_at'),captured_at=event['captured_at'],kickoff=event['kickoff'],
                forecast_sha256=event['forecast_sha256'],label=p.get('label'),odd=p.get('odd'),ev=p.get('ev'),
                settlement=settlement(p,event.get('result') or {}))
    def total(cells):
        return {k:round(sum(d[k] for d in cells.values()),4) for k in blank()}
    result = total(totals)
    return dict(sources=sources, dates=totals, counts=result, original_rows=total(raw), examples=samples,
                repeated_fixture_ids=sorted(repeated), unresolved_fixture_ids=sorted(unresolved),
                difference=dict(negative_slots=result['negative_graded']-733,
                    negative_units=round(result['negative_units']+146.85,4),
                    total_units=round(result['total_units']+151.44,4)),at=datetime.now(ROME).isoformat())


def published_photos(paths):
    import hashlib
    import ijson
    by_day, sources = defaultdict(list), {}
    for path in paths:
        with gzip.open(path,'rb') as stream:
            for record in ijson.items(stream, 'records.item', use_float=True):
                snap, fixture = record.get('v7') or {}, record['fixture']
                day, fid = record['date'], str(fixture['fixture_id'])
                event = compact(dict(triad=snap.get('triad'),forecast_sha256=snap.get('sha256'),
                    captured_at=snap.get('captured_at'),published_at=record.get('published_at'),
                    kickoff=fixture.get('kickoff'),match=fixture.get('match'),result=record.get('result'),
                    kickoff_conflict=stamp(fixture.get('kickoff')) != stamp(snap.get('kickoff')) or not record.get('published_at')))
                by_day[day].append((fid,event))
        sources[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return compare(by_day,sources)


def private_archives():
    s3, bucket = client(), os.environ['R2_BUCKET']
    index = previous_manifest(s3,bucket)
    by_day, sources = {}, {}
    for day in DATES:
        path = f'auditarchive/prematch_{day}_v7.json'
        if path not in index:
            sources[day] = {'missing':path}
            continue
        with TemporaryDirectory() as folder:
            root = Path(folder)
            restore_subset(s3,bucket,root,index,[path])
            archive = read_store(root/path,{})
            by_day[day] = [(fid,compact(event)) for fid,event in (archive.get('fixtures') or {}).items()]
            sources[day] = index[path]['sha256']
    return compare(by_day,sources)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--published',nargs='+',type=Path,help='JSON.gz attachments from the original daily Gold PDFs')
    args = parser.parse_args()
    if args.published:
        print('GOLD_PUBLISHED_PHOTOS '+json.dumps(published_photos(args.published)), flush=True)
    else:
        print('GOLD_RECONCILIATION '+json.dumps(private_archives()), flush=True)
