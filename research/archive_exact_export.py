"""Native JSON record extraction, including exact archived publication targets."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone
import codecs
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tarfile
import tempfile
import zlib

from archive_export import ReadOnly,BUCKET,ACCOUNT,get,sha,sealed
from gold_storage import restore_subset
from audit_storage import open_verified_json,read_store
from multimarket_model import stamp
from v7_archive import valid_snapshot

RECORD=re.compile(r'"([^"\\]*(?:::[^"\\]*)+|[0-9]{5,12})"\s*:\s*\{')


def native_records(stream,chunk_size=8*1024*1024):
    """Decode complete keyed records in C; skip large unrelated JSON metadata."""
    utf8=codecs.getincrementaldecoder('utf-8')()
    decoder=json.JSONDecoder()
    buffer='';eof=False
    while True:
        match=RECORD.search(buffer)
        if match is None:
            if eof:return
            buffer=buffer[-256:]
            raw=stream.read(chunk_size);eof=not raw
            buffer+=utf8.decode(raw,final=eof)
            continue
        begin=match.end()-1
        try:value,end=decoder.raw_decode(buffer,begin)
        except json.JSONDecodeError:
            if eof:raise ValueError('Truncated candidate record')
            buffer=buffer[match.start():]
            if len(buffer)>256*1024*1024:raise ValueError('Unbounded forecast record')
            raw=stream.read(chunk_size);eof=not raw
            buffer+=utf8.decode(raw,final=eof)
            continue
        key=match.group(1)
        buffer=buffer[end:]
        if isinstance(value,dict) and isinstance(value.get('fixture'),dict) and value.get('captured_at'):
            yield key,value


def collection_for(key,record):
    from auditor.current_audit import forecast_day
    at=datetime.now(timezone.utc)
    for collection in ('fixtures','multimarket_evaluations','quality_evaluations',
                       'analysis_updates','study_observations','signal_observations'):
        try:valid=forecast_day(collection,key,record,at)
        except (KeyError,ValueError,TypeError):continue
        if valid:return collection
    return None


def run():
    import boto3
    from botocore.config import Config
    sys.path.insert(0,str(Path.cwd()))
    cfg=json.loads(Path('research/historical_selection.json').read_text())
    client=ReadOnly(boto3.client('s3',endpoint_url=f'https://{ACCOUNT}.r2.cloudflarestorage.com',
        aws_access_key_id=os.environ['R2_ACCESS_KEY_ID'],aws_secret_access_key=os.environ['R2_SECRET_ACCESS_KEY'],
        config=Config(retries={'max_attempts':5,'mode':'standard'},max_pool_connections=12)))
    manifest_raw=get(client,'state/current.json');index=json.loads(manifest_raw)['files']
    compact=sorted(p for p in index if re.fullmatch(r'auditarchive/prematch_[0-9-]+_v7.json',p))
    paths=sorted(p for p in index if re.fullmatch(r'auditordata/prematch_[0-9-]+.json',p))
    receipt={'mode':'exact_record_export','exported_at':datetime.now(timezone.utc).isoformat(),
        'manifest_sha256':sha(manifest_raw),'source_revision':os.environ.get('GITHUB_SHA'),
        'files':{p:index[p] for p in paths+compact}}
    output=Path('historical_exact');output.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='historical-exact-') as tmp:
        root=Path(tmp);restore_subset(client,BUCKET,root,index,compact,fast_restore=True)
        targets=set();choice_times=set()
        for p in compact:
            doc=read_store(root/p)
            for fid,f in (doc.get('fixtures') or {}).items():
                targets.add(f.get('forecast_sha256'))
                for pick in (f.get('triad') or {}).values():
                    if pick and stamp(pick.get('captured_at')):
                        choice_times.add((str(fid),stamp(pick['captured_at']),stamp(f['kickoff'])))
        targets.discard(None)
        db=sqlite3.connect(root/'exact_forecasts.sqlite')
        db.executescript('''CREATE TABLE records(sha256 TEXT PRIMARY KEY,source TEXT,
            source_key TEXT,collection TEXT,kind TEXT,fixture_id TEXT,kickoff TEXT,
            captured_at TEXT,publication INTEGER,evidence BLOB);
            CREATE TABLE sources(path TEXT PRIMARY KEY,native_records INTEGER,retained_records INTEGER);
            CREATE TABLE first_seen(identity TEXT PRIMARY KEY,at TEXT,sha256 TEXT);
            CREATE TABLE legacy(identity TEXT,cohort TEXT,observed TEXT,source TEXT,
            source_key TEXT,evidence BLOB,PRIMARY KEY(identity,cohort));''')
        wanted_found=set();total=0
        for source in paths:
            restore_subset(client,BUCKET,root,index,[source],fast_restore=True)
            count=0;retained=0
            with open_verified_json(root/source) as stream:
              for key,r in native_records(stream):
                count+=1;total+=1
                meta=r['fixture'];matrix=((r.get('multimarket') or {}).get('matrix') or {})
                v7=matrix.get('v7') or {};fid=str(meta.get('fixture_id'))
                if not v7:
                    # Legacy source summaries already retain the published market
                    # reports. Keep compact first/latest original input profiles.
                    collection=collection_for(key,r)
                    if not collection:continue
                    ident=json.dumps((fid,meta.get('kickoff'),r.get('model_version'),collection))
                    at=r['captured_at']
                    a=r.get('multimarket') or {}
                    slim={k:r[k] for k in ('fixture','captured_at','model_version','retrospective',
                        'probabilities_raw','probabilities_calibrated','market_candidates','ranked_choices',
                        'first_half_assessment','quote_observation','settlement') if k in r}
                    if a:slim['multimarket']={k:a[k] for k in ('model_id','rates','profiles',
                        'observed_goal_means','markets','best_candidate','data_quality') if k in a}
                    for cohort in ('first','latest'):
                        previous=db.execute('SELECT observed FROM legacy WHERE identity=? AND cohort=?',(ident,cohort)).fetchone()
                        if previous is None or (stamp(at)<stamp(previous[0]) if cohort=='first' else stamp(at)>stamp(previous[0])):
                            db.execute('INSERT OR REPLACE INTO legacy VALUES (?,?,?,?,?,?)',
                                (ident,cohort,at,source,key,zlib.compress(json.dumps(slim,ensure_ascii=False,separators=(',',':')).encode(),2)))
                    continue
                at=stamp(v7.get('captured_at'));ko=stamp(v7.get('kickoff'));digest=v7.get('sha256')
                if not at or not ko:continue
                ident=json.dumps((fid,ko.isoformat()))
                first=db.execute('SELECT at,sha256 FROM first_seen WHERE identity=?',(ident,)).fetchone()
                earliest=first is None or at<stamp(first[0])
                is_target=digest in targets
                is_choice=(fid,at,ko) in choice_times
                if not (earliest or is_target or is_choice):continue
                if r.get('retrospective') or not valid_snapshot(v7,meta,r['captured_at']):continue
                collection=collection_for(key,r)
                if not collection:continue
                kept={k:r[k] for k in ('fixture','captured_at','model_version','retrospective',
                       'publication_snapshot','settlement') if k in r}
                a=r.get('multimarket') or {}
                kept['multimarket']={k:a[k] for k in ('model_id','rates','profiles','observed_goal_means',
                    'data_quality') if k in a}
                kept['multimarket']['matrix']=matrix
                kept['v7_valid']=True
                raw=zlib.compress(json.dumps(kept,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode(),2)
                kinds=','.join(name for name,ok in [('first',earliest),('archive_latest',is_target),('choice_source',is_choice)] if ok)
                db.execute('''INSERT INTO records VALUES (?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(sha256) DO UPDATE SET source=excluded.source,
                    source_key=excluded.source_key,collection=excluded.collection,
                    publication=excluded.publication,evidence=excluded.evidence
                    WHERE excluded.publication>records.publication''',
                    (digest,source,key,collection,kinds,fid,v7['kickoff'],v7['captured_at'],
                     int(r.get('publication_snapshot') is True),raw))
                retained+=1
                if earliest:db.execute('INSERT OR REPLACE INTO first_seen VALUES (?,?,?)',(ident,v7['captured_at'],digest))
                if is_target:wanted_found.add(digest)
            db.execute('INSERT INTO sources VALUES (?,?,?)',(source,count,retained));db.commit()
            print(f'Exact source {source}: {count} records; {len(wanted_found)}/{len(targets)} published targets',flush=True)
            pointer=json.loads((root/source).read_bytes())
            for part in pointer.get('parts',[]):
                (root/Path(source).parent/'_audit_parts'/(part['sha256']+'.json.gz')).unlink()
            (root/source).unlink()
        receipt.update(published_targets=len(targets),published_targets_found=len(wanted_found),
                       native_record_count=total,record_count=db.execute('SELECT count(*) FROM records').fetchone()[0])
        db.close()
        archive=root/'exact.tar.gz'
        (root/'exact_manifest.json').write_text(json.dumps(receipt))
        with tarfile.open(archive,'w:gz',compresslevel=1) as tar:
            for name in ['exact_forecasts.sqlite','exact_manifest.json']:tar.add(root/name,arcname=name)
        checksum=hashlib.sha256();count=0
        with archive.open('rb') as stream:
            while chunk:=stream.read(16*1024*1024):
                count+=1;checksum.update(chunk)
                (output/f'sources.{count:04d}.box').write_bytes(sealed(chunk,cfg['recipient_public_key']))
        receipt.update(transfer_sha256=checksum.hexdigest(),transfer_parts=count,transfer_bytes=archive.stat().st_size)
        (output/'receipt.json.gz.box').write_bytes(sealed(gzip.compress(json.dumps(receipt).encode()),cfg['recipient_public_key']))
        print(f'Exact evidence encrypted: {total} records, {len(wanted_found)}/{len(targets)} targets',flush=True)


if __name__=='__main__':run()
