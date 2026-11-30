"""Read-only export of existing private evidence; public artifacts are encrypted."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tarfile
import tempfile

from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from gold_storage import allowed, restore_subset

BUCKET = 'arabsniper-gold'
ACCOUNT = 'dfdb02b4139b31c0ab4456a50eb371a2'
MAGIC = b'ARBH1'


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


class ReadOnly:
    """Expose only the immutable checkpoint read operations needed here."""
    def __init__(self, client):
        self.client = client

    def get_object(self, *, Bucket, Key):
        if Bucket != BUCKET or not (Key == 'state/current.json' or
                re.fullmatch(r'state/objects/[a-f0-9]{64}', Key)):
            raise ValueError('Read outside the checkpoint is forbidden')
        return self.client.get_object(Bucket=Bucket, Key=Key)


def get(storage, key):
    body = storage.get_object(Bucket=BUCKET, Key=key)['Body']
    try:
        return body.read()
    finally:
        body.close()


def sealed(raw, recipient):
    ephemeral = X25519PrivateKey.generate()
    public = ephemeral.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    shared = ephemeral.exchange(X25519PublicKey.from_public_bytes(bytes.fromhex(recipient)))
    key = HKDF(algorithm=hashes.SHA256(), length=32, salt=None,
               info=b'arabsniper-historical-export-v1').derive(shared)
    nonce = os.urandom(12)
    header = MAGIC + public + nonce
    return header + AESGCM(key).encrypt(nonce, raw, header)


def inspect_pointer(storage, item):
    path, meta = item
    row = dict(path=path, **meta)
    if '/_audit_parts/' in path or meta['bytes'] > 1024*1024:
        return row
    raw = get(storage, 'state/objects/' + meta['sha256'])
    if len(raw) != meta['bytes'] or sha(raw) != meta['sha256']:
        raise ValueError('Inventory object checksum mismatch')
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeError):
        row['format'] = 'text'
        return row
    if isinstance(value, dict):
        row['root_fields'] = sorted(value)
        row['collection_sizes'] = {k: len(v) for k, v in value.items()
                                   if isinstance(v, (dict, list))}
        if value.get('_storage') == 'arabsniper-audit-parts-v1':
            row.update(format='parts', logical_bytes=value['bytes'],
                       logical_sha256=value['sha256'], parts=value['parts'])
        else:
            row['format'] = 'json'
    return row


def reduce_forecasts(root, paths):
    """Keep original first/latest evidence per fixture/version, not huge duplicate inputs."""
    import zlib
    from audit_ledger import entries
    from multimarket_model import stamp
    from v7_archive import valid_snapshot
    database = root/'reduced_forecasts.sqlite'
    db = sqlite3.connect(database)
    db.executescript('''
      CREATE TABLE IF NOT EXISTS snapshots(identity TEXT, cohort TEXT, observed TEXT, source TEXT,
        source_key TEXT, evidence BLOB, PRIMARY KEY(identity,cohort));
      CREATE TABLE IF NOT EXISTS scan_index(source TEXT, collection TEXT, source_key TEXT,
        fixture_id TEXT, kickoff TEXT, captured_at TEXT, model TEXT,
        retrospective INTEGER, valid_prematch INTEGER, v7_valid INTEGER,
        snapshot_sha256 TEXT);
      CREATE TABLE IF NOT EXISTS source_counts(source TEXT PRIMARY KEY, records INTEGER);
    ''')
    row_fields = ('id','spec','label','odd','statistical_pct','market_fair_pct',
        'selected_market_fair_pct','selected_margin_pct','selected_market_odds',
        'bookmaker_id','bet_id','quote_status','quote_executable','quote_observed_at',
        'provider_updated_at','drop_pct','oci','selected_movement','movement_trajectory',
        'probability_model','v7_supported','history_support','opportunity','platinum',
        'ev_pct','ev_low_pct','sensitivity_weights','price_observation_evidence',
        'audit_partitions','calibration_base','pure_poisson')
    for source in paths:
        count = 0
        for collection, source_key, record in entries(root/source):
            if collection is None or source_key is None:
                continue
            count += 1
            meta = record.get('fixture') or {}
            assessment = record.get('multimarket') or {}
            matrix = assessment.get('matrix') or {}
            v7 = matrix.get('v7') or {}
            captured, kickoff = stamp(record.get('captured_at')), stamp(meta.get('kickoff'))
            fid = str(meta.get('fixture_id'))
            model = v7.get('version') or assessment.get('model_id') or record.get('model_version') or collection
            valid = bool(captured and kickoff and captured < kickoff and fid != 'None')
            v7_valid = bool(v7 and valid_snapshot(v7, meta, record.get('captured_at')))
            db.execute('INSERT INTO scan_index VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                (source,collection,source_key,fid,meta.get('kickoff'),record.get('captured_at'),
                 model,int(bool(record.get('retrospective'))),int(valid),int(v7_valid),v7.get('sha256')))
            if not valid:
                continue
            # Distinct collections/versions are never folded into one forecast.
            identity = json.dumps((fid,kickoff.isoformat(),model,collection,
                                   bool(record.get('retrospective'))),separators=(',',':'))
            at = captured.astimezone(timezone.utc).isoformat()
            retain = []
            for cohort, order in (('first', '<'), ('latest', '>')):
                old = db.execute('SELECT observed FROM snapshots WHERE identity=? AND cohort=?',
                                 (identity,cohort)).fetchone()
                if old is None or (at < old[0] if order == '<' else at > old[0]):
                    retain.append(cohort)
            if retain:
                kept = {k:record[k] for k in ('fixture','captured_at','model_version','retrospective',
                    'publication_snapshot','settlement','probabilities_calibrated','probabilities_raw',
                    'market_candidates','ranked_choices','quote_observation','first_half_assessment') if k in record}
                kept['source_collection'] = collection
                kept['v7_valid'] = v7_valid
                if assessment:
                    kept['multimarket'] = {k:assessment[k] for k in ('model_id','validation_from',
                        'rates','profiles','observed_goal_means','data_quality','best_candidate',
                        'markets','selection_diagnostic') if k in assessment}
                    kept['multimarket']['matrix'] = {'v7':v7,
                        'rows':[{k:r[k] for k in row_fields if k in r} for r in matrix.get('rows',[])]}
                payload = zlib.compress(json.dumps(kept,ensure_ascii=False,
                    separators=(',',':'),allow_nan=False).encode(),3)
                for cohort in retain:
                    db.execute('INSERT OR REPLACE INTO snapshots VALUES (?,?,?,?,?,?)',
                               (identity,cohort,at,source,source_key,payload))
            if count % 500 == 0:
                db.commit()
                print(f'Forecast records indexed: {count}',flush=True)
        db.execute('INSERT INTO source_counts VALUES (?,?)',(source,count))
        db.commit()
        print(f'Source reduced: {count} records',flush=True)
    db.close()
    return database


def main():
    import boto3
    from botocore.config import Config
    cfg = json.loads(Path('research/historical_selection.json').read_text())
    output = Path('historical_export')
    output.mkdir(exist_ok=True)
    storage = ReadOnly(boto3.client('s3',
        endpoint_url=f'https://{ACCOUNT}.r2.cloudflarestorage.com',
        aws_access_key_id=os.environ['R2_ACCESS_KEY_ID'],
        aws_secret_access_key=os.environ['R2_SECRET_ACCESS_KEY'],
        config=Config(retries={'max_attempts': 5, 'mode': 'standard'},
                      max_pool_connections=12)))
    raw = get(storage, 'state/current.json')
    manifest = json.loads(raw)
    if manifest.get('version') != 1 or not isinstance(manifest.get('files'), dict):
        raise ValueError('Invalid checkpoint')
    index = manifest['files']
    evidence = {'exported_at': datetime.now(timezone.utc).isoformat(),
        'source_revision': os.environ.get('GITHUB_SHA'), 'manifest_sha256': sha(raw),
        'mode': cfg['mode']}
    if cfg['mode'] == 'inventory':
        with ThreadPoolExecutor(max_workers=8) as pool:
            rows = list(pool.map(lambda x: inspect_pointer(storage, x), sorted(index.items())))
        evidence['files'] = rows
        encoded = gzip.compress(json.dumps(evidence, ensure_ascii=False,
                               separators=(',', ':')).encode(), mtime=0)
        (output/'inventory.json.gz.box').write_bytes(sealed(encoded, cfg['recipient_public_key']))
        print(f'Inventory encrypted: {len(rows)} checkpoint paths; manifest {sha(raw)}', flush=True)
        return
    if cfg['mode'] not in ('export', 'reduce') or not cfg['paths']:
        raise ValueError('Explicit export selection required')
    paths = cfg['paths']
    if len(paths) != len(set(paths)) or any(p not in index or not allowed(p) for p in paths):
        raise ValueError('Invalid explicit source selection')
    evidence['files'] = {p: index[p] for p in paths}
    with tempfile.TemporaryDirectory(prefix='historical-readonly-') as tmp:
        root = Path(tmp)
        if cfg['mode'] == 'export':
            restore_subset(storage, BUCKET, root, index, paths, fast_restore=True)
        (root/'export_manifest.json').write_text(json.dumps(evidence, ensure_ascii=False))
        selected_files = None
        if cfg['mode'] == 'reduce':
            # Process one date at a time: retain the compact evidence database,
            # not tens of gigabytes of repeated input histories on the runner.
            for source in cfg['reduce_paths']:
                restore_subset(storage, BUCKET, root, index, [source], fast_restore=True)
                reduced = reduce_forecasts(root, [source])
                pointer = json.loads((root/source).read_bytes())
                if pointer.get('_storage') == 'arabsniper-audit-parts-v1':
                    for part in pointer['parts']:
                        (root/Path(source).parent/'_audit_parts'/(part['sha256']+'.json.gz')).unlink()
                (root/source).unlink()
            retain_paths = cfg.get('retain_paths',[])
            restore_subset(storage, BUCKET, root, index, retain_paths, fast_restore=True)
            selected_files = {reduced,root/'export_manifest.json'}
            for path in retain_paths:
                selected_files.add(root/path)
                pointer = json.loads((root/path).read_bytes())
                if pointer.get('_storage') == 'arabsniper-audit-parts-v1':
                    selected_files.update(root/Path(path).parent/'_audit_parts'/(p['sha256']+'.json.gz')
                                          for p in pointer['parts'])
        # Compress the transfer, split before encryption to keep RAM bounded.
        archive = root/'sources.tar.gz'
        with tarfile.open(archive, 'w:gz', compresslevel=2) as tar:
            for path in sorted(root.rglob('*')):
                if path.is_file() and path != archive and (selected_files is None or path in selected_files):
                    tar.add(path, arcname=path.relative_to(root), recursive=False)
        digest = hashlib.sha256()
        count = 0
        with archive.open('rb') as stream:
            while chunk := stream.read(16*1024*1024):
                count += 1
                digest.update(chunk)
                (output/f'sources.{count:04d}.box').write_bytes(sealed(chunk, cfg['recipient_public_key']))
        receipt = dict(evidence, transfer_sha256=digest.hexdigest(), transfer_parts=count,
                       transfer_bytes=archive.stat().st_size)
        (output/'receipt.json.gz.box').write_bytes(sealed(gzip.compress(
            json.dumps(receipt).encode(), mtime=0), cfg['recipient_public_key']))
        print(f'Export encrypted: {len(paths)} sources; {count} transfer parts; '
              f'{archive.stat().st_size} compressed bytes; manifest {sha(raw)}', flush=True)


if __name__ == '__main__':
    main()
