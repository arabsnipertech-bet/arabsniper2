"""Owner-requested 4-6 December report: authenticated source reads only.

No forecast calculation, provider refresh, private checkpoint or public writes.
Only an encrypted artifact leaves the runner; its key is held by the analyst.
"""
import base64
from datetime import date, datetime
import gzip
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'src'))
import ijson
from audit_journal import journals_for_day, LEGACY_PRIORITY_DAYS
from audit_storage import open_verified_json, read_store
from audit_official_scores import read_live_scores, use_stored_scores
from gold_storage import client, sha, restore_subset, read_checkpoint_object
from v7_archive import valid_snapshot, ROME
from multimarket_model import stamp

DATES = ('2026-12-04', '2026-12-05', '2026-12-06')


class ReadOnlyStorage:
    def __init__(self, storage):
        self.storage = storage

    def get_object(self, **args):
        return self.storage.get_object(**args)


def candidates(path, source, best):
    count = 0
    with open_verified_json(path) as stream:
        for key, row in ijson.kvitems(stream, 'analysis_updates', use_float=True):
            if not row.get('publication_snapshot') or row.get('retrospective'):
                continue
            fixture = row.get('fixture') or {}
            kickoff = stamp(fixture.get('kickoff'))
            if not kickoff or kickoff.astimezone(ROME).date().isoformat() not in DATES:
                continue
            assessment = row.get('multimarket') or {}
            matrix = assessment.get('matrix') or {}
            v7 = matrix.get('v7') or {}
            if not valid_snapshot(v7, fixture, row.get('captured_at')):
                continue
            fid = str(fixture['fixture_id'])
            identity = (kickoff.astimezone(ROME).date().isoformat(), fid)
            at = stamp(row['captured_at'])
            prior = best.get(identity)
            count += 1
            if prior and stamp(prior['published_at']) >= at:
                continue
            ids = {p['market_id'] for p in (v7.get('triad') or {}).values() if p and p.get('market_id')}
            selected = [r for r in matrix.get('rows', []) if r.get('id') in ids
                        or r.get('market_id') in ids
                        or (r.get('spec') or {}).get('kind') == 'result'
                        and (r.get('spec') or {}).get('period') == 'ft']
            best[identity] = dict(fixture=fixture, published_at=row['captured_at'],
                model_id=assessment.get('model_id'), v7=v7, selected_matrix_rows=selected,
                source=source, source_key=key, saved_result=(row.get('settlement') or {}).get('result'))
    return count


def encrypt(report):
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    public = serialization.load_pem_public_key((ROOT/'auditor/gold-pdf-recipient.pem').read_bytes())
    key, nonce, aad = AESGCM.generate_key(bit_length=256), os.urandom(12), b'arabsniper-gold-pdf-20261207-v1'
    plain = gzip.compress(json.dumps(report, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode())
    wrapped = public.encrypt(key, padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None))
    envelope = {k:base64.b64encode(v).decode() for k,v in dict(key=wrapped, nonce=nonce, aad=aad,
        ciphertext=AESGCM(key).encrypt(nonce, plain, aad)).items()}
    target = ROOT/'encrypted-review/gold-dec04-06.enc.json'
    target.parent.mkdir(exist_ok=True)
    target.write_text(json.dumps(envelope))


def main():
    storage, bucket = ReadOnlyStorage(client(fast_restore=True)), os.environ['R2_BUCKET']
    manifest_raw = read_checkpoint_object(storage, bucket, 'state/current.json')
    manifest = json.loads(manifest_raw)
    if manifest.get('version') != 1 or not isinstance(manifest.get('files'), dict):
        raise ValueError('Invalid source manifest')
    index = manifest['files']
    best, sources, counts, gaps = {}, {}, {}, []
    report = dict(dates=DATES, generated_at=datetime.now(ROME).isoformat(), read_only=True,
        provider_calls=0, checkpoint_writes=0, source_revision=os.environ.get('GITHUB_SHA'),
        checkpoint_sha256=sha(manifest_raw), sources=sources, input_records=counts, gaps=gaps,
        records=[])
    paths = sorted({p for d in DATES for p in journals_for_day(index, date.fromisoformat(d),
        legacy_days=LEGACY_PRIORITY_DAYS) if p.endswith('_policies.json')})
    print(f'Read-only export: {len(paths)} immutable policy journals selected', flush=True)
    with TemporaryDirectory() as work:
        root = Path(work)
        restore_subset(storage, bucket, root, index, paths, fast_restore=True)
        for n, path in enumerate(paths, 1):
            counts[path] = candidates(root/path, path, best)
            sources[path] = index[path]['sha256']
            print(f'Verified policy source {n}/{len(paths)}; eligible publications {counts[path]}', flush=True)
        # Already frozen per-day records are a fallback if ordinary ingestion
        # has removed old pending journals. Never read the global master.
        for d in DATES:
            path = f'auditordata/prematch_{d}.json'
            if not any(day == d for day, fid in best) and path in index:
                print(f'Reading saved dated source for {d}', flush=True)
                restore_subset(storage, bucket, root, index, [path], fast_restore=True)
                counts[path] = candidates(root/path, path, best)
                sources[path] = index[path]['sha256']
            if not any(day == d for day, fid in best):
                gaps.append(dict(date=d, reason='no_valid_publication_snapshot_in_available_sources'))
        # Receipts already contain the normalized scores. Do not download the
        # large settled-observation ledgers just to read their result fields.
        result_paths = []
        for d in DATES:
            receipt = f'auditarchive/prematch_{d}_v7_evidence.json'
            v7 = f'auditarchive/prematch_{d}_v7.json'
            if receipt in index:
                result_paths.append(receipt)
            elif v7 in index:
                result_paths.append(v7)
        restore_subset(storage, bucket, root, index, result_paths, fast_restore=True)
        saved = {}
        for path in result_paths:
            value = read_store(root/path, {})
            sources[path] = index[path]['sha256']
            d = path.split('prematch_', 1)[1][:10]
            for fid, row in (value.get('fixtures') or {}).items():
                if row.get('result'):
                    saved[(d,str(fid))] = row
        fixtures = {fid:row['fixture']['kickoff'] for (d,fid),row in best.items()}
        live = read_live_scores(fixtures, datetime.now(ROME))
        for (d, fid), row in sorted(best.items()):
            entry = saved.get((d,fid)) or {}
            same_kickoff = not entry.get('kickoff') or stamp(entry['kickoff']) == stamp(row['fixture']['kickoff'])
            original = entry.get('result') if same_kickoff else None
            original = original or row.get('saved_result')
            scores, disputes = use_stored_scores({fid:row['fixture']['kickoff']},
                                                {fid:original} if original else {}, live)
            row.update(date=d, result=scores.get(fid), score_conflict=fid in disputes)
            report['records'].append(row)
        report['generated_at'] = datetime.now(ROME).isoformat()
        encrypt(report)
        print(json.dumps({'exported':{d:sum(r['date']==d for r in report['records']) for d in DATES},
                          'saved_live_scores':len(live), 'gap_dates':[g['date'] for g in gaps]}), flush=True)


if __name__ == '__main__':
    main()
