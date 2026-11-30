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
    if cfg['mode'] != 'export' or not cfg['paths']:
        raise ValueError('Explicit export selection required')
    paths = cfg['paths']
    if len(paths) != len(set(paths)) or any(p not in index or not allowed(p) for p in paths):
        raise ValueError('Invalid explicit source selection')
    evidence['files'] = {p: index[p] for p in paths}
    with tempfile.TemporaryDirectory(prefix='historical-readonly-') as tmp:
        root = Path(tmp)
        restore_subset(storage, BUCKET, root, index, paths, fast_restore=True)
        (root/'export_manifest.json').write_text(json.dumps(evidence, ensure_ascii=False))
        # Compress the transfer, split before encryption to keep RAM bounded.
        archive = root/'sources.tar.gz'
        with tarfile.open(archive, 'w:gz', compresslevel=2) as tar:
            for path in sorted(root.rglob('*')):
                if path.is_file() and path != archive:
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
