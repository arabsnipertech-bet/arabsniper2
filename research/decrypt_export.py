"""Decrypt an authenticated research export locally, never on public runners."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import tarfile
import zipfile
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


def decrypt(raw, private):
    if raw[:5] != b'ARBH1':
        raise ValueError('Unrecognized encrypted envelope')
    shared = private.exchange(X25519PublicKey.from_public_bytes(raw[5:37]))
    key = HKDF(algorithm=hashes.SHA256(), length=32, salt=None,
               info=b'arabsniper-historical-export-v1').derive(shared)
    return AESGCM(key).decrypt(raw[37:49], raw[49:], raw[:49])


def main():
    p = argparse.ArgumentParser()
    p.add_argument('archive', type=Path)
    p.add_argument('key', type=Path)
    p.add_argument('output', type=Path)
    args = p.parse_args()
    private = X25519PrivateKey.from_private_bytes(args.key.read_bytes())
    args.output.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(args.archive) as z:
        names = sorted(z.namelist())
        if 'inventory.json.gz.box' in names:
            raw = gzip.decompress(decrypt(z.read('inventory.json.gz.box'), private))
            (args.output/'inventory.json').write_bytes(raw)
            print('Inventory decrypted and authenticated')
            return
        receipt = json.loads(gzip.decompress(decrypt(z.read('receipt.json.gz.box'), private)))
        parts = [n for n in names if n.startswith('sources.') and n.endswith('.box')]
        if len(parts) != receipt['transfer_parts']:
            raise ValueError('Missing transfer parts')
        target = args.output/'sources.tar.gz'
        digest = hashlib.sha256()
        with target.open('wb') as stream:
            for name in parts:
                raw = decrypt(z.read(name), private)
                stream.write(raw)
                digest.update(raw)
        if target.stat().st_size != receipt['transfer_bytes'] or digest.hexdigest() != receipt['transfer_sha256']:
            raise ValueError('Transfer checksum mismatch')
        with tarfile.open(target, 'r:gz') as tar:
            tar.extractall(args.output/'sources', filter='data')
        (args.output/'receipt.json').write_text(json.dumps(receipt, ensure_ascii=False))
        print(f'Authenticated and extracted {len(receipt["files"])} source pointers')


if __name__ == '__main__':
    main()
