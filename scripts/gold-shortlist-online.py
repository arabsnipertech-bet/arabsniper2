"""Verify the deployed Gold report using the existing owner smoke-test session pattern."""

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import secrets
import subprocess
from tempfile import TemporaryDirectory
import time

import requests


ROOT = Path(__file__).resolve().parents[1]
ORIGIN = 'https://arabsniperbet.com'
SESSION_COOKIE = '__Host-gold_session_24h'


def main():
    # Pages and the Gold cache are published by separately triggered workflows.
    verify_shadow = os.environ.get('VERIFY_SHADOW') == 'true'
    verify_reserves = os.environ.get('VERIFY_RESERVES') == 'true'
    verify_triad = os.environ.get('VERIFY_TRIAD_PRIORITY') == 'true'
    marker = ('id="goldReserves"' if verify_reserves else
              'function renderGoldShadow(' if verify_shadow else 'function renderGoldShortlist(')
    for attempt in range(45):
        response = requests.get(ORIGIN+'/gold-dashboard-live', timeout=20)
        if response.ok and marker in response.text:
            break
        time.sleep(8)
    else:
        raise AssertionError('The deployed Gold page does not contain the new panel')
    url = ORIGIN+'/api/gold-data/arab_quote_model_research.json'
    assert requests.get(url, timeout=20).status_code == 401, 'Gold catalog protection failed'

    spec = importlib.util.spec_from_file_location('gold_ops', ROOT/'scripts/deploy-telegram-campaign.py')
    ops = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ops)
    token = secrets.token_hex(32)
    digest = hashlib.sha256(f'{SESSION_COOKIE}:{token}'.encode()).hexdigest()
    ops.query('INSERT INTO gold_sessions(digest,email,expires_at) VALUES (?,?,?)',
              [digest, 'bruno.pirolo@gmail.com', int(time.time())+600])
    try:
        with TemporaryDirectory(prefix='shortlist-live-') as folder:
            path = Path(folder)/'session.json'
            path.touch(mode=0o600)
            path.write_text(json.dumps({'token': token, 'release_after': os.environ['RELEASE_AFTER'],
                                        'verify_shadow': verify_shadow, 'verify_reserves': verify_reserves,
                                        'verify_triad': verify_triad}))
            result = subprocess.run(['node', 'tests/browser_gold_shortlist_live.cjs', str(path)],
                                    cwd=ROOT, capture_output=True, text=True, timeout=230, check=False)
            for line in result.stdout.splitlines():
                if line.startswith('GOLD_SHORTLIST_CHECK '):
                    print(line, flush=True)
            assert result.returncode == 0, 'Authenticated live browser verification failed'
    finally:
        ops.query('DELETE FROM gold_sessions WHERE digest=?', [digest])


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        raise SystemExit('Gold shortlist verification: ' +
                         (str(error) if isinstance(error, AssertionError) else type(error).__name__)) from None
