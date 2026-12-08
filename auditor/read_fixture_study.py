"""Read only the Gold prematch observations for the two requested leagues."""

from collections import Counter
from contextlib import closing
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import ijson

from audit_storage import open_verified_json
from gold_storage import client, previous_manifest, restore_subset
from multimarket_model import stamp
from published_gold_export import encrypt_report
from v7_archive import valid_snapshot
from v7_decision import GG, GG_FT, GOAL, RESULTS, UNDER25_FT


DAY = '2026-12-08'
ROME = ZoneInfo('Europe/Rome')
COMPETITIONS = {2: 'Champions League', 40: 'Championship'}
TARGETS = {GOAL['over15_ht'], GG}
MARKETS = TARGETS | {GG_FT, UNDER25_FT, RESULTS['1'], RESULTS['2']}
QUOTE_FIELDS = ('label', 'odd', 'statistics', 'calibrated', 'fair', 'quote', 'supported', 'quote_state')


def load_match(item, source, matches):
    fixture = item.get('fixture') or {}
    league = COMPETITIONS.get(fixture.get('league_id')) or next(
        (name for name in COMPETITIONS.values() if (
            name == 'Championship' and fixture.get('league') == 'Championship' and fixture.get('country') == 'England'
            or name == 'Champions League' and fixture.get('league') == 'UEFA Champions League')), None)
    kickoff = stamp(fixture.get('kickoff'))
    if not league or not kickoff or kickoff.astimezone(ROME).date().isoformat() != DAY:
        return
    fid = str(fixture.get('fixture_id'))
    matrix = (item.get('multimarket') or {}).get('matrix') or {}
    snapshot = matrix.get('v7') or {}
    captured = stamp(snapshot.get('captured_at'))
    observed = item.get('captured_at') if source == 'journal' else snapshot.get('captured_at')
    if not captured or not valid_snapshot(snapshot, fixture, observed):
        return
    key = (fid, kickoff)
    if key in matches and captured <= stamp(matches[key]['captured_at']):
        return
    measurement = (snapshot.get('measurement') or {}).get('markets') or {}
    verdict = (snapshot.get('decision_paths') or {}).get('market') or {}
    matches[key] = {
        'fixture': {k: fixture.get(k) for k in ('fixture_id', 'kickoff', 'home', 'away', 'league_id')},
        'league': league,
        'captured_at': snapshot['captured_at'],
        'snapshot_sha256': snapshot['sha256'],
        'source': source,
        'verdict': verdict.get('verdict'),
        'offers': {key: {**{field: row.get(field) for field in QUOTE_FIELDS},
                         'usable': (measurement.get(key) or {}).get('quote_usable'),
                         'partitions': (measurement.get(key) or {}).get('partitions'),
                         'check': (row.get('confirmation') or {}).get('label')}
                   for key, row in (snapshot.get('markets') or {}).items() if key in MARKETS and row.get('odd')},
        'picks': {role: {k: row.get(k) for k in ('market_id', 'label', 'odd', 'tier', 'decision_origin', 'no_bet_reason')}
                  for role, row in (snapshot.get('triad') or {}).items() if row},
    }


def read_matches(root):
    storage, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    board = root / 'published.json'
    response = storage.get_object(Bucket=bucket, Key='arab_quote_day1.json')
    with closing(response['Body']) as stream, board.open('wb') as out:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            out.write(block)
    matches = {}
    for label, path in (('frozen', 'current_day_archive.matches'), ('current', 'matches')):
        with board.open('rb') as stream:
            for item in ijson.items(stream, path + '.item', use_float=True):
                load_match(item, label, matches)
    counts = Counter(match['league'] for match in matches.values())
    if counts['Champions League'] < 9 or counts['Championship'] < 8:
        index = previous_manifest(storage, bucket)
        path = f'auditordata/prematch_{DAY}.json'
        if path in index:
            restore_subset(storage, bucket, root, index, [path], fast_restore=True)
            with open_verified_json(root / path) as stream:
                for _, item in ijson.kvitems(stream, 'analysis_updates', use_float=True):
                    if item.get('publication_snapshot') and not item.get('retrospective'):
                        load_match(item, 'journal', matches)
    return {'matches': list(matches.values()), 'board_modified': response['LastModified'].isoformat(),
            'provider_calls': 0, 'checkpoint_writes': 0}


if __name__ == '__main__':
    with TemporaryDirectory() as work:
        report = read_matches(Path(work))
    output = Path('encrypted-review/private-fixture.enc.json')
    encrypt_report(report, Path(__file__).with_name('fixture-study-receiver.pem'), output)
    payload = output.read_text()
    for start in range(0, len(payload), 900):
        print('SEALED_LEAGUES', start // 900, payload[start:start+900])
    print('Verified matches by league:', dict(Counter(m['league'] for m in report['matches'])))
