"""Read the archived prematch pairs for the matches raised in Gold's review."""

from contextlib import closing
from datetime import datetime, timezone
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
CASES = {
    'Benevento': ('Benevento', ('Padova',)),
    'Amarante': ('Amarante', ('AVS', 'AFS')),
    'Ascoli': ('Ascoli', ('Juve Stabia',)),
    'Viking': ('Viking', ('Feyenoord',)),
    'Villarreal': ('Villarreal', ('Sabah',)),
    'VVV': ('VVV', ('Waalwijk', 'RKC')),
    'Vicenza': ('Vicenza', ('Mantova',)),
    'Carrarese': ('Carrarese', ('Pisa',)),
}
MARKETS = {GG, GG_FT, GOAL['over15_ht'], GOAL['over25_ft'], UNDER25_FT, *RESULTS.values()}
FIELDS = ('label', 'odd', 'statistics', 'calibrated', 'fair', 'quote', 'supported', 'quote_state')


def load_case(item, source, cases):
    fixture = item.get('fixture') or {}
    kickoff = stamp(fixture.get('kickoff'))
    if not kickoff or kickoff >= datetime.now(timezone.utc) or kickoff.astimezone(ROME).date().isoformat() != DAY:
        return
    case = next((name for name, (home, away) in CASES.items()
                 if home.casefold() in str(fixture.get('home')).casefold() and
                 any(team.casefold() in str(fixture.get('away')).casefold() for team in away)), None)
    if case is None:
        return
    matrix = (item.get('multimarket') or {}).get('matrix') or {}
    snapshot = matrix.get('v7') or {}
    observed = item.get('captured_at') if source == 'journal' else snapshot.get('captured_at')
    if not valid_snapshot(snapshot, fixture, observed):
        return
    captured = stamp(snapshot['captured_at'])
    if case in cases and captured <= stamp(cases[case]['captured_at']):
        return
    measurement = (snapshot.get('measurement') or {}).get('markets') or {}
    cases[case] = {
        'source': source, 'captured_at': snapshot['captured_at'], 'published_at': observed,
        'snapshot_sha256': snapshot['sha256'],
        'fixture': {k: fixture.get(k) for k in ('fixture_id', 'kickoff', 'home', 'away', 'league')},
        'field': (snapshot.get('decision_paths') or {}).get('field'),
        'market': (snapshot.get('decision_paths') or {}).get('market'),
        'statistics': snapshot.get('statistics'),
        'offers': {key: {**{field: row.get(field) for field in FIELDS},
                         'partitions': (measurement.get(key) or {}).get('partitions'),
                         'recent_flow': (measurement.get(key) or {}).get('flow_fields')}
                   for key, row in (snapshot.get('markets') or {}).items() if key in MARKETS and row.get('odd')},
        'picks': {role: {k: row.get(k) for k in ('label', 'odd', 'tier', 'decision_origin', 'no_bet_reason')}
                  for role, row in (snapshot.get('triad') or {}).items() if row},
    }


def review(root):
    storage, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    board = root / 'published.json'
    response = storage.get_object(Bucket=bucket, Key='arab_quote_day1.json')
    with closing(response['Body']) as stream, board.open('wb') as out:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            out.write(block)
    cases = {}
    for label, path in (('frozen', 'current_day_archive.matches'), ('current', 'matches')):
        with board.open('rb') as stream:
            for item in ijson.items(stream, path + '.item', use_float=True):
                load_case(item, label, cases)
    if len(cases) < len(CASES):
        index = previous_manifest(storage, bucket)
        name = f'auditordata/prematch_{DAY}.json'
        if name in index:
            restore_subset(storage, bucket, root, index, [name], fast_restore=True)
            with open_verified_json(root / name) as stream:
                for _, item in ijson.kvitems(stream, 'analysis_updates', use_float=True):
                    if item.get('publication_snapshot') and not item.get('retrospective'):
                        load_case(item, 'journal', cases)
    return {'cases': cases, 'missing': sorted(CASES.keys() - cases.keys()),
            'board_modified': response['LastModified'].isoformat(), 'provider_calls': 0, 'checkpoint_writes': 0}


if __name__ == '__main__':
    with TemporaryDirectory() as work:
        report = review(Path(work))
    output = Path('encrypted-review/private-fixture.enc.json')
    encrypt_report(report, Path(__file__).with_name('fixture-study-receiver.pem'), output)
    payload = output.read_text()
    for start in range(0, len(payload), 900):
        print('SEALED_CASES', start // 900, payload[start:start+900])
    print('Verified prematch cases:', len(report['cases']), '/', len(CASES))
