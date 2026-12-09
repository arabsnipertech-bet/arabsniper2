"""Read an additional date block and the cases raised for the weekend study."""

from collections import Counter
from contextlib import closing
import json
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
from v7_decision import GG, GG_FT, GOAL, RESULTS, UNDER15_PT, UNDER25_FT


DAYS = ('2026-12-07', '2026-12-08', '2026-12-09')
ROME = ZoneInfo('Europe/Rome')
CORE = {*RESULTS.values(), GG, GG_FT, GOAL['over15_ht'], GOAL['over25_ft']}
EXAMPLES = {'millonarios', 'independiente petrolero', 'floridsdorfer ac'}
TARGETS = CORE | {UNDER15_PT, UNDER25_FT}


def point(row, trace, event):
    q, f = row.get('quote') or {}, row.get('features') or {}
    pair = trace.get('partitions') or {}
    side = json.loads(event)['side']
    op, latest = pair.get('opening') or {}, pair.get('current') or {}
    fair0, fair = ((obs.get('fair') or {}).get(side) for obs in (op, latest))
    return {'odd': row.get('odd'), 'first_odd': q.get('opening_odd'), 'book': q.get('bookmaker'),
            'updated': q.get('provider_updated_at'), 'observed': q.get('quote_observed_at'),
            'supported': row.get('supported'), 'usable': trace.get('quote_usable'),
            'v7': row.get('calibrated'), 'stats': row.get('statistics'), 'fair': row.get('fair'),
            'net': f.get('opening_delta_pct'), 'leg': f.get('delta_pct'), 'paired': f.get('paired_books'),
            'fair_open': fair0 if str(pair.get('bookmaker_id')) == str(q.get('bookmaker_id')) else None,
            'fair_current': fair if str(pair.get('bookmaker_id')) == str(q.get('bookmaker_id')) else None,
            'counts': trace.get('observed_goal_samples'), 'qualification': (row.get('confirmation') or {}).get('label')}


def capture(record, source, matches):
    meta = record.get('fixture') or {}
    kickoff = stamp(meta.get('kickoff'))
    if not kickoff:
        return
    date = kickoff.astimezone(ROME).date().isoformat()
    example = any(s in str(meta.get('home')).casefold() for s in EXAMPLES)
    if date not in DAYS or date == DAYS[-1] and not example:
        return
    assessment = record.get('multimarket') or {}
    snapshot = (assessment.get('matrix') or {}).get('v7') or {}
    captured = stamp(snapshot.get('captured_at'))
    published = record.get('captured_at') if source == 'journal' else snapshot.get('captured_at')
    if not captured or not valid_snapshot(snapshot, meta, published):
        return
    key = str(meta['fixture_id']), kickoff
    if key in matches and captured <= stamp(matches[key]['captured']):
        return
    rows = (snapshot.get('measurement') or {}).get('markets') or {}
    markets = snapshot.get('markets') or {}
    selected = {role: {k: pick.get(k) for k in ('market_id', 'label', 'odd', 'probability', 'tier', 'decision_origin')}
                for role, pick in (snapshot.get('triad') or {}).items() if pick}
    events = TARGETS | {p['market_id'] for p in selected.values() if p['market_id']}
    matches[key] = {'id': key[0], 'date': date, 'kickoff': meta['kickoff'], 'example': example,
                    'league': meta.get('league'), 'home': meta['home'], 'away': meta['away'],
                    'captured': snapshot['captured_at'], 'source': source, 'snapshot_sha256': snapshot['sha256'],
                    'decision_policy': (snapshot.get('decision_paths') or {}).get('election_policy'),
                    'selected': selected, 'settlement': (record.get('settlement') or {}).get('result'),
                    'markets': {event: point(markets[event], rows.get(event) or {}, event)
                                for event in events if event in markets and markets[event].get('odd')}}


def collect(folder):
    storage, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    index = previous_manifest(storage, bucket)
    matches = {}
    paths = [f'auditordata/prematch_{day}.json' for day in DAYS]
    paths = [key for key in paths if key in index]
    if paths:
        restore_subset(storage, bucket, folder, index, paths, fast_restore=True)
        for key in paths:
            with open_verified_json(folder / key) as stream:
                for _, record in ijson.kvitems(stream, 'analysis_updates', use_float=True):
                    if record.get('publication_snapshot') and not record.get('retrospective'):
                        capture(record, 'journal', matches)
    board = folder / 'board.json'
    with closing(storage.get_object(Bucket=bucket, Key='arab_quote_day1.json')['Body']) as stream, board.open('wb') as out:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            out.write(chunk)
    for path in ('current_day_archive.matches', 'matches'):
        with board.open('rb') as stream:
            for record in ijson.items(stream, path + '.item', use_float=True):
                capture(record, 'board', matches)
    return {'matches': list(matches.values()), 'journal_dates': [k[-15:-5] for k in paths],
            'provider_calls': 0, 'checkpoint_writes': 0}


if __name__ == '__main__':
    with TemporaryDirectory() as work:
        report = collect(Path(work))
    path = Path('encrypted-review/private-fixture.enc.json')
    encrypt_report(report, Path(__file__).with_name('fixture-study-receiver.pem'), path)
    payload = path.read_text()
    for start in range(0, len(payload), 900):
        print('SEALED_VALIDATION', start // 900, payload[start:start+900])
    print('Verified matches by date:', dict(Counter(m['date'] for m in report['matches'])))
