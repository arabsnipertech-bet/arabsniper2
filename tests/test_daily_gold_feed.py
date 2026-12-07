import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))

SPEC = importlib.util.spec_from_file_location('daily_gold_engine', ROOT / 'src' / '3appdays.py')
ENGINE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = ENGINE
SPEC.loader.exec_module(ENGINE)
_write_daily_gold_feed = ENGINE._write_daily_gold_feed


def match(fixture_id, kickoff, captured, marker):
    return {'fixture': {'fixture_id': fixture_id, 'kickoff': kickoff, 'match': marker},
            'multimarket': {'matrix': {'v7': {'status': 'published', 'captured_at': captured}}}}


class DailyGoldFeedTests(unittest.TestCase):
    def test_writer_keeps_latest_valid_photo_on_actual_rome_day(self):
        day = {
            'day': 5,
            'date': '2026-12-05',
            'matches': [
                match(100, '2026-12-05T20:00:00+01:00', '2026-12-01T10:00:00+01:00', 'old-photo'),
                match(100, '2026-12-05T20:00:00+01:00', '2026-12-05T18:00:00+01:00', 'latest-photo'),
                match(101, '2026-12-04T20:00:00+01:00', '2026-12-04T18:00:00+01:00', 'wrong-day'),
            ],
        }
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'arab_quote_day5.json'
            written = _write_daily_gold_feed(target, day)
            stored = json.loads(target.read_text(encoding='utf-8'))
        for payload in (written, stored):
            self.assertEqual([row['fixture']['fixture_id'] for row in payload['matches']], [100])
            self.assertEqual(payload['matches'][0]['fixture']['match'], 'latest-photo')


if __name__ == '__main__':
    unittest.main()
