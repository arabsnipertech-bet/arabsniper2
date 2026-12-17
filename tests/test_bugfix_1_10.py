import importlib.util
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from gold_live_watch import proximity_watch
from history_cache import descriptor
from refresh_opportunities import cached_refresh_safe
from v7_probability import stamp

spec = importlib.util.spec_from_file_location('bugfix_engine', ROOT / 'src/3appdays.py')
engine = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = engine
spec.loader.exec_module(engine)


def client(responses):
    c = engine.APIClient('test-only')
    c._get_page = Mock(side_effect=responses)
    return c


class Bugfix110Tests(unittest.TestCase):
    def test_1_fixture_without_triad_prices_is_watched_for_primaries(self):
        ko = '2026-12-17T20:00:00Z'
        m = {'fixture': {'fixture_id': 7, 'kickoff': ko, 'status_short': 'NS'},
             'multimarket': {'matrix': {}}}
        watch = proximity_watch([m], stamp('2026-12-17T12:00:00Z'))
        self.assertIn('7', watch)
        labels = {p['label'] for p in watch['7']['prices']}
        self.assertTrue({'Over 1,5 PT', 'GG PT', '2 FT'} <= labels)
        self.assertTrue(all(p['book'] == '*' for p in watch['7']['prices']))

    def test_4_deterministic_http_error_not_retried(self):
        c = engine.APIClient('test-only')
        response = Mock(status_code=400, text='bad', headers={})
        c.session.get = Mock(return_value=response)
        c._throttle = Mock()
        self.assertIsNone(c._get_page('fixtures', {'id': 1}, use_cache=False))
        self.assertEqual(c.session.get.call_count, 1)
        self.assertEqual(c.api_retry_skipped_deterministic, 1)

    def test_5_generic_pagination_merges_and_alerts_partial(self):
        page1 = {'paging': {'current': 1, 'total': 2}, 'response': [{'id': 1}]}
        page2 = {'paging': {'current': 2, 'total': 2}, 'response': [{'id': 2}]}
        result = client([page1, page2]).get('odds/bookmakers', {}, use_cache=False)
        self.assertEqual([r['id'] for r in result['response']], [1, 2])
        self.assertTrue(result['collection']['complete'])
        c = client([dict(page1), None])
        result = c.get('fixtures', {'date': '2026-12-17'}, use_cache=False)
        self.assertEqual(len(result['response']), 1)
        self.assertFalse(result['collection']['complete'])
        self.assertEqual(c.pagination_incomplete_generic, 1)
        self.assertTrue(c.pagination_alerts)

    def test_6_h2h_finished_only_with_fallback_and_cache_shape(self):
        finished = {'fixture': {'id': 1, 'date': '2026-12-01T20:00:00Z',
                                'status': {'short': 'FT'}},
                    'league': {'name': 'Serie A', 'country': 'Italy'},
                    'teams': {'home': {'id': 10, 'name': 'Alpha'}, 'away': {'id': 20, 'name': 'Beta'}},
                    'goals': {'home': 2, 'away': 1},
                    'score': {'halftime': {'home': 1, 'away': 1}}}
        calls = []
        fake = Mock()
        fake.get.side_effect = lambda path, params: calls.append(params) or {'response': [finished]}
        rows = engine.get_h2h_matches(fake, 10, 20)
        self.assertEqual(len(rows), 1)
        self.assertEqual(calls[0]['status'], 'FT-AET-PEN')
        self.assertIsNotNone(descriptor('fixtures/headtohead',
                                        {'h2h': '10-20', 'last': 5, 'status': 'FT-AET-PEN'}))
        fake.get.side_effect = [{'response': []}, {'response': [finished]}]
        self.assertEqual(len(engine.get_h2h_matches(fake, 10, 20)), 1)

    def test_7_preserved_rescheduled_kickoff_updates_meta(self):
        item = {'fixture': {'fixture_id': 7, 'kickoff': '2026-12-17T20:00:00Z'}}
        row = {'fixture': {'date': '2026-12-18T20:00:00Z',
                           'status': {'short': 'NS', 'long': 'Not Started', 'elapsed': None}}}
        out = engine._preserve_existing_match(item, row, 'failed_refresh')
        self.assertEqual(out['fixture']['kickoff'], '2026-12-18T20:00:00Z')
        self.assertEqual(out['fixture']['kickoff_rescheduled_from'], '2026-12-17T20:00:00Z')

    def test_9_fast_trigger_paths_and_cached_refresh(self):
        workflow = (ROOT / '.github/workflows/fast_scan.yml').read_text()
        for path in ('src/interceptor.py', 'src/two_engines.py', 'src/v7_triad.py',
                     'src/near_kickoff_quotes.py', '.github/workflows/fast_scan.yml'):
            self.assertIn(f"- '{path}'", workflow)
        self.assertTrue(cached_refresh_safe(['src/interceptor.py']))
        self.assertTrue(cached_refresh_safe(['src/two_engines.py']))
        self.assertTrue(cached_refresh_safe(['.github/workflows/fast_scan.yml']))
        self.assertFalse(cached_refresh_safe([]))
        self.assertFalse(cached_refresh_safe(['src/v7_probability.py']))


if __name__ == '__main__':
    unittest.main()
