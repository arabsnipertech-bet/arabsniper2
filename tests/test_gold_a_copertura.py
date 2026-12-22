"""Coverage fix A (22/12/2026): Night restore resilience, Turkish Cup
provider name, per-fixture exclusion reasons. Greece/Super Cups stay closed.
Gold selection logic (PR #365) is untouched here."""
from copy import deepcopy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import gold_storage as gs
import night_scan_guard as guard
from gold_competitions import (EXCLUDED_SAMPLE_LIMIT, enforce_day,
                               fixture_allowed, profile, reason_label)
from matrix_pipeline import complete_day
from test_fast_checkpoint_reads import Store, feeds


def raw(fid, country, league, home='Casa', away='Ospite', kickoff='2026-12-23T17:30:00Z'):
    return {'fixture': {'id': fid, 'date': kickoff, 'status': {'short': 'NS'}},
            'league': {'country': country, 'name': league, 'id': 1, 'season': 2026},
            'teams': {'home': {'name': home, 'id': 11}, 'away': {'name': away, 'id': 22}}}


class TurkishCupAlias(unittest.TestCase):
    def test_provider_name_admitted_country_scoped(self):
        for country in ('Turkey', 'Türkiye', 'Turkiye'):
            for name in ('Türkiye Kupası', 'Turkiye Kupasi', 'Cup'):
                self.assertTrue(fixture_allowed(raw(1, country, name)), (country, name))
                self.assertEqual(profile({'country': country, 'name': name})['tier'],
                                 'national_cup')
        # Same name elsewhere, and Turkish Super Cup, stay closed.
        self.assertFalse(fixture_allowed(raw(2, 'Greece', 'Türkiye Kupası')))
        self.assertFalse(fixture_allowed(raw(3, 'Turkey', 'Super Cup')))

    def test_greece_and_super_cups_stay_closed_with_clear_label(self):
        self.assertFalse(fixture_allowed(raw(4, 'Greece', 'Super League 1')))
        self.assertFalse(fixture_allowed(raw(5, 'Italy', 'Supercoppa Italiana')))
        self.assertIn('Grecia non nella lista',
                      reason_label('Greece', 'Super League 1', 'competition_not_whitelisted'))
        self.assertIn('Supercoppa chiusa',
                      reason_label('Italy', 'Supercoppa Italiana', 'competition_not_whitelisted'))


class ExcludedSample(unittest.TestCase):
    def test_enforce_day_records_sample_and_is_idempotent(self):
        day = {'date': '2026-12-22', 'matches': [
            {'fixture': {'fixture_id': '1', 'kickoff': '2026-12-22T21:00:00Z',
                         'home': 'Inter', 'away': 'Lazio', 'country': 'Italy',
                         'league': 'Supercoppa Italiana', 'status_short': 'NS'}},
            {'fixture': {'fixture_id': '2', 'kickoff': '2026-12-22T20:00:00Z',
                         'home': 'Casa', 'away': 'Ospite', 'country': 'Italy',
                         'league': 'Serie A', 'status_short': 'NS'}}]}
        enforce_day(day)
        sample = day['gold_scope']['excluded_sample']
        self.assertEqual(len(sample), 1)
        self.assertEqual((sample[0]['home'], sample[0]['away']), ('Inter', 'Lazio'))
        self.assertIn('Supercoppa chiusa', sample[0]['reason_label'])
        once = deepcopy(day)
        enforce_day(day)
        self.assertEqual(day, once)

    def test_complete_day_records_provider_exclusions_with_reason(self):
        rows = [raw(10, 'Greece', 'Super League 1', 'Olympiacos', 'AEK Athens',
                    '2026-12-23T19:00:00Z'),
                raw(11, 'Turkey', 'Türkiye Kupası', 'Galatasaray', 'Mus Spor'),
                raw(12, 'Italy', 'Supercoppa Italiana', 'Inter', 'Lazio',
                    '2026-12-23T21:00:00Z')]

        def meta(r):
            return {'fixture_id': str(r['fixture']['id']), 'country': r['league']['country'],
                    'league': r['league']['name'], 'home': r['teams']['home']['name'],
                    'away': r['teams']['away']['name'], 'status_short': 'NS',
                    'kickoff': '2999-01-01T00:00:00Z'}

        class Client:
            odds_enricher = None
            fixture_schedules = {'2026-12-23': {'response': rows}}

            def get(self, path, params, **kwargs):
                return {'response': []}

        day = {'date': '2026-12-23', 'matches': []}
        complete_day({'fixture_meta': meta, '_result_payload': lambda x: None},
                     Client(), day, '2026-12-22T08:00:00Z')
        # Turkish Cup now enters the board; Greece/Super Cup do not.
        self.assertEqual([m['fixture']['fixture_id'] for m in day['matches']], ['11'])
        sample = {e['fixture_id']: e for e in day['gold_scope']['excluded_sample']}
        self.assertIn('Grecia non nella lista', sample['10']['reason_label'])
        self.assertIn('Supercoppa chiusa', sample['12']['reason_label'])
        self.assertEqual(day['gold_scope']['excluded_provider_fixtures'], 2)
        self.assertLessEqual(len(sample), EXCLUDED_SAMPLE_LIMIT)


class NightRestoreResilience(unittest.TestCase):
    def test_flaky_object_read_is_retried_until_verified(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            source, target = Path(a), Path(b)
            feeds(source)
            store = Store(source)
            real_get = store.get_object
            failures = {'n': 0}

            def flaky(Bucket, Key):
                if Key.startswith('state/objects/') and failures['n'] < 2:
                    failures['n'] += 1
                    raise ConnectionError('transient R2 read')
                return real_get(Bucket, Key)

            store.get_object = flaky
            with redirect_stdout(io.StringIO()), patch.object(gs, 'sleep', lambda s: None):
                gs.restore_fast(store, 'test', target, night=True)
            self.assertEqual(failures['n'], 2)
            self.assertTrue((target / 'data' / gs.GOLD_DAYS[0]).exists())

    def test_persistent_object_failure_still_raises_after_retries(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            source, target = Path(a), Path(b)
            feeds(source)
            store = Store(source)

            def broken(Bucket, Key):
                if Key.startswith('state/objects/'):
                    raise ConnectionError('R2 down')
                return dict(Body=io.BytesIO(store.objects[Key]))

            store.get_object = broken
            with redirect_stdout(io.StringIO()), patch.object(gs, 'sleep', lambda s: None):
                with self.assertRaises(ConnectionError):
                    gs.restore_fast(store, 'test', target, night=True)

    def test_night_restore_uses_fast_worker_count(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            source, target = Path(a), Path(b)
            feeds(source)
            store = Store(source)
            seen = []
            real_pool = gs.ThreadPoolExecutor

            def pool(max_workers=None, **kwargs):
                seen.append(max_workers)
                return real_pool(max_workers=max_workers, **kwargs)

            with redirect_stdout(io.StringIO()), patch.object(gs, 'ThreadPoolExecutor', pool):
                gs.restore_fast(store, 'test', target, night=True)
            self.assertIn(24, seen)

    def test_light_night_guard_reads_only_marker_and_day_boards(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            source, target = Path(a), Path(b)
            data = source / 'data'
            data.mkdir()
            now = guard.timestamp('2026-12-22T07:00:00+01:00')
            for i, date in enumerate(guard.window(now), 1):
                (data / f'arab_quote_day{i}.json').write_text(json.dumps(
                    {'date': date, 'matches': [], 'updated_at': '2026-12-22T03:00:00+01:00',
                     'refresh_status': 'ok'}))
            for name in gs.GOLD[3:]:
                (data / name).write_text('{}')
            (data / 'arab_quote_extra_archive.json').write_text('{"big":true}')
            guard.record_completion(source, '2026-12-22T02:20:00+01:00',
                                    '2026-12-22T03:00:00+01:00')
            store = Store(source)
            result = gs.night_already_complete(store, 'test', target)
            # Marker dates are 22-24/12; only true when run on that Rome date.
            today = guard.window(guard.datetime.now(guard.TZ))
            self.assertEqual(result, today == guard.window(now))
            read_objects = [k for k in store.reads if k.startswith('state/objects/')]
            self.assertLessEqual(len(read_objects), 4)
            self.assertFalse(list(target.rglob('*.json')))


if __name__ == '__main__':
    unittest.main()
