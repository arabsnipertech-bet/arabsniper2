import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from test_gold_shortlist_shadow import ShadowStore
from test_gold_triad_reserves import reserve_publication
from test_v7_shortlist import DAY, NOW, history, publication
from audit_journal import journal_path
from audit_storage import write_store
from gold_shortlist_publication import CATALOG_FIELD, HISTORY_CACHE, recent_history
from gold_storage import GOLD, previous_manifest, publish
from v7_shortlist import PROTOCOL, stamp


class GoldShortlistPublication(unittest.TestCase):
    def test_from_current_journal_to_private_catalog_and_cache(self):
        storage = ShadowStore()
        now = stamp(NOW)
        storage.when = now
        with TemporaryDirectory() as folder, patch('gold_storage.datetime') as clock:
            root = Path(folder)
            (root/'data').mkdir()
            clock.now.return_value = now
            for name in GOLD:
                write_store(root/'data'/name, {'matches': []})

            active = publication('visible')
            invisible = publication('outside-gold')
            unrelated = publication('prior-version')
            reserve = reserve_publication()
            board = {'date': str(DAY), 'matches': [
                {**active, 'gold_scope': {'allowed': True}}, {**invisible, 'gold_scope': {'allowed': False}},
                {**reserve, 'gold_scope': {'allowed': True}},
            ]}
            write_store(root/'data'/GOLD[0], board)
            publish(storage, 'test', root)
            self.assertNotIn(CATALOG_FIELD, self.catalog_day(storage))

            path = journal_path(root/'data', 'policies', now, str(DAY))
            write_store(path, {'analysis_updates': {'a': active, 'b': invisible, 'c': unrelated, 'd': reserve}})
            publish(storage, 'test', root)
            empty = self.catalog_day(storage)[CATALOG_FIELD]
            self.assertEqual(empty['proposals'], [])
            self.assertTrue(empty['empty_reason'])
            self.assertTrue(any('Campione' in r['reason'] for r in empty['exclusions']))

            historical = root/'auditarchive'/'prematch_2026-12-10_v7.json'
            write_store(historical, history())
            expected_history = historical.read_bytes()
            publish(storage, 'test', root)
            result = self.catalog_day(storage)[CATALOG_FIELD]
            self.assertEqual(result['protocol'], PROTOCOL)
            self.assertEqual([r['fixture_id'] for r in result['proposals']], ['visible'])
            self.assertEqual(result['historical_fixtures'], 60)
            self.assertEqual(historical.read_bytes(), expected_history)
            self.assertNotIn(CATALOG_FIELD, json.loads(storage.objects[GOLD[0]]))
            self.assertNotIn('first_half_observations', result)
            self.assertNotIn('excluded', result)
            catalog = json.loads(storage.objects['arab_quote_model_research.json'])
            self.assertIn('_gold_shadow_receipt', catalog)
            self.assertEqual(catalog['_gold_shadow']['pending']['n'], 1)
            self.assertGreater(catalog['_gold_shadow']['observations'], 1)
            reserves = catalog['_gold_triad_reserves_by_day'][str(DAY)]
            self.assertEqual(self.catalog_day(storage)['_gold_triad_reserves'], reserves)
            self.assertEqual(reserves['selected'], 3)
            raw = json.loads(storage.objects[GOLD[0]])
            self.assertNotIn('_gold_triad_reserves', raw)
            self.assertEqual(catalog['_gold_shadow']['reserves']['pending']['n'], 3)
            original = next(row for row in raw['matches'] if row['fixture']['fixture_id'] == 'reserve')
            self.assertEqual(original['multimarket']['matrix']['v7']['triad']['most_probable']['tier'], 'NO_BET')

            cache = storage.objects[HISTORY_CACHE]
            index = previous_manifest(storage, 'test')
            with patch('gold_shortlist_publication.restore_subset', wraps=None) as restore:
                self.assertEqual(len(recent_history(storage, 'test', index, now)), 120)
                restore.assert_not_called()
            self.assertEqual(storage.objects[HISTORY_CACHE], cache)

            write_store(historical, history(outcome=0))
            publish(storage, 'test', root)
            self.assertNotEqual(storage.objects[HISTORY_CACHE], cache)
            revised = self.catalog_day(storage)[CATALOG_FIELD]
            self.assertEqual(revised['proposals'], [])
            self.assertTrue(any('frequenza storica' in r['reason'] for r in revised['exclusions']))

    @staticmethod
    def catalog_day(storage):
        return json.loads(storage.objects['arab_quote_model_research.json'])['_gold_browser_days'][GOLD[0]]
