import io
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))

from noon_board import build_board, fingerprint, gate_reason, noon_env, should_write, write_board

SLOT = '2026-12-15T12:00:00+01:00'


def market(label, odd, probability, evaluation, **features):
    return {
        'label': label, 'odd': odd, 'calibrated': probability, 'fair': .50,
        'statistics': .48, 'ev': probability * odd - 1,
        'quote': {'bookmaker': 'Book QA', 'bookmaker_id': 'book-a'},
        'features': {'margin_pct': 4.5, 'oci': 23.1, 'oci_state': 'confirmed',
                     'delta_pct': -1.0, 'net_delta_pct': -2.0,
                     'opening_delta_pct': -2.0, 'paired_books': 3,
                     'agreeing_books': 2, 'persistence': .5, 'reversal': False,
                     **features},
        'triad_evaluation': evaluation,
    }


def day():
    markets = {
        'over25': market('Over 2,5 FT', 2.0, .55,
                         {'most_probable': 'pubblicata', 'high_odds_shot': 'fuori_fascia'}),
        'gg': market('GG FT', 1.9, .52, {'most_probable': 'alternativa'}),
        'under': market('Under 2,5 FT', 1.8, .45, {'most_probable': 'ranking_finale'},
                        margin_pct=9.2, delta_pct=5.0),
    }
    triad = {
        'most_probable': {
            'market_id': 'over25', 'label': 'Over 2,5 FT', 'odd': 2.0,
            'tier': 'GOLD', 'probability': .55, 'ev': .10,
            'alternatives': [{'market_id': 'gg', 'label': 'GG FT', 'odd': 1.9,
                              'tier': 'BLU', 'probability': .52, 'ev': -.012}],
        },
        'recommended_alternative': None,
        'high_odds_shot': {'market_id': None, 'tier': 'NO_BET',
                           'no_bet_reason': 'Nessuna quota verificabile in fascia'},
    }
    return {'date': '2026-12-15', 'matches': [{
        'fixture': {'fixture_id': 991, 'home': 'Casa QA', 'away': 'Ospite QA',
                    'league': 'Campionato QA', 'kickoff': '2026-12-15T20:45:00+01:00'},
        'multimarket': {'matrix': {'v7': {
            'fixture_id': '991', 'kickoff': '2026-12-15T20:45:00+01:00',
            'sha256': 'forecast-sha', 'triad': triad, 'markets': markets}}},
    }]}


class NoonGate(unittest.TestCase):
    def env(self, **extra):
        return {'FAST_SCOPE': 'ordinary', 'EVENT_NAME': 'schedule',
                'FAST_SLOT': SLOT, **extra}

    def test_noon_ordinary_schedule_and_dispatch_write(self):
        self.assertTrue(should_write(self.env()))
        self.assertTrue(should_write(self.env(EVENT_NAME='workflow_dispatch')))
        # Same instant expressed in UTC is still noon in Rome.
        self.assertTrue(should_write(self.env(FAST_SLOT='2026-12-15T11:00:00Z')))

    def test_gate_blocks_push_scope_slot_and_event(self):
        self.assertFalse(should_write(self.env(EVENT_NAME='push')))
        self.assertEqual(gate_reason(self.env(EVENT_NAME='push')), 'push_event')
        self.assertFalse(should_write(self.env(FAST_SCOPE='extended')))
        self.assertFalse(should_write(self.env(FAST_SCOPE='forced')))
        self.assertFalse(should_write(self.env(FAST_SLOT='2026-12-15T10:30:00+01:00')))
        self.assertFalse(should_write(self.env(FAST_SLOT='2026-12-15T12:30:00+01:00')))
        self.assertFalse(should_write(self.env(FAST_SLOT='')))
        self.assertFalse(should_write(self.env(EVENT_NAME='workflow_dispatch',
                                               FAST_SLOT=None)))
        self.assertFalse(should_write({}))
        self.assertFalse(should_write(None))


class NoonBuilder(unittest.TestCase):
    def test_official_no_bet_alternatives_and_candidates(self):
        board = build_board([day()], SLOT, '2026-12-15T12:04:00+01:00', 'commit-1',
                            shortlists={'2026-12-15': {'proposals': []}})
        self.assertEqual(board['date'], '2026-12-15')
        self.assertEqual(board['commit_sha'], 'commit-1')
        self.assertEqual(board['fingerprint'], fingerprint(board))
        self.assertIn('shortlists', board['studio'])
        self.assertNotIn('reserves', board['studio'])
        fixture = board['days'][0]['fixtures'][0]
        self.assertEqual(fixture['fixture_id'], '991')
        main = fixture['roles']['most_probable']
        self.assertEqual(main['status'], 'OFFICIAL')
        self.assertEqual(main['official']['market_id'], 'over25')
        self.assertEqual(main['official']['tier'], 'GOLD')
        self.assertEqual(main['official']['P_campo'], .48)
        self.assertEqual(main['official']['P_fair'], .50)
        self.assertEqual(main['official']['P_v7'], .55)
        self.assertEqual(main['official']['bookmaker'], 'Book QA')
        self.assertEqual([a['market_id'] for a in main['alternatives']], ['gg'])
        candidates = {c['market_id']: c for c in main['candidates']}
        self.assertEqual(set(candidates), {'over25', 'gg', 'under'})
        self.assertTrue(candidates['over25']['selected'])
        self.assertIsNone(candidates['over25']['exclusion_reason'])
        self.assertEqual(candidates['under']['exclusion_reason'], 'ranking_finale')
        self.assertTrue(candidates['under']['observation_flags']['aggio_over_8'])
        self.assertTrue(candidates['under']['observation_flags']['quota_salita_forte'])
        self.assertEqual(candidates['over25']['movement']['paired_books'], 3)
        self.assertEqual(candidates['over25']['delta_pct'], -1.0)
        shot = fixture['roles']['high_odds_shot']
        self.assertEqual(shot['status'], 'NO_BET')
        self.assertIsNone(shot['official'])
        self.assertEqual(shot['no_bet_reason'], 'Nessuna quota verificabile in fascia')
        self.assertEqual(fixture['roles']['recommended_alternative']['status'], 'NO_BET')
        self.assertEqual(board['counts'], {'days': 1, 'fixtures': 1, 'official': 1,
                                           'no_bet': 2, 'candidates': 4,
                                           'interceptor': {'forte': 0, 'intercettata': 0,
                                                           'osservata': 0, 'no_bet': 0,
                                                           'alternatives': 0, 'missing': 1, 'policies': {}},
                                           'session': {'PLATINUM': 0, 'GOLD': 0, 'BLU': 0,
                                                       'NO_BET': 0, 'selections': 0,
                                                       'gold_selections': 0,
                                                       'platinum_selections': 0,
                                                       'blu_selections': 0, 'alternatives': 0,
                                                       'studio_alternatives': 0,
                                                       'osservazione_alternatives': 0,
                                                       'shadow_a_selections': 0,
                                                       'shadow_a_differs': 0,
                                                       'shadow_b_fixtures': 0,
                                                       'shadow_b_visible_alternative': 0,
                                                       'shadow_old_gold_selections': 0,
                                                       'shadow_old_platinum_selections': 0,
                                                       'shadow_old_blu_selections': 0,
                                                       'shadow_old_gold_alternatives': 0,
                                                       'shadow_old_platinum_alternatives': 0,
                                                       'shadow_old_differs': 0,
                                                       'shadow_arms': {},
                                                       'combo_05_main_selections': 0,
                                                       'gold_without_true_relation': 0,
                                                       'shadow_versions': {},
                                                       'tags': {'prezzo_movimento': 0,
                                                                'pt_volatilita': 0},
                                                       'favorita_vulnerabile_fixtures': 0,
                                                       'missing': 1, 'policies': {}, 'markets': {}}})
        json.dumps(board, allow_nan=False)  # board must stay serialisable

    def test_no_studio_section_when_not_supplied_and_input_not_mutated(self):
        source = day()
        board = build_board([source], SLOT, SLOT, None)
        self.assertNotIn('studio', board)
        self.assertEqual(source, day())


class Conflict(Exception):
    response = {'Error': {'Code': 'PreconditionFailed'},
                'ResponseMetadata': {'HTTPStatusCode': 412}}


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.puts = []

    def put_object(self, **kwargs):
        self.puts.append(kwargs)
        if kwargs.get('IfNoneMatch') == '*' and kwargs['Key'] in self.objects:
            raise Conflict()
        self.objects[kwargs['Key']] = kwargs['Body']

    def get_object(self, **kwargs):
        return {'Body': io.BytesIO(self.objects[kwargs['Key']])}


class NoonWriter(unittest.TestCase):
    def test_immutable_write_then_conflict_keeps_original(self):
        s3 = FakeS3()
        board = build_board([day()], SLOT, SLOT, 'commit-1')
        result = write_board(s3, 'bucket', board)
        self.assertEqual(result['status'], 'written')
        self.assertEqual(result['key'], 'state/boards/noon-v1/2026-12-15.json')
        self.assertEqual(s3.puts[0]['IfNoneMatch'], '*')
        original = s3.objects[result['key']]
        later = build_board([day()], SLOT, '2026-12-15T12:40:00+01:00', 'commit-2')
        self.assertNotEqual(later['fingerprint'], board['fingerprint'])
        conflict = write_board(s3, 'bucket', later)
        self.assertEqual(conflict['status'], 'exists')
        self.assertEqual(conflict['sha256'], board['fingerprint'])
        self.assertEqual(conflict['attempted_fingerprint'], later['fingerprint'])
        self.assertEqual(s3.objects[result['key']], original, 'never overwritten')


class NoonEnvReceipt(unittest.TestCase):
    def _root(self, slot, completed):
        import tempfile
        root = Path(tempfile.mkdtemp())
        (root / 'data').mkdir()
        (root / 'data/arab_quote_fast_status.json').write_text(json.dumps(
            {'schema_version': 2, 'receipts': {'ordinary': {
                'scope': 'ordinary', 'slot': slot, 'completed_at': completed}}}))
        return root

    def test_today_receipt_opens_gate_without_workflow_env(self):
        root = self._root(SLOT, '2026-12-15T12:20:00+01:00')
        env = noon_env(root, {'GITHUB_EVENT_NAME': 'schedule'},
                       now='2026-12-15T12:25:00+01:00')
        self.assertTrue(should_write(env))

    def test_stale_receipt_and_push_stay_blocked(self):
        root = self._root('2026-12-14T12:00:00+01:00', '2026-12-14T12:20:00+01:00')
        env = noon_env(root, {'GITHUB_EVENT_NAME': 'schedule'},
                       now='2026-12-15T12:25:00+01:00')
        self.assertFalse(should_write(env))
        root = self._root(SLOT, '2026-12-15T12:20:00+01:00')
        env = noon_env(root, {'GITHUB_EVENT_NAME': 'push'},
                       now='2026-12-15T12:25:00+01:00')
        self.assertFalse(should_write(env))


if __name__ == '__main__':
    unittest.main()
