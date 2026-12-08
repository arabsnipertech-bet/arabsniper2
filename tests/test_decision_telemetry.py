import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from audit_storage import write_store
from decision_telemetry import collect_daily_counts, format_daily_count, print_fast_selection_counts
from v7_decision import GG, GOAL, UNDER25_FT


def fixture(identifier, kickoff, captured, picks):
    return {
        'fixture': {'fixture_id': identifier, 'kickoff': kickoff},
        'prematch_captured_at': captured,
        'multimarket': {'matrix': {'v7': {'triad': picks}}},
    }


class DecisionTelemetryTests(unittest.TestCase):

    def test_fast_counts_are_emitted_only_after_refresh_is_enabled(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            match = fixture('303', '2026-12-07T17:00:00Z', '2026-12-07T12:00:00Z', {
                'primary': {'tier': 'GOLD'},
                'recommended': {'tier': 'BLU', 'decision_basis': 'PREVALENZA_CAMPO'},
                'shot': {'tier': 'NO_BET'},
            })
            (root / 'arab_quote_day1.json').write_text(json.dumps({
                'date': '2026-12-07', 'matches': [match]
            }), encoding='utf-8')
            lines = []
            print_fast_selection_counts(root, enabled=False, logger=lines.append)
            self.assertEqual(lines, [])
            print_fast_selection_counts(root, enabled=True, logger=lines.append)
            self.assertEqual(len(lines), 1)
            self.assertIn('FAST_SELECTIONS date=2026-12-07 fixtures=1', lines[0])
            self.assertIn('GOLD=1 BLU=1', lines[0])
            self.assertIn('BLU_PREVALENZA_CAMPO=1', lines[0])
            self.assertIn('NO_BET=1', lines[0])

    def test_reads_chunked_day_feeds_from_private_storage(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            match = fixture('303', '2026-12-07T17:00:00Z', '2026-12-07T12:00:00Z', {
                'primary': {'tier': 'GOLD'},
                'recommended': {'tier': 'BLU', 'decision_basis': 'PREVALENZA_CAMPO'},
                'shot': {'tier': 'NO_BET'},
            })
            path = root / 'arab_quote_day1.json'
            write_store(path, {'date': '2026-12-07', 'matches': [match]}, chunk_bytes=64)
            self.assertEqual(json.loads(path.read_text(encoding='utf-8'))['_storage'],
                             'arabsniper-audit-parts-v1')

            lines = []
            daily = print_fast_selection_counts(root, enabled=True, logger=lines.append)
            self.assertEqual(daily['2026-12-07']['fixtures'], 1)
            self.assertEqual(daily['2026-12-07']['GOLD'], 1)
            self.assertEqual(daily['2026-12-07']['BLU_PREVALENZA_CAMPO'], 1)
            self.assertEqual(daily['2026-12-07']['NO_BET'], 1)
            self.assertIn('FAST_SELECTIONS date=2026-12-07 fixtures=1', lines[0])

    def test_counts_are_deduplicated_and_grouped_by_rome_kickoff(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            old = fixture('101', '2026-12-07T21:30:00Z', '2026-12-07T10:00:00Z', {
                'primary': {'tier': 'BLU', 'decision_basis': 'PREVALENZA_CAMPO'},
                'recommended': {'tier': 'GOLD'},
                'shot': {'tier': 'NO_BET'},
            })
            latest = fixture('101', '2026-12-07T21:30:00Z', '2026-12-07T11:00:00Z', {
                'primary': {'tier': 'BLU', 'decision_origin': 'CONVERGENZA_AB',
                            'decision_basis': 'CONVERGENZA', 'market_id': UNDER25_FT},
                'recommended': {'tier': 'BLU', 'decision_basis': 'PREVALENZA_MERCATO',
                                'market_id': GOAL['over15_ht']},
                'shot': {'tier': 'BLU', 'decision_origin': 'STUDIO', 'decision_basis': 'STUDIO',
                         'market_id': GG},
            })
            latest['fixture']['status_short'] = 'NS'
            next_rome_day = fixture('202', '2026-12-07T23:30:00Z', '2026-12-07T12:00:00Z', {
                'primary': {'tier': 'PLATINUM'},
            })
            (root / 'arab_quote_day1.json').write_text(json.dumps({
                'date': '2026-12-07', 'matches': [old, next_rome_day]
            }), encoding='utf-8')
            (root / 'arab_quote_day2.json').write_text(json.dumps({
                'date': '2026-12-07', 'matches': [latest]
            }), encoding='utf-8')

            result = collect_daily_counts(root, as_of='2026-12-07T12:30:00Z')
            day7, day8 = result['2026-12-07'], result['2026-12-08']
            self.assertEqual(day7['fixtures'], 1)
            self.assertEqual(day7['BLU'], 3)
            self.assertEqual(day7['BLU_CONVERGENZA'], 1)
            self.assertEqual(day7['BLU_PREVALENZA_MERCATO'], 1)
            self.assertEqual(day7['BLU_STUDIO'], 1)
            self.assertEqual(day7.get('NO_BET', 0), 0)
            self.assertEqual(day7.get('GOLD', 0), 0)
            self.assertEqual(day8['fixtures'], 1)
            self.assertEqual(day8['PLATINUM'], 1)
            self.assertIn('BLU_PREVALENZA_CAMPO=0', format_daily_count('2026-12-07', day7))
            self.assertIn('BLU_STUDIO=1', format_daily_count('2026-12-07', day7))
            for market in ('UNDER25_FT', 'OVER15_PT', 'GG_PT'):
                self.assertIn(f'PREMATCH_{market}=1', format_daily_count('2026-12-07', day7))
            started = collect_daily_counts(root, as_of='2026-12-07T22:00:00Z')['2026-12-07']
            self.assertIn('PREMATCH_UNDER25_FT=0', format_daily_count('2026-12-07', started))


if __name__ == '__main__':
    unittest.main()
