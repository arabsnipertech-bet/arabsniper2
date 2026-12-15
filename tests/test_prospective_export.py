import json
import sys
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'src'), str(ROOT/'auditor')]

from prospective_export import _quote, build_records, write_prospective_export
from v7_decision import BOTH_GOALS, GOAL, RESULTS, TRIAD_MARKETS, fingerprint
from v7_probability import VERSION


class Ledger:
    def __init__(self, records):
        self._records = records

    def records(self):
        return iter(self._records)


def market_row(market_id, label, odd=2.0, probability=.55, **extra):
    return {
        'label': label, 'odd': odd, 'calibrated': probability, 'fair': .50,
        'ev': probability * odd - 1 if odd is not None else None,
        'source_market_id': market_id, 'quote_executable': odd is not None,
        'quote': {
            'bookmaker': 'Book QA', 'bookmaker_id': 'book-a',
            'first_odd': 1.9, 'first_observed_at': '2026-12-12T10:30:00+01:00',
            'odd': odd, 'quote_observed_at': '2026-12-12T10:50:00+01:00',
        },
        'features': {'margin_pct': 4.5, 'oci': 23.1, 'oci_state': 'confirmed'},
        **extra,
    }


def publication(fid, captured, published, market_values, triad):
    kickoff = '2026-12-12T14:00:00+01:00'
    snapshot = {
        'version': VERSION, 'fixture_id': str(fid), 'kickoff': kickoff,
        'captured_at': captured, 'markets': market_values, 'triad': triad,
        'decision_quality_policy': 'V7_SELECTION_RELIABILITY_TEST',
        'selected_badge_policy': 'BADGE_POLICY_TEST',
    }
    snapshot['sha256'] = fingerprint(snapshot)
    return ('analysis_updates', f'publication-{fid}-{published}', {
        'fixture': {'fixture_id': str(fid), 'kickoff': kickoff, 'home': 'Casa QA',
                    'away': 'Ospite QA', 'league': 'Campionato QA'},
        'captured_at': published, 'publication_snapshot': True,
        'multimarket': {'matrix': {'v7': snapshot}},
    })


class ProspectiveExport(unittest.TestCase):
    def test_deduplicates_publications_and_preserves_audit_evidence(self):
        fid = '991'
        selected = GOAL['over25_ft']
        rows = {
            selected: market_row(selected, 'Over 2,5 FT', 2.0, .55),
            GOAL['over15_sh']: market_row(GOAL['over15_sh'], 'Over 1,5 ST', 2.1, .48,
                                           policy_exclusions=['margin_limit']),
            BOTH_GOALS: market_row(BOTH_GOALS, 'Over in entrambi i tempi', None, .35),
            RESULTS['1']: market_row(RESULTS['1'], 'Vittoria casa', 2.5, .42),
            RESULTS['2']: market_row(RESULTS['2'], 'Vittoria ospite', 5.0, .20),
            RESULTS['x']: market_row(RESULTS['x'], 'Pareggio', 3.2, .30,
                                     opposite_conflict_flag=True),
        }
        triad = {
            'most_probable': {'market_id': selected, 'odd': 2.0, 'tier': 'GOLD',
                              'choice_explanation': {'policy_id': 'TRIAD_ROLE_TEST'}},
            'recommended_alternative': None,
            'high_odds_shot': {'market_id': RESULTS['2'], 'odd': 5.0, 'tier': 'GOLD',
                               'choice_explanation': {'policy_id': 'TRIAD_ROLE_TEST'}},
        }
        old = publication(fid, '2026-12-12T10:00:00+01:00',
                          '2026-12-12T10:01:00+01:00', rows, triad)
        newest_rows = {**rows, selected: market_row(selected, 'Over 2,5 FT · ultima fotografia', 2.0, .55)}
        newest = publication(fid, '2026-12-12T11:00:00+01:00',
                             '2026-12-12T11:01:00+01:00', newest_rows, triad)
        newest_snapshot = newest[2]['multimarket']['matrix']['v7']
        frozen_hash = newest_snapshot['sha256']
        shadow = ('multimarket_evaluations', 'watch-fast-991', old[2])
        archive = {'fixtures': {fid: {'result': {'status': 'FT', 'home_ht': 1,
                   'away_ht': 0, 'home_ft': 2, 'away_ft': 1}}}}
        records = build_records(Ledger([old, newest, shadow]), archive, date(2026, 12, 12),
                                'audit-commit-123')
        self.assertEqual(len(records), 3)
        self.assertEqual({(item['fixture_id'], item['role']) for item in records},
                         {(fid, role) for role in TRIAD_MARKETS})
        main = next(item for item in records if item['role'] == 'most_probable')
        self.assertEqual(main['fixture']['captured_at'], '2026-12-12T11:00:00+01:00')
        self.assertEqual(main['selection']['policy_id'], 'TRIAD_ROLE_TEST')
        self.assertEqual(main['commit_sha'], 'audit-commit-123')
        self.assertEqual(main['audit_run_commit_sha'], 'audit-commit-123')
        self.assertEqual(main['candidate_count'], len(TRIAD_MARKETS['most_probable'] & rows.keys()))
        self.assertNotIn(GOAL['over15_ht'], {c['market_id'] for c in main['candidates']})
        reasons = {c['exclusion_reason'] for c in main['candidates']}
        self.assertTrue({'prezzo_assente', 'paletto', 'veto_scenario', 'incompatibilita_slot', 'ranking_finale'} <= reasons)
        price = next(c for c in main['candidates'] if c['market_id'] == selected)
        self.assertTrue(price['selected'])
        self.assertEqual(price['quote']['confirmation_status'], 'verified_homologous')
        self.assertEqual(price['quote']['opening_odd'], 1.9)
        self.assertEqual(price['quote']['opening_observation_type'], 'first_observed_not_bookmaker_opening')
        self.assertEqual(price['quote']['quote_age_minutes'], 10)
        self.assertEqual(price['break_even_pct'], 50)
        self.assertEqual(price['margin_pct'], 4.5)
        self.assertEqual(price['oci_state'], 'confirmed')
        self.assertEqual(main['outcome']['pt'], {'home': 1, 'away': 0, 'available': True})
        self.assertEqual(main['outcome']['ft'], {'home': 2, 'away': 1, 'available': True})
        self.assertEqual(newest_snapshot['sha256'], frozen_hash, 'Export must not mutate frozen V7 input')

    def test_authoritative_kickoff_prevents_double_count_across_dates(self):
        from copy import deepcopy
        fid = '1551164'
        original = publication(fid, '2026-12-12T10:00:00+01:00','2026-12-12T10:05:00+01:00', {}, {})
        moved = deepcopy(original)
        revised = '2026-12-13T14:00:00+01:00'
        article = moved[2]
        article['captured_at'] = '2026-12-13T11:05:00+01:00'
        article['fixture']['kickoff'] = revised
        snapshot = article['multimarket']['matrix']['v7']
        snapshot.update(kickoff=revised,captured_at='2026-12-13T11:00:00+01:00')
        snapshot['sha256'] = fingerprint({k:v for k,v in snapshot.items() if k!='sha256'})
        source = Ledger([original,moved,moved])
        event = {'result':{'status':'FT','provider_kickoff':'2026-12-13T13:00:00Z'}}
        archive = {'fixtures':{fid:event}}
        exclusions=set()
        self.assertEqual(build_records(source,archive,date(2026,12,12),kickoff_exclusions=exclusions),[])
        self.assertEqual({r[2] for r in exclusions},{'different_official_kickoff'})
        records=build_records(source,archive,date(2026,12,13))
        self.assertEqual(len({(r['fixture_id'],r['role']) for r in records}),3)
        event.update(result={'status':'FT'},kickoff_conflict=True)
        self.assertEqual(build_records(source,archive,date(2026,12,13)),[])

    def test_missing_second_homologous_quote_is_explicit(self):
        row = market_row(GOAL['over25_ft'], 'Over 2,5 FT')
        row['odd'] = None
        row['quote']['odd'] = None
        quote = _quote(row, '2026-12-12T11:00:00+01:00')
        self.assertEqual(quote['confirmation_status'], 'missing_second_homologous_quote')
        self.assertTrue(quote['second_homologous_quote_missing'])

    def test_export_manifest_hash_and_jsonl_row_count(self):
        record = publication('992', '2026-12-12T10:00:00+01:00',
                             '2026-12-12T10:01:00+01:00', {}, {})
        archive = {'fixtures': {'992': {'result': {'status': 'FT'}}}}
        with TemporaryDirectory() as folder:
            manifest = write_prospective_export(Path(folder), date(2026, 12, 12),
                                                Ledger([record]), archive, 'commit')
            path = Path(folder) / manifest['path']
            lines = path.read_text(encoding='utf-8').splitlines()
            self.assertEqual(len(lines), 3)
            self.assertEqual(manifest['row_count'], 3)
            self.assertEqual(manifest['dedupe_key'], ['fixture_id', 'role'])
            self.assertEqual(json.loads(lines[0])['commit_sha'], 'commit')


if __name__ == '__main__':
    unittest.main()


class ProspectiveExportCampo(unittest.TestCase):
    def test_campo_probability_and_rates_are_exported(self):
        selected = GOAL['over25_ft']
        rows = {selected: market_row(selected, 'Over 2,5 FT', 2.0, .55,
                                     statistics=.48, raw=.44, corrected=.53,
                                     lambda_profile={'period': 'ft', 'basis': 'period_total', 'value': 2.7})}
        triad = {'most_probable': {'market_id': selected, 'odd': 2.0, 'tier': 'BLU'},
                 'recommended_alternative': None, 'high_odds_shot': None}
        record = publication('992', '2026-12-12T11:00:00+01:00',
                             '2026-12-12T11:01:00+01:00', rows, triad)
        snapshot = record[2]['multimarket']['matrix']['v7']
        snapshot.update(statistics={'home_ft': 1.6, 'away_ft': 1.1, 'home_ht': .7, 'away_ht': .5},
                        raw_rates={'home_ft': 1.5, 'away_ft': 1.0, 'home_ht': .65, 'away_ht': .45},
                        weight=.8, statistics_basis='observed_model',
                        statistics_at='2026-12-12T10:55:00+01:00')
        snapshot['sha256'] = fingerprint({k: v for k, v in snapshot.items() if k != 'sha256'})
        exported = build_records(Ledger([record]), {'fixtures': {}}, '2026-12-12')
        main = next(r for r in exported if r['role'] == 'most_probable')
        candidate = next(c for c in main['candidates'] if c['market_id'] == selected)
        self.assertEqual(candidate['P_campo'], .48)
        self.assertEqual(candidate['P_raw'], .44)
        self.assertAlmostEqual(candidate['ev_campo_pct'], -4.0)
        self.assertEqual(main['campo']['rates']['home_ft'], 1.6)
        self.assertEqual(main['campo']['weight'], .8)
