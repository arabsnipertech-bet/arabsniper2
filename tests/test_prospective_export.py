import json
import sys
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'src'), str(ROOT/'auditor')]

from candidate_evidence import observation_flags
from prospective_export import _quote, _quote_windows, build_records, write_prospective_export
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


class ProspectiveExportRecordingOnly(unittest.TestCase):
    def test_observation_flag_boundaries_and_nulls(self):
        self.assertFalse(observation_flags({'margin_pct': 8.0})['aggio_over_8'])
        self.assertTrue(observation_flags({'margin_pct': 8.01})['aggio_over_8'])
        self.assertFalse(observation_flags({'opening_delta_pct': 3.99})['quota_salita_forte'])
        strong = observation_flags({'delta_pct': 1.0, 'net_delta_pct': 4.0,
                                    'opening_delta_pct': 2.0})
        self.assertTrue(strong['quota_salita_forte'])
        self.assertEqual((strong['rise_pct'], strong['rise_basis']), (4.0, 'net_delta_pct'))
        empty = observation_flags({})
        self.assertEqual(empty, {'aggio_over_8': None, 'quota_salita_forte': None,
                                 'rise_pct': None, 'rise_basis': None, 'margin_pct': None})
        self.assertEqual(observation_flags(None), empty)
        self.assertIsNone(observation_flags({'margin_pct': 'alto'})['aggio_over_8'])

    def _exported_candidate(self, features, quote=None):
        selected = GOAL['over25_ft']
        row = market_row(selected, 'Over 2,5 FT', 2.0, .55, features=features)
        if quote:
            row['quote'].update(quote)
        triad = {'most_probable': {'market_id': selected, 'odd': 2.0, 'tier': 'BLU'},
                 'recommended_alternative': None, 'high_odds_shot': None}
        record = publication('993', '2026-12-12T11:00:00+01:00',
                             '2026-12-12T11:01:00+01:00', {selected: row}, triad)
        exported = build_records(Ledger([record]), {'fixtures': {}}, '2026-12-12')
        main = next(r for r in exported if r['role'] == 'most_probable')
        return main, next(c for c in main['candidates'] if c['market_id'] == selected)

    def test_flagged_candidate_stays_selected_and_movement_is_recorded(self):
        features = {'margin_pct': 9.5, 'oci': 45.0, 'oci_state': 'confirmed',
                    'delta_pct': 6.0, 'net_delta_pct': 5.0, 'opening_delta_pct': 4.5,
                    'paired_books': 4, 'agreeing_books': 3, 'persistence': .75,
                    'reversal': False}
        main, candidate = self._exported_candidate(features)
        self.assertTrue(candidate['selected'], 'Recording flags must not deselect')
        self.assertIsNone(candidate['exclusion_reason'])
        self.assertTrue(candidate['observation_flags']['aggio_over_8'])
        self.assertTrue(candidate['observation_flags']['quota_salita_forte'])
        self.assertEqual(candidate['movement'], {
            'delta_pct': 6.0, 'net_delta_pct': 5.0, 'opening_delta_pct': 4.5,
            'paired_books': 4, 'agreeing_books': 3, 'persistence': .75,
            'oci_band': 'positive_40_plus', 'reversal': False})
        # No H2H assessment in the source record: declared, not guessed.
        self.assertEqual(main['h2h_isolated']['available'], False)
        self.assertEqual(main['h2h_isolated']['reason'], 'h2h_assessment_unavailable')
        self.assertIsNone(main['h2h_isolated']['h2h'])

    def test_h2h_isolated_is_copied_without_recomputation(self):
        selected = GOAL['over25_ft']
        rows = {selected: market_row(selected, 'Over 2,5 FT', 2.0, .55)}
        triad = {'most_probable': {'market_id': selected, 'odd': 2.0, 'tier': 'BLU'},
                 'recommended_alternative': None, 'high_odds_shot': None}
        record = publication('994', '2026-12-12T11:00:00+01:00',
                             '2026-12-12T11:01:00+01:00', rows, triad)
        assessment = record[2]['multimarket']
        assessment['h2h'] = {'used': 2, 'overlapping_excluded': 1,
                             'effects': {'ft': {'sample': 2, 'relative_change': .01},
                                         'ht': {'sample': 2, 'relative_change': 0.0}}}
        assessment['inputs'] = {'h2h': [
            {'fixture_id': 11, 'kickoff': '2025-05-01T20:45:00+02:00', 'home_id': 1,
             'away_id': 2, 'total_ft': 3, 'total_ht': 1, 'halftime_available': True,
             'unrelated': 'dropped'}]}
        assessment['markets'] = [
            {'market': 'over25_ft', 'selection': 'over',
             'probabilities': {'statistics': .5, 'without_h2h': .49}},
            {'market': 'gg_ht', 'selection': 'yes', 'probabilities': {'statistics': .2}}]
        exported = build_records(Ledger([record]), {'fixtures': {}}, '2026-12-12')
        block = exported[0]['h2h_isolated']
        self.assertTrue(block['available'])
        self.assertEqual(block['h2h']['used'], 2)
        self.assertEqual(block['h2h']['overlapping_excluded'], 1)
        self.assertEqual(block['inputs_h2h'][0]['total_ft'], 3)
        self.assertNotIn('unrelated', block['inputs_h2h'][0])
        self.assertEqual(block['probabilities_without_h2h'],
                         [{'market': 'over25_ft', 'selection': 'over', 'without_h2h': .49}])

    def test_quote_windows_inside_and_outside_tolerance(self):
        # Kickoff 14:00; first observed 12:05 (115'), last 13:50 (10').
        _, candidate = self._exported_candidate(
            {'margin_pct': 4.5},
            quote={'first_observed_at': '2026-12-12T12:05:00+01:00',
                   'quote_observed_at': '2026-12-12T13:50:00+01:00'})
        windows = {w['window']: w for w in candidate['quote_windows']}
        self.assertEqual((windows[-120]['source'], windows[-120]['minutes_to_kickoff']),
                         ('first', 115.0))
        self.assertEqual((windows[-15]['source'], windows[-15]['odd']), ('last', 2.0))
        self.assertIsNone(windows[-60]['odd'])
        self.assertEqual(windows[-60]['reason'], 'no_observation_in_window')
        # Tolerance edge: 95' to kickoff is exactly 25 from the -120 window.
        edge = _quote_windows({'opening_odd': 1.9, 'opening_at': '2026-12-12T12:25:00+01:00',
                               'last_odd': None, 'last_at': None},
                              '2026-12-12T14:00:00+01:00')
        self.assertEqual(edge[0]['source'], 'first')
        outside = _quote_windows({'opening_odd': 1.9, 'opening_at': '2026-12-12T12:26:00+01:00',
                                  'last_odd': None, 'last_at': None},
                                 '2026-12-12T14:00:00+01:00')
        self.assertIsNone(outside[0]['odd'])
        self.assertEqual(outside[0]['reason'], 'no_observation_in_window')


class ProspectiveExportSessionEvidence(unittest.TestCase):
    def test_session_levels_relations_combo_settled_once_per_fixture(self):
        over15 = json.dumps({'kind': 'total', 'period': 'ht', 'side': 'over', 'line': 1.5})
        gg_ft = json.dumps({'kind': 'btts', 'period': 'ft', 'side': 'yes'})
        combo = json.dumps({'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                            'line': .5, 'extra': .5})
        record = publication('993', '2026-12-12T11:00:00+01:00',
                             '2026-12-12T11:01:00+01:00', {}, {})
        snapshot = record[2]['multimarket']['matrix']['v7']
        snapshot['decision_paths'] = {'session': {
            'policy': 'SESSIONE_GIORNALIERA_20261220_V2', 'level': 'GOLD',
            'selections': [
                {'market_id': over15, 'label': 'Over 1,5 PT', 'odd': 2.4, 'fair': .4,
                 'level': 'GOLD', 'relations': ['prezzo_movimento'], 'group': 1},
                {'market_id': gg_ft, 'label': 'GG FT', 'odd': 2.0, 'fair': .5,
                 'level': 'BLU', 'relations': [], 'group': 5}],
            'alternatives': [
                {'market_id': combo, 'label': 'Over 0,5 PT + Over 0,5 ST', 'odd': 2.2,
                 'fair': .45, 'level': 'STUDIO', 'relations': [], 'group': 4}],
            'discarded_counts': {'quota fuori fascia': 3}}}
        snapshot['sha256'] = fingerprint({k: v for k, v in snapshot.items() if k != 'sha256'})
        archive = {'fixtures': {'993': {'result': {'status': 'FT', 'home_ht': 1,
                   'away_ht': 1, 'home_ft': 2, 'away_ft': 1}}}}
        with TemporaryDirectory() as folder:
            manifest = write_prospective_export(Path(folder), date(2026, 12, 12),
                                                Ledger([record]), archive, 'commit')
        summary = manifest['session_studies']
        # 3 role rows, one fixture: counted once.
        self.assertEqual(summary['session/selection']['slots'], 2)
        self.assertEqual(summary['session/selection']['fixtures'], 1)
        self.assertEqual(summary['session/selection/level/GOLD']['won'], 1)   # Over 1,5 PT, PT 1-1
        self.assertEqual(summary['session/selection/level/BLU']['won'], 1)    # GG FT 2-1
        self.assertEqual(summary['session/selection/relation/prezzo_movimento']['settled'], 1)
        self.assertEqual(summary['session/selection/relations/0']['slots'], 1)
        self.assertEqual(summary['session/alternative/combo_05']['won'], 1)
        self.assertEqual(summary['session/alternative/level/STUDIO']['slots'], 1)


    def test_shadow_arms_tags_and_favorita_unique_fixtures(self):
        over15 = json.dumps({'kind': 'total', 'period': 'ht', 'side': 'over', 'line': 1.5})
        gg_pt = json.dumps({'kind': 'btts', 'period': 'ht', 'side': 'yes'})
        over15_st = json.dumps({'kind': 'total', 'period': 'sh', 'side': 'over', 'line': .5})
        combo = json.dumps({'kind': 'halves_total', 'period': 'ft', 'side': 'over',
                            'line': .5, 'extra': .5})
        fav = {'level': 'GOLD', 'relations': ['favorita_vulnerabile'], 'tags': []}
        record = publication('994', '2026-12-12T11:00:00+01:00',
                             '2026-12-12T11:01:00+01:00', {}, {})
        snapshot = record[2]['multimarket']['matrix']['v7']
        snapshot['decision_paths'] = {'session': {
            'policy': 'SESSIONE_GIORNALIERA_20261220_V2', 'level': 'GOLD',
            'selections': [
                {'market_id': over15, 'label': 'Over 1,5 PT', 'odd': 2.4,
                 'fair': .4, 'group': 1, **fav},
                {'market_id': gg_pt, 'label': 'GG PT', 'odd': 4.0,
                 'fair': .24, 'group': 2, **fav}],
            'alternatives': [
                {'market_id': gg_pt, 'label': 'GG PT', 'odd': 4.0, 'fair': .24,
                 'group': 2, **fav, 'level': 'GOLD'}],
            'shadow': {
                'version': 'SHADOW_EVIDENZA_20261221_V1', 'recording_only': True,
                'shadow_a': {'differs_from_visible': True, 'selections': [
                    {'market_id': over15_st, 'label': 'Over 0,5 ST', 'odd': 2.0,
                     'fair': .47, 'group': 1, 'level': 'BLU', 'relations': [],
                     'tags': ['pt_volatilita']}]},
                'shadow_b': {'visible_slot': 'alternative', 'selection': {
                    'market_id': combo, 'label': 'Over 0,5 PT + Over 0,5 ST',
                    'odd': 1.95, 'fair': .48, 'group': 4, 'level': 'BLU',
                    'relations': [], 'tags': []}},
                'shadow_old': {'level': 'GOLD', 'selections': [
                    {'market_id': over15, 'label': 'Over 1,5 PT', 'odd': 2.4,
                     'fair': .4, 'group': 1, 'level': 'GOLD',
                     'relations': ['prezzo_movimento'],
                     'tags': ['prezzo_movimento']}],
                    'alternatives': []},
                'arms': [
                    {'arm': 'over15_pt_campo_10plus',
                     'version': 'SHADOW_EVIDENZA_20261227_V3',
                     'recording_only': True, 'campo_minus_fair_pp': 12.0,
                     'selection': {'market_id': over15, 'label': 'Over 1,5 PT',
                                   'odd': 2.4, 'fair': .4, 'group': 1,
                                   'level': 'BLU', 'relations': [], 'tags': []}},
                    {'arm': 'segno1_campo',
                     'version': 'SHADOW_EVIDENZA_20261227_V3',
                     'recording_only': True, 'selection': None}],
                'tags': ['pt_volatilita']},
            'discarded_counts': {}}}
        snapshot['sha256'] = fingerprint({k: v for k, v in snapshot.items() if k != 'sha256'})
        archive = {'fixtures': {'994': {'result': {'status': 'FT', 'home_ht': 1,
                   'away_ht': 1, 'home_ft': 2, 'away_ft': 1}}}}
        with TemporaryDirectory() as folder:
            manifest = write_prospective_export(Path(folder), date(2026, 12, 12),
                                                Ledger([record]), archive, 'commit')
        summary = manifest['session_studies']
        # Favorita on 3 correlated slots of one match: unique count is 1.
        unique = summary['session/relation/favorita_vulnerabile/partite_uniche']
        self.assertEqual((unique['slots'], unique['fixtures'], unique['won']), (1, 1, 1))
        self.assertEqual(
            summary['session/selection/relation/favorita_vulnerabile']['slots'], 2)
        # Shadow arms settle separately; visible selection slots unchanged.
        self.assertEqual(summary['session/selection']['slots'], 2)
        self.assertEqual(summary['session/shadow_a']['won'], 1)   # Over 0,5 ST, ST 1-0
        self.assertEqual(summary['session/shadow_a/tag/pt_volatilita']['settled'], 1)
        self.assertEqual(summary['session/shadow_b/combo_05']['won'], 1)
        self.assertEqual(summary['session/shadow_b/level/BLU']['slots'], 1)
        # Old rule settled in shadow only (22/12 B), visible unchanged.
        self.assertEqual(
            summary['session/shadow_old_selection/level/GOLD']['won'], 1)
        self.assertEqual(
            summary['session/shadow_old_selection/relation/prezzo_movimento']['settled'], 1)
        # Versioned shadow arms (27/12) settle by arm name; a non-fired
        # arm settles nothing and visible slots stay unchanged.
        self.assertEqual(
            summary['session/shadow_arm/over15_pt_campo_10plus']['won'], 1)
        self.assertNotIn('session/shadow_arm/segno1_campo', summary)
