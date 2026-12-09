import json
import sys
import unittest
from copy import deepcopy
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

from multimarket_model import fair, stamp
from v7_archive import quote_evidence
from v7_decision import GG, GOAL, fingerprint
from v7_probability import VERSION
from v7_shortlist import historical_groups, historical_samples, history_for, markdown, shortlist


DAY = date(2026, 12, 11)
NOW = '2026-12-11T13:15:00+01:00'
KICKOFF = '2026-12-11T14:00:00+01:00'
CAPTURED = '2026-12-11T13:10:00+01:00'
PUBLISHED = '2026-12-11T13:12:00+01:00'
UPDATED = '2026-12-11T12:56:00+01:00'
SEEN = '2026-12-11T13:02:00+01:00'
EARLIEST = '2026-12-11T11:00:00+01:00'


def point(odds, updated, seen):
    return {'odds': odds, 'provider_updated_at': updated, 'observed_at': seen}


def seal(record):
    snapshot = record['multimarket']['matrix']['v7']
    snapshot.pop('sha256', None)
    snapshot['sha256'] = fingerprint(snapshot)
    return record


def publication(fid='game', *, kickoff=KICKOFF, markets=(GOAL['over15_ht'],), p=.73, updated=UPDATED):
    fixture = {'fixture_id': fid, 'match': f'{fid} A – {fid} B', 'league': 'Campionato', 'kickoff': kickoff}
    rows, contracts, measurements, triad = [], {}, {}, {}
    for role, event in zip(('recommended_alternative', 'high_odds_shot'), markets):
        spec = json.loads(event)
        side, reverse, bet = ('yes', 'no', 34) if event == GG else ('over', 'under', 6)
        odds = {side: 1.90, reverse: 1.90}
        fair_probs, margin = fair(odds)
        quote = {'bookmaker': 'Operatore', 'bookmaker_id': '8', 'provider_updated_at': updated, 'quote_observed_at': SEEN}
        rows.append({'id': event, 'spec': spec, 'bet_id': bet, **quote, 'odd': odds[side],
                     'quote_status': 'cached_stable', 'quote_executable': True, 'probability_model': VERSION,
                     'selected_market_fair_pct': fair_probs[side] * 100, 'selected_margin_pct': margin})
        contracts[event] = {'source_market_id': event, 'odd': odds[side], 'calibrated': p,
                            'fair': fair_probs[side], 'statistics': .75, 'supported': True, 'quote': dict(quote),
                            'pricing_evidence': {'basis': 'binary'}, 'ev_low': .18}
        measurements[event] = {'quote_usable': True, 'partitions': {'bookmaker_id': '8',
            'opening': point({side: 2., reverse: 1.78}, EARLIEST, EARLIEST),
            'current': point(odds, updated, SEEN)}}
        triad[role] = {'market_id': event, 'source_market_id': event, 'label': event, 'odd': odds[side], 'probability': p,
                       'tier': 'BLU', 'playable': True}
    v7 = {'version': VERSION, 'status': 'published', 'fixture_id': fid, 'captured_at': CAPTURED,
          'kickoff': kickoff, 'statistics_at': EARLIEST, 'triad': triad, 'markets': contracts,
          'measurement': {'markets': measurements}, 'rates': {'home_ht': .8}}
    return seal({'fixture': fixture, 'captured_at': PUBLISHED, 'publication_snapshot': True,
                 'multimarket': {'matrix': {'rows': rows, 'v7': v7}}})


def history(n=60, *, outcome=1, odd=1.90, date_key='2026-12-10', observation='2026-12-10T16:00:00+01:00'):
    data = {'fixtures': {}, 'samples': []}
    captured, kickoff = (f'{date_key}T13:30:00+01:00', f'{date_key}T14:00:00+01:00')
    result = {'status': 'FT', 'home_ht': outcome, 'away_ht': outcome, 'home_ft': 2, 'away_ft': 1}
    for i in range(n):
        fid = f'{date_key}-{i}'
        forecast = f'{i:064x}'
        data['fixtures'][fid] = {'status': 'settled', 'kickoff': kickoff, 'captured_at': captured,
                                  'observed_at': observation, 'forecast_sha256': forecast, 'result': dict(result)}
        for event, pair in ((GOAL['over15_ht'], ('over', 'under')), (GG, ('yes', 'no'))):
            odds = {pair[0]: odd, pair[1]: 1.55}
            data['samples'].append({'fixture_id': fid, 'market': event, 'date': date_key, 'kickoff': kickoff,
                'captured_at': captured, 'observed_at': observation, 'forecast_sha256': forecast,
                'outcome': outcome, 'calibrated': .67, 'fair': fair(odds)[0][pair[0]], 'supported': True,
                'audit': {'quote_usable': True, 'odd': odd, 'partitions': {'bookmaker_id': '8',
                    'current': point(odds, captured, captured)}}})
    return data


def selection(records, archives=None):
    return shortlist(records, [history()] if archives is None else archives, NOW, DAY)


class TestWeekendShortlist(unittest.TestCase):
    def test_future_forecasts_quotes_and_results_do_not_enter(self):
        future = publication('future')
        future['captured_at'] = '2026-12-11T13:16:00+01:00'
        later_quote = publication('later-quote', updated='2026-12-11T13:11:00+01:00')
        late_archive = history(observation='2026-12-11T13:16:00+01:00')
        out = selection([future, later_quote, publication('valid')], [late_archive])
        self.assertEqual(out['historical_contracts'], 0)
        self.assertEqual(out['proposals'], [])
        self.assertEqual({r['fixture_id'] for r in out['excluded']}, {'valid', 'later-quote'})
        self.assertIsNone(out['first_half_observations'][0]['both_pt_probabilities_up'])
        r = publication('closing')
        with_late = deepcopy(r)
        with_late['multimarket']['matrix']['rows'][0]['calibration_closes'] = {'8': [KICKOFF, KICKOFF, 8.]}
        with_late['settlement'] = {'result': {'status': 'FT', 'home_ft': 22, 'away_ft': 22}}
        self.assertEqual(selection([r]), selection([with_late]))
        archive = history()
        archive['fixtures']['2026-12-10-0']['result']['provider_observed_at'] = '2026-12-11T13:16:00+01:00'
        self.assertEqual(len(historical_samples([archive], stamp(NOW))), 118)

    def test_stale_unexecutable_and_cross_book_rows_are_rejected(self):
        stale = publication('stale', updated='2026-12-11T11:00:00+01:00')
        inactive, mixed = publication('inactive'), publication('mixed')
        inactive['multimarket']['matrix']['rows'][0]['quote_executable'] = False
        mixed['multimarket']['matrix']['rows'][0]['bookmaker_id'] = '9'
        out = selection([stale, inactive, mixed])
        reasons = {r['fixture_id']: r['reason'] for r in out['excluded'] if r.get('market')}
        self.assertEqual(reasons, {'inactive': 'no_executable_offer', 'mixed': 'no_binary_same_book_price', 'stale': 'stale_quote'})
        self.assertEqual(out['proposals'], [])

    def test_bands_shrink_to_market_and_small_bands_do_not_pass(self):
        historic = historical_samples([history(60), history(2, odd=2.6, date_key='2026-12-09')], stamp(NOW))
        group = historical_groups(historic)
        small = history_for(group, GG, 2.6, .60)
        self.assertEqual((small['market_n'], small['n'], small['band_weight']), (62, 2, 2/52))
        self.assertFalse(small['supported'])
        self.assertGreater(small['shadow_probability'], .60)
        self.assertLess(small['shadow_probability'], .85)
        out = selection([publication()], [history(20)])
        self.assertEqual(out['excluded_by_reason']['insufficient_history'], 1)

    def test_opponent_strength_and_absent_statistics_are_explicit(self):
        out = selection([publication()])
        self.assertEqual(out['proposals'][0]['field_evidence']['opponent_strength'], 'unavailable')
        self.assertEqual(out['proposals'][0]['field_evidence']['form'], {'home': {}, 'away': {}})
        missing = publication()
        missing['multimarket']['matrix']['v7']['statistics_at'] = None
        out = selection([seal(missing)])
        self.assertEqual(out['excluded_by_reason']['unsupported_statistics'], 1)

    def test_snapshot_and_fixture_deduplication(self):
        r = publication('one')
        revised = publication('one', kickoff='2026-12-11T14:15:00+01:00')
        contradictory = publication('one', p=.75)
        self.assertEqual(len(selection([r, deepcopy(r)])['proposals']), 1)
        self.assertEqual(selection([r, revised])['excluded_by_reason'], {'ambiguous_kickoff': 1})
        self.assertEqual(selection([r, contradictory])['excluded_by_reason'], {'conflicting_publications': 1})
        divergent_rows = deepcopy(r)
        divergent_rows['multimarket']['matrix']['rows'][0]['bookmaker_id'] = '9'
        self.assertEqual(selection([r, divergent_rows]), selection([divergent_rows, r]))
        self.assertEqual(selection([r, divergent_rows])['excluded_by_reason'], {'conflicting_publications': 1})
        duplicates = deepcopy(r)
        duplicates['multimarket']['matrix']['rows'][0]['calibration_closes'] = {'8': [KICKOFF, KICKOFF, 7.]}
        self.assertEqual(selection([r, duplicates]), selection([r]))
        self.assertEqual(len(historical_samples([history(), history()], stamp(NOW))), 120)
        historical = history()
        historical['fixtures']['2026-12-10-0']['kickoff_conflict'] = True
        self.assertEqual(len(historical_samples([historical], stamp(NOW))), 118)

    def test_maximum_three_unique_fixtures_and_no_padding(self):
        r = publication('one', markets=(GOAL['over15_ht'], GG))
        small = selection([r])
        self.assertEqual(len(small['proposals']), 1)
        self.assertEqual(small['excluded_by_reason']['same_fixture'], 1)
        self.assertEqual(len(selection([r, publication('two')])['proposals']), 2)
        out = selection([r, publication('two'), publication('three'), publication('four')])
        self.assertEqual(len(out['proposals']), 3)
        self.assertEqual(len({p['fixture_id'] for p in out['proposals']}), 3)
        self.assertIn('shortlist_limit', out['excluded_by_reason'])

    def test_sealed_partitions_support_observation_without_selected_rows(self):
        record = publication(markets=(GOAL['over15_ht'], GG))
        record['multimarket']['matrix']['rows'] = []
        audit = selection([record])
        self.assertEqual(audit['proposals'], [])
        self.assertEqual(audit['excluded_by_reason']['no_executable_offer'], 2)
        monitor = audit['first_half_observations'][0]
        self.assertTrue(monitor['both_pt_probabilities_up'])
        self.assertTrue(all(r['source'] == 'archived_v7_partition' for r in monitor['markets'].values()))
        snapshot = record['multimarket']['matrix']['v7']
        snapshot['measurement']['markets'][GG]['partitions']['bookmaker_id'] = 'linked-elsewhere'
        monitor = selection([seal(record)])['first_half_observations'][0]
        self.assertIsNone(monitor['both_pt_probabilities_up'])
        self.assertEqual(monitor['markets'][GG]['status'], 'non_comparable')

    def test_lower_model_edge_and_historical_uncertainty_can_leave_zero(self):
        bad = selection([publication(p=.51)])
        self.assertEqual(bad['excluded_by_reason']['below_break_even'], 1)
        row = publication()
        row['multimarket']['matrix']['v7']['markets'][GOAL['over15_ht']]['ev_low'] = -.03
        self.assertEqual(selection([seal(row)])['excluded_by_reason']['price_uncertainty'], 1)
        report = selection([publication()], [history(outcome=0)])
        self.assertEqual(report['excluded_by_reason']['historical_uncertainty'], 1)
        self.assertTrue(report['empty_reason'])
        self.assertIn('Nessuna candidata', markdown(report))

    def test_provenance_priced_movement_and_reproducibility(self):
        r = publication(markets=(GOAL['over15_ht'], GG))
        snapshot = r['multimarket']['matrix']['v7']
        group = '6|total|ht|1.5|None|8'
        partition = snapshot['measurement']['markets'][GOAL['over15_ht']]['partitions']
        mid = point({'over': 1.75, 'under': 2.12}, '2026-12-11T12:30:00+01:00', '2026-12-11T12:34:00+01:00')
        post = point({'over': 1.1, 'under': 8.}, '2026-12-11T14:02:00+01:00', '2026-12-11T14:03:00+01:00')
        points = [{**p, 'complete': True, 'quote_executable': True} for p in (partition['opening'], mid, partition['current'], post)]
        r['v7_quote_evidence'] = quote_evidence({'kickoff': KICKOFF, 'groups': {group: points}}, snapshot)
        self.assertEqual(r['v7_quote_evidence']['intermediate'][group]['prices'], mid['odds'])
        left, right = selection([r, publication('other')]), selection([publication('other'), r])
        self.assertEqual(left, right)
        chosen = next(p for p in left['proposals'] if p['fixture_id'] == 'game')
        self.assertEqual(chosen['forecast_sha256'], snapshot['sha256'])
        self.assertAlmostEqual(chosen['break_even'], 1 / 1.90)
        observed = next(o for o in left['first_half_observations'] if o['fixture_id'] == 'game')
        self.assertTrue(observed['both_pt_probabilities_up'])
        self.assertTrue(observed['markets'][GOAL['over15_ht']]['movement']['reversal'])
        self.assertIn('Pareggio', markdown(left))


if __name__ == '__main__':
    unittest.main()
