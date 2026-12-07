import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

from v7_decision import BOTH_GOALS, GG_FT, GOAL, RESULTS, elect_two_track_slots
from lateral_matrix import market_id


def quote(event, odd, *, probability=.56, edge=2.0, rise=0.0, label=None):
    return market_id(json.loads(event)), {
        'odd': odd,
        'calibrated': probability,
        'fair': probability - edge / 100,
        'vs_market_pp': edge,
        'ev': probability * odd - 1,
        'supported': True,
        'features': {
            'margin_pct': 4.0,
            'oci': 15.0,
            'persistence': .2,
            'opening_delta_pct': rise,
            'net_delta_pct': rise,
            'delta_pct': rise,
            'without_peak_pct': 88.0,
        },
        'confirmation': {'label': label, 'opening_delta_pct': rise},
        'pattern_id': 'regression-fixture',
        'source_market_id': 'book-' + str(len(event)),
    }


def paths(field_verdict='APERTA_EQUILIBRATA', *, lambda_ft=2.70, lambda_pt=1.40,
          weaker=1.0, market_verdict='NEUTRA', neutral=True, favorite_odd=1.70,
          winner='1'):
    field = {
        'verdict': field_verdict,
        'lambda_ft': lambda_ft,
        'lambda_pt': lambda_pt,
        'weaker_side_lambda': weaker,
        'field_winner': winner,
        'symmetry_pt': .85,
        'accreditation': {'grade': 'FORTE', 'score': 90},
    }
    market = {
        'verdict': market_verdict,
        'neutral_stable': neutral,
        'favorite': {'side': winner, 'odd': favorite_odd},
        'accreditation': {'grade': 'NEUTRO' if market_verdict == 'NEUTRA' else 'FORTE', 'score': 0},
    }
    return {'field': field, 'market': market}


def selected(event_rows, *, field=None, market=None):
    records = dict(event_rows)
    context = paths() if field is None and market is None else {'field': field, 'market': market}
    rates = {'home_ht': .72, 'away_ht': .68, 'home_ft': 1.45, 'away_ft': 1.25}
    return elect_two_track_slots(records, rates, 1.70, context)


class TwoTrackTriadRegressionTests(unittest.TestCase):
    def test_viborg_sonderjyske_recommended_slot_uses_in_band_quote(self):
        rows = [
            quote(GOAL['over15_ht'], 2.20, probability=.48, edge=1.0),
            quote(GOAL['over35_ft'], 2.21, probability=.43, edge=1.5),
        ]
        context = paths(lambda_ft=3.33, lambda_pt=1.48)
        result = selected(rows, field=context['field'], market=context['market'])
        pick = result['recommended_alternative']
        self.assertIsNotNone(pick['key'])
        self.assertIn(pick['event'], (GOAL['over15_ht'], GOAL['over35_ft']))
        self.assertNotEqual(pick['reason'], 'Nessuna quota in fascia')

    def test_ofk_and_venezia_primary_slot_keeps_valid_quoted_candidates(self):
        fixtures = (
            [quote(RESULTS['1'], 1.90, probability=.50, edge=0.0),
             quote(RESULTS['x'], 3.40, probability=.28, edge=0.0),
             quote(RESULTS['2'], 4.30, probability=.22, edge=0.0),
             quote(GG_FT, 1.67, probability=.60, edge=1.0),
             quote(BOTH_GOALS, 1.67, probability=.58, edge=1.2),
             quote(GOAL['over25_ft'], 1.80, probability=.57, edge=1.5)],
            [quote(RESULTS['1'], 1.92, probability=.49, edge=0.0),
             quote(RESULTS['x'], 3.50, probability=.29, edge=0.0),
             quote(RESULTS['2'], 4.10, probability=.22, edge=0.0),
             quote(GG_FT, 1.75, probability=.59, edge=1.0),
             quote(BOTH_GOALS, 1.75, probability=.57, edge=1.2),
             quote(GOAL['over25_ft'], 1.80, probability=.56, edge=1.5)],
        )
        for rows, lambda_ft in zip(fixtures, (2.70, 2.69)):
            with self.subTest(lambda_ft=lambda_ft):
                context = paths(lambda_ft=lambda_ft, lambda_pt=1.35,
                                market_verdict='NEUTRA', neutral=True)
                pick = selected(rows, field=context['field'], market=context['market'])['most_probable']
                self.assertIsNotNone(pick['key'])
                self.assertIn(pick['event'], (GG_FT, BOTH_GOALS, GOAL['over25_ft']))
                self.assertIn(pick['origin'], ('PREVALENZA_CAMPO', 'STUDIO'))
                self.assertNotEqual(pick['reason'], 'Nessuna quota in fascia')

    def test_burgos_cadiz_rising_negative_1x_is_removed_when_alternative_exists(self):
        rising_one = quote(RESULTS['1'], 2.05, probability=.55, edge=-2.5, rise=6.8)
        rising_one[1]['first_odd'] = 1.92
        rows = [rising_one, quote(GG_FT, 1.67, probability=.65, edge=-2.8)]
        context = paths(field_verdict='NEUTRA', lambda_ft=2.70, lambda_pt=1.25,
                        market_verdict='NEUTRA', neutral=False)
        pick = selected(rows, field=context['field'], market=context['market'])['most_probable']
        self.assertEqual(pick['event'], GG_FT)
        self.assertNotEqual(pick['event'], RESULTS['1'])

    def test_over35_requires_lambda_edge_and_confirmation_in_recommended(self):
        over35 = quote(GOAL['over35_ft'], 2.21, probability=.43, edge=1.0)
        over15 = quote(GOAL['over15_ht'], 2.20, probability=.48, edge=1.0)
        low_lambda = paths(lambda_ft=3.14, lambda_pt=1.45)
        pick = selected([over35, over15], field=low_lambda['field'], market=low_lambda['market'])['recommended_alternative']
        self.assertEqual(pick['event'], GOAL['over15_ht'])
        over35_only = quote(GOAL['over35_ft'], 2.21, probability=.43, edge=-.1)
        strong_field = paths(lambda_ft=3.33, lambda_pt=1.45)
        blocked = selected([over35_only], field=strong_field['field'], market=strong_field['market'])['recommended_alternative']
        self.assertEqual(blocked['reason'], 'Bloccato da paletti di sicurezza')

    def test_no_bet_reason_distinguishes_empty_band_from_safety_block(self):
        outside = [quote(GG_FT, 2.20, probability=.55, edge=2.0)]
        blocked = [quote(GOAL['over15_sh'], 1.80, probability=.55, edge=-.1)]
        no_band = selected(outside)['most_probable']
        safety = selected(blocked)['most_probable']
        self.assertEqual(no_band['reason'], 'Nessuna quota in fascia')
        self.assertEqual(safety['reason'], 'Bloccato da paletti di sicurezza')


if __name__ == '__main__':
    unittest.main()
