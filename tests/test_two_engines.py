import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'src'), str(ROOT / 'auditor')]
import two_engines
from lateral_matrix import market_id, specification
from v7_ranked import band

GG_HT = market_id(specification('btts', 'ht', 'yes'))
OVER35 = market_id(specification('total', 'ft', 'over', 3.5))
UNDER35 = market_id(specification('total', 'ft', 'under', 3.5))


def row(odd=3.2, fair=.30, campo=.30, margin=5.0, niche=None):
    return {'odd': odd, 'fair': fair, 'statistics': campo, 'niche_id': niche,
            'features': {'margin_pct': margin, 'oci': 10, 'oci_state': 'current'}}


def market(state='confirmed', margin=5.0):
    return {'state': state, 'margin_pct': margin, 'bookmaker_id': 1}


class TwoEngines(unittest.TestCase):
    def test_minimum_odd_170_no_low_under(self):
        # Policy starts 16/12/2026; historical bands stay untouched.
        self.assertTrue(two_engines.active('2026-12-16T07:00:00+01:00'))
        self.assertFalse(two_engines.active('2026-12-15T07:00:00+01:00'))
        self.assertEqual(two_engines.MIN_ODD, 1.70)
        self.assertTrue(band('most_probable', OVER35, 1.70))

    def test_trap_zone_demoted_and_gated_without_strong(self):
        # Campo +3pp over fair, price not better than fair: trap.
        a = two_engines.assess(row(odd=3.0, fair=.30, campo=.33), OVER35,
                               market(state='stable'), {'state': 'fair'}, 'STUDIO')
        self.assertEqual(a['campo_band'], 'trap')
        self.assertIn('zona_trappola_campo', a['penalties'])
        allowed, reason = two_engines.official_allowed('recommended_alternative', a)
        self.assertFalse(allowed)
        self.assertIn('trappola', reason)

    def test_strong_campo_promoted(self):
        a = two_engines.assess(row(odd=3.2, fair=.30, campo=.37), OVER35,
                               market(), {'state': 'price'}, 'CONVERGENZA_AB')
        self.assertEqual(a['campo_band'], 'strong')
        self.assertIn('campo_fascia_forte', a['strong_validations'])
        self.assertEqual(a['label'], 'Validato mercato + statistiche')
        self.assertTrue(two_engines.colpaccio_validated(a))

    def test_colpaccio_needs_strong_plus_second(self):
        # Only aggio + OCI: no strong validation -> NO BET gate.
        a = two_engines.assess(row(odd=3.0, fair=.30, campo=.28), OVER35,
                               market(state='stable'), {'state': 'below_fair'}, 'STUDIO')
        self.assertFalse(two_engines.colpaccio_validated(a))
        allowed, reason = two_engines.official_allowed('high_odds_shot', a)
        self.assertFalse(allowed)
        self.assertIn('NO BET', reason)

    def test_steam_vulnerable_goal_market_labelled(self):
        a = two_engines.assess(row(odd=3.4, fair=.28, campo=.30, niche='fav_home_pt_vulnerable'),
                               GG_HT, market(), {'state': 'fair'}, 'PREVALENZA_MERCATO')
        self.assertTrue(a['steam_vulnerable'])
        self.assertIn('favorita_vulnerabile', a['strong_validations'])
        self.assertTrue(two_engines.colpaccio_validated(a))

    def test_high_margin_penalty_not_veto(self):
        a = two_engines.assess(row(margin=11.0), OVER35, market(margin=11.0),
                               {'state': 'price'}, 'PREVALENZA_CAMPO')
        self.assertIn('aggio_alto', a['penalties'])
        self.assertNotIn('aggio_valido', a['market_validations'])

    def test_same_book_fair_is_not_a_value_signal(self):
        odd, margin = 3.2, 5
        fair = 1 / odd / (1 + margin / 100)
        a = two_engines.assess(row(odd=odd, fair=fair, campo=.27), OVER35,
                               market(state='stable'), {'state': 'below_fair'}, 'STUDIO')
        self.assertNotIn('prezzo_migliore_fair', a['strong_validations'])
        self.assertFalse(two_engines.colpaccio_validated(a))
        self.assertNotEqual(a['label_id'], 'market')

    def test_replay_band_is_limited_to_observed_odds(self):
        self.assertEqual(two_engines.campo_band(row(odd=3.2, fair=.30, campo=.37))[1], 'strong')
        self.assertEqual(two_engines.campo_band(row(odd=2.2, fair=.30, campo=.37))[1], 'unverified')
        self.assertEqual(two_engines.campo_band(row(odd=3.2, fair=.30, campo=.45))[1], 'unverified')

    def test_steam_requires_confirmed_market_and_margin(self):
        candidate = row(odd=3.4, fair=.28, campo=.30, niche='fav_home_pt_vulnerable')
        for evidence in (market(state='stable'), market(margin=12), {'state':'confirmed','margin_pct':5}):
            a = two_engines.assess(candidate, GG_HT, evidence, {'state':'fair'}, 'STUDIO')
            self.assertTrue(a['steam_vulnerable'])
            self.assertFalse(a['steam_confirmed'])
            self.assertNotIn('favorita_vulnerabile', a['strong_validations'])

    def test_composite_market_does_not_count_itself_twice(self):
        a = two_engines.assess(row(odd=3.0, fair=.30, campo=.28), OVER35,
                               market(), {'state':'below_fair'}, 'STUDIO')
        self.assertIn('mercato_confermato', a['strong_validations'])
        self.assertFalse(two_engines.colpaccio_validated(a))


if __name__ == '__main__':
    unittest.main()
