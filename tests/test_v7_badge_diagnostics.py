from copy import deepcopy
import json
from pathlib import Path
import sys
import unittest

sys.path[:0] = [str(Path(__file__).parents[1]/'src'), str(Path(__file__).parent)]
from test_v7 import assessment, AT, META, START
from quote_cache import mark_stable
from v7_badge_diagnostics import add_match, empty_funnel, cache_counterfactual
from v7_decision import capture, fingerprint


def fixture(retained=False, provider_time=None):
    a = deepcopy(assessment())
    if provider_time:
        for source in a['matrix']['rows']:
            source.update(provider_updated_at=provider_time, quote_observed_at=provider_time)
    if retained:
        for source in a['matrix']['rows']:
            mark_stable(source, START)
    a['matrix']['v7'] = capture(a, deepcopy(META), AT)
    return {'fixture': deepcopy(META), 'multimarket': a}


class BadgeDiagnostics(unittest.TestCase):
    def cache_case(self):
        from test_selected_contract_badges import SelectedContractBadges
        from lateral_matrix import specification
        pick, row, source = SelectedContractBadges().fixture(specification('btts','ft','yes'))
        source['prematch_stable'] = True
        source['opportunity']['reasons'].append('v7_quote_unusable')
        pick.update(probability=row['calibrated'], study_only=True, observation_only=True)
        return pick, row, source, {'triad': {'most_probable': pick}}

    def test_cache_counterfactual_preserves_every_numeric_and_role_requirement(self):
        pick, row, source, snap = self.cache_case(); before = deepcopy((pick,row,source,snap))
        result = cache_counterfactual('most_probable',pick,row,source,snap,fresh_now=True,same_price=True)
        self.assertEqual(result['also_existing_role_limits_and_confirmed_picks_coherent'],1)
        self.assertEqual(result['of_these_currently_marked_study'],1)
        self.assertEqual((pick,row,source,snap),before)
        row['ev_low'] = .0199
        result = cache_counterfactual('most_probable',pick,row,source,snap,fresh_now=True,same_price=True)
        self.assertEqual(result['also_existing_value_checks_pass'],0)

    def test_cache_counterfactual_does_not_waive_other_failures_or_old_price_clocks(self):
        pick,row,source,snap = self.cache_case()
        for field in ('fresh_now','same_price'):
            flags = dict(fresh_now=True,same_price=True); flags[field]=False
            self.assertEqual(cache_counterfactual('most_probable',pick,row,source,snap,**flags)
                             ['also_existing_value_checks_pass'],0)
        source['opportunity']['reasons'].append('history')
        self.assertFalse(cache_counterfactual('most_probable',pick,row,source,snap,fresh_now=True,same_price=True))

    def test_diagnosis_keeps_exact_sources_and_forecasts_and_exports_only_aggregates(self):
        match = fixture(True); before = deepcopy(match)
        funnel = empty_funnel(); add_match(funnel, match, AT)
        self.assertEqual(match, before)
        self.assertEqual(funnel['counts']['verified_snapshots'], 1)
        self.assertGreater(funnel['counts']['retained_slots_within_current_premium_clock'], 0)
        self.assertEqual(funnel['counts']['retained_slots'], funnel['counts']['selected_slots'])
        encoded = json.dumps(funnel)
        for field in ('bookmaker_id', 'fixture_id', 'captured_at', 'odd', 'calibrated'):
            self.assertNotIn('"'+field+'"', encoded)
        self.assertEqual(funnel['counts']['source_gold_eligible'], 0)

    def test_a_single_promoted_slot_is_counted_without_requiring_the_other_two(self):
        match = fixture(); snapshot = match['multimarket']['matrix']['v7']
        picks = [p for p in snapshot['triad'].values() if p]
        self.assertGreater(len(picks), 1)
        for p in picks: p['tier'] = 'BLU'
        picks[-1]['tier'] = 'GOLD'
        snapshot['sha256'] = fingerprint({k:v for k,v in snapshot.items() if k != 'sha256'})
        funnel = empty_funnel(); add_match(funnel, match, AT)
        self.assertEqual(funnel['slot_tiers']['GOLD'], 1)
        self.assertEqual(funnel['slot_tiers']['BLU'], len(picks)-1)

    def test_old_retained_quotes_are_usable_without_being_fresh_premium_observations(self):
        match = fixture(True, '2026-11-09T20:29:00Z')
        funnel = empty_funnel(); add_match(funnel, match, AT)
        self.assertGreater(funnel['counts']['quotes_still_usable_at_diagnosis'], 0)
        self.assertEqual(funnel['counts']['quotes_within_current_premium_clock'], 0)
        self.assertEqual(funnel['counts']['retained_slots_within_current_premium_clock'], 0)

    def test_a_new_source_clock_cannot_be_substituted_into_a_sealed_old_forecast(self):
        match = fixture(True)
        for source in match['multimarket']['matrix']['rows']:
            source['provider_updated_at'] = '2026-11-09T21:29:00Z'
        funnel = empty_funnel(); add_match(funnel, match, AT)
        self.assertGreater(funnel['counts']['snapshot_source_quote_mismatch'], 0)
        self.assertEqual(funnel['counts']['retained_slots'], 0)

    def test_invalid_seal_cannot_supply_badge_evidence(self):
        match = fixture(); match['multimarket']['matrix']['v7']['weight'] = .99
        funnel = empty_funnel(); add_match(funnel, match, AT)
        self.assertEqual(funnel['counts'], {'fixtures':1,'snapshot_missing_or_unverifiable':1})


if __name__ == '__main__': unittest.main()
