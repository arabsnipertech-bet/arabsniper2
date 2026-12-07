import json
import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from two_track_decision import (
    build_field_verdict, classify_market, candidate_allowed, candidate_decision,
    gold_gate_reasons,
)


def row(spec, odd=2.0, edge=2.0, delta=0.0, oci=10.0, margin=5.0, label=None, supported=True):
    key = json.dumps(spec, separators=(',', ':'), sort_keys=True)
    return key, {'odd': odd, 'calibrated': .55, 'fair': .55-edge/100, 'supported': supported,
        'features': {'delta_pct': delta, 'opening_delta_pct': delta, 'net_delta_pct': delta,
                     'oci': oci, 'margin_pct': margin, 'persistence': .5},
        'quote_state': 'stable' if delta == 0 else 'moving',
        'confirmation': {'label': label, 'opening_delta_pct': delta},
        'spec_kind': spec['kind'], 'side': spec['side']}


def balanced_profiles():
    def team(goals, conceded, ht, ht_conceded):
        rows = [{'team_goals_ft': g, 'team_conceded_ft': c,
                 'team_goals_ht': h, 'team_conceded_ht': hc}
                for g,c,h,hc in zip(goals,conceded,ht,ht_conceded)]
        return {'rows': rows, 'ht_rows': rows}
    return {'home': team([4,3,3],[2,2,2],[2,1,1],[1,1,1]),
            'away': team([2,2,2],[2,2,2],[1,1,1],[1,1,1])}


def field_path(verdict='APERTA_EQUILIBRATA', grade='FORTE', *, winner='1',
               ft=3.0, pt=1.4, weak=1.0, symmetry=.9):
    return {'verdict': verdict, 'lambda_ft': ft, 'lambda_pt': pt,
            'pt_share': pt/ft if ft else None, 'weaker_side_lambda': weak,
            'symmetry_pt': symmetry, 'field_winner': winner,
            'accreditation': {'grade': grade, 'score': {'FORTE':90,'MEDIO':55,'NEUTRO':0}[grade]}}


def market_path(verdict='CONFERMA_GOL', grade='FORTE', *, favorite_side='1',
                favorite_odd=1.70, stable=False):
    return {'verdict': verdict, 'favorite': {'side': favorite_side, 'odd': favorite_odd},
            'neutral_stable': stable, 'snapshot_complete': True,
            'markets': {'over25_ft': {'delta_pct': -1.0, 'oci': 10.0},
                        'over15_pt': {'delta_pct': -1.0, 'oci': 10.0},
                        'gg_pt': {'delta_pct': 1.0, 'oci': 10.0}},
            'accreditation': {'grade': grade, 'score': {'FORTE':90,'MEDIO':55,'NEUTRO':0}[grade]}}


class TwoTrackDecisionTests(unittest.TestCase):
    def test_field_verdict_is_pure_peak_removed_and_accredited(self):
        result = build_field_verdict(balanced_profiles())
        self.assertEqual(result['verdict'], 'APERTA_EQUILIBRATA')
        self.assertEqual(result['lambda_ft'], 4.5)
        self.assertEqual(result['symmetry_pt'], 1.0)
        self.assertEqual(result['basis'], 'historical_without_peak')
        self.assertEqual(result['accreditation']['grade'], 'NEUTRO')
        self.assertFalse(result['accreditation']['sample_solid'])

    def test_market_verdict_reads_cross_market_snapshot(self):
        records = dict([
            row({'kind':'result','period':'ft','side':'1','line':None},1.60,-1,-1,oci=10),
            row({'kind':'result','period':'ft','side':'2','line':None},2.40,-1,-1,oci=10),
            row({'kind':'total','period':'ft','side':'over','line':2.5},1.90,2,0,oci=10),
            row({'kind':'total','period':'ht','side':'over','line':1.5},2.40,2,0,oci=10),
            row({'kind':'btts','period':'ht','side':'yes','line':None},3.80,1,0,oci=10)])
        result = classify_market(records)
        self.assertEqual(result['verdict'], 'CONFERMA_GOL')
        self.assertEqual(result['accreditation']['grade'], 'MEDIO')
        self.assertFalse(result['snapshot_complete'])

    def test_flat_complete_snapshot_with_zero_oci_is_neutral(self):
        records = dict([
            row({'kind':'result','period':'ft','side':'1','line':None},1.60,0,0,oci=0),
            row({'kind':'result','period':'ft','side':'x','line':None},3.60,0,0,oci=0),
            row({'kind':'result','period':'ft','side':'2','line':None},5.00,0,0,oci=0),
            row({'kind':'total','period':'ft','side':'over','line':2.5},1.90,0,0,oci=0),
            row({'kind':'total','period':'ht','side':'over','line':1.5},2.40,0,0,oci=0),
            row({'kind':'btts','period':'ht','side':'yes','line':None},3.80,0,0,oci=0)])
        result = classify_market(records)
        self.assertEqual(result['verdict'], 'NEUTRA')
        self.assertEqual(result['accreditation']['grade'], 'NEUTRO')
        self.assertTrue(result['neutral_stable'])

    def test_unconfirmed_rise_blocks_goal_candidate_even_when_field_is_open(self):
        records = dict([
            row({'kind':'result','period':'ft','side':'1','line':None},1.45,-1,1),
            row({'kind':'result','period':'ft','side':'2','line':None},3.20,1,0),
            row({'kind':'total','period':'ft','side':'over','line':2.5},1.85,3,3,label='Rialzo senza conferma'),
            row({'kind':'btts','period':'ft','side':'yes','line':None},2.20,2,4,label='Rialzo senza conferma'),
            row({'kind':'total','period':'ht','side':'over','line':1.5},3.10,2,4,label='Rialzo senza conferma'),
            row({'kind':'total','period':'ft','side':'under','line':2.5},1.95,3,-2)])
        self.assertEqual(classify_market(records)['verdict'], 'RIALZO_CHIUSURA')
        field = field_path(weak=1.0)
        market = market_path('RIALZO_CHIUSURA', favorite_side='1', favorite_odd=1.45)
        goal_key = next(key for key in records if json.loads(key).get('side') == 'over'
                        and json.loads(key).get('line') == 2.5)
        self.assertFalse(candidate_allowed('most_probable', goal_key, records[goal_key], field, market))

    def test_closed_game_under25_needs_market_edge_price_and_aggio(self):
        field = field_path('GARA_CHIUSA', grade='MEDIO', ft=2.1, pt=.9, weak=.9)
        market = market_path('RIALZO_CHIUSURA', 'MEDIO', favorite_odd=2.0)
        key, candidate = row({'kind':'total','period':'ft','side':'under','line':2.5},1.90,3,0)
        self.assertTrue(candidate_allowed('most_probable', key, candidate, field, market))
        candidate['fair'] = .55
        self.assertFalse(candidate_allowed('most_probable', key, candidate, field, market))

    def test_high_odds_shot_caps_and_gold_gate(self):
        field = field_path('DOMINIO_FAVORITA', 'MEDIO', winner='2',
                           ft=3.2, pt=1.1, weak=.7, symmetry=.4)
        market = market_path('DOMINIO_SENSO_UNICO', 'MEDIO',
                             favorite_side='2', favorite_odd=1.8)
        key, pick = row({'kind':'result','period':'ft','side':'2','line':None},7.50,0,0)
        self.assertTrue(candidate_allowed('high_odds_shot',key,pick,field,market))
        pick['odd'] = 7.51
        self.assertFalse(candidate_allowed('high_odds_shot',key,pick,field,market))
        pick.update(odd=4.2, vs_market_pp=3.0, two_track_convergent=True,
                    decision_basis='PREVALENZA_CAMPO',
                    field_verdict='DOMINIO_FAVORITA',market_verdict='DOMINIO_SENSO_UNICO',
                    decision_spec={'kind':'total','period':'ft','side':'over'})
        self.assertIn('two_track_non_convergent_basis',gold_gate_reasons(pick))
        pick['decision_basis'] = 'CONVERGENZA'
        pick['features']['oci'] = 50
        self.assertIn('two_track_oci_saturated_or_missing',gold_gate_reasons(pick))

    def test_second_half_goal_is_not_a_fallback(self):
        field = field_path()
        market = market_path()
        key, candidate = row({'kind':'total','period':'sh','side':'over','line':1.5},1.90,-.1,0)
        self.assertFalse(candidate_allowed('recommended_alternative', key, candidate, field, market))

    def test_four_accreditation_routes(self):
        over25 = {'kind':'total','period':'ft','side':'over','line':2.5}
        result1 = {'kind':'result','period':'ft','side':'1','line':None}

        # Case 1: the two credited tracks support the same open-goals scenario.
        field = field_path('APERTA_EQUILIBRATA', 'FORTE', winner='1', ft=3.0, pt=1.4)
        market = market_path('CONFERMA_GOL', 'FORTE', favorite_side='1')
        _, candidate = row(over25, 1.90, 2.0, -1.0, oci=10)
        decision = candidate_decision('most_probable', over25, candidate, field, market)
        self.assertTrue(decision['allowed'])
        self.assertEqual(decision['decision_basis'], 'CONVERGENZA')

        # Case 2: a strong closure signal takes precedence over a conflicting open-field verdict.
        field = field_path('APERTA_EQUILIBRATA', 'FORTE', winner='2', ft=3.0, pt=1.4)
        market = market_path('RIALZO_CHIUSURA', 'FORTE', favorite_side='1', favorite_odd=1.55)
        _, candidate = row(result1, 1.55, 1.0, 0, oci=10)
        decision = candidate_decision('most_probable', result1, candidate, field, market)
        self.assertTrue(decision['allowed'])
        self.assertEqual(decision['decision_basis'], 'PREVALENZA_MERCATO')

        # Case 3: a medium field path wins while the complete market snapshot is flat.
        field = field_path('APERTA_EQUILIBRATA', 'MEDIO', winner='1', ft=3.0, pt=1.4)
        market = market_path('NEUTRA', 'NEUTRO', stable=True)
        _, candidate = row(over25, 1.90, 0.0, 0, oci=0)
        decision = candidate_decision('most_probable', over25, candidate, field, market)
        self.assertTrue(decision['allowed'])
        self.assertEqual(decision['decision_basis'], 'PREVALENZA_CAMPO')

        # Case 4: both paths are neutral; no statistical or market signal can fill the slot.
        field = field_path('NEUTRA', 'NEUTRO', ft=2.2, pt=1.0, weak=1.0, symmetry=.9)
        market = market_path('NEUTRA', 'NEUTRO', stable=True)
        _, candidate = row(over25, 1.90, -1.0, 0, oci=0)
        decision = candidate_decision('most_probable', over25, candidate, field, market)
        self.assertFalse(decision['allowed'])
        self.assertEqual(decision['decision_basis'], 'NO_BET')


if __name__ == '__main__':
    unittest.main()