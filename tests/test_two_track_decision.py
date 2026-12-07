import json
import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from two_track_decision import build_field_verdict, classify_market, candidate_allowed, gold_gate_reasons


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


class TwoTrackDecisionTests(unittest.TestCase):
    def test_field_verdict_is_pure_and_peak_removed(self):
        result = build_field_verdict(balanced_profiles())
        self.assertEqual(result['verdict'], 'APERTA_EQUILIBRATA')
        self.assertEqual(result['lambda_ft'], 4.5)
        self.assertEqual(result['symmetry_pt'], 1.0)
        self.assertEqual(result['basis'], 'historical_without_peak')

    def test_market_verdict_reads_cross_market_snapshot(self):
        records = dict([
            row({'kind':'result','period':'ft','side':'1','line':None},1.60,-1,-1),
            row({'kind':'result','period':'ft','side':'2','line':None},2.40,-1,-1),
            row({'kind':'total','period':'ft','side':'over','line':2.5},1.90,2,0),
            row({'kind':'total','period':'ht','side':'over','line':1.5},2.40,2,0),
            row({'kind':'btts','period':'ht','side':'yes','line':None},3.80,1,0)])
        self.assertEqual(classify_market(records)['verdict'], 'CONFERMA_GOL')

    def test_unconfirmed_rise_wins_over_field_goal_scenario(self):
        records = dict([
            row({'kind':'result','period':'ft','side':'1','line':None},1.45,-1,1),
            row({'kind':'result','period':'ft','side':'2','line':None},3.20,1,0),
            row({'kind':'total','period':'ft','side':'over','line':2.5},1.85,3,3,label='Rialzo senza conferma'),
            row({'kind':'btts','period':'ft','side':'yes','line':None},2.20,2,4,label='Rialzo senza conferma'),
            row({'kind':'total','period':'ht','side':'over','line':1.5},3.10,2,4,label='Rialzo senza conferma'),
            row({'kind':'total','period':'ft','side':'under','line':2.5},1.95,3,-2)])
        self.assertEqual(classify_market(records)['verdict'], 'RIALZO_CHIUSURA')
        field = {'verdict':'APERTA_EQUILIBRATA','weaker_side_lambda':1.0,'lambda_ft':3.0,'field_winner':'1'}
        market = {'verdict':'RIALZO_CHIUSURA','favorite':{'side':'1','odd':1.45}}
        goal_key = next(key for key in records if json.loads(key).get('side') == 'over'
                        and json.loads(key).get('line') == 2.5)
        self.assertFalse(candidate_allowed('most_probable', goal_key, records[goal_key], field, market))

    def test_closed_game_under25_needs_market_edge_price_and_aggio(self):
        field = {'verdict':'GARA_CHIUSA','lambda_ft':2.1,'weaker_side_lambda':.9,'field_winner':None}
        market = {'verdict':'RIALZO_CHIUSURA','favorite':{'odd':2.0}}
        key, candidate = row({'kind':'total','period':'ft','side':'under','line':2.5},1.90,3,0)
        self.assertTrue(candidate_allowed('most_probable', key, candidate, field, market))
        candidate['fair'] = .55
        self.assertFalse(candidate_allowed('most_probable', key, candidate, field, market))

    def test_high_odds_shot_caps_and_gold_gate(self):
        field = {'verdict':'DOMINIO_FAVORITA','lambda_ft':3.2,'weaker_side_lambda':.7,
                 'field_winner':'2','symmetry_pt':.4}
        market = {'verdict':'CONFERMA_GOL','favorite':{'odd':1.8}}
        key, pick = row({'kind':'result','period':'ft','side':'2','line':None},7.50,0,0)
        self.assertTrue(candidate_allowed('high_odds_shot',key,pick,field,market))
        pick['odd'] = 7.51
        self.assertFalse(candidate_allowed('high_odds_shot',key,pick,field,market))
        pick.update(odd=4.2, vs_market_pp=6.1, two_track_convergent=True,
                    field_verdict='DOMINIO_FAVORITA',market_verdict='CONFERMA_GOL',
                    decision_spec={'kind':'total','period':'ft','side':'over'})
        self.assertIn('two_track_vs_market_band',gold_gate_reasons(pick))
        pick['vs_market_pp'] = 3.0
        pick['features']['oci'] = 50
        self.assertIn('two_track_oci_saturated_or_missing',gold_gate_reasons(pick))


if __name__ == '__main__':
    unittest.main()
