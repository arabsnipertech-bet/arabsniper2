from copy import deepcopy
import json
import unittest

from test_v7_shortlist import CAPTURED, DAY, EARLIEST, NOW, SEEN, UPDATED, point, publication, seal
from gold_shortlist_shadow import freeze_reports, summarize
from gold_triad_reserves import browser_report, build_report, fill_board, gap_in_range
from lateral_matrix import market_id, specification
from multimarket_model import fair, stamp
from v7_decision import GG, GOAL, SIGNAL_ROLES, UNDER15_PT, UNDER25_FT
from v7_probability import VERSION


def with_market(record, event, odd, p, *, before=None, stats=None):
    matrix = record['multimarket']['matrix']
    snapshot = matrix['v7']
    spec = json.loads(event)
    side, kind = spec['side'], spec['kind']
    opposite = {'yes': 'no', 'no': 'yes', 'over': 'under', 'under': 'over'}.get(side)

    def partition(price):
        values = {side: price}
        others = [opposite] if opposite else list({'1', 'x', '2'} - {side})
        complementary = len(others) / (1.045 - 1 / price)
        return {**values, **dict.fromkeys(others, complementary)}

    prices = partition(odd)
    fair_p, margin = fair(prices)
    quote = {'bookmaker': 'Operatore', 'bookmaker_id': '8', 'provider_updated_at': UPDATED, 'quote_observed_at': SEEN}
    bet = {'result': 1, 'btts': 34, 'total': 6}[kind]
    matrix['rows'].append({'id': event, 'spec': spec, 'bet_id': bet, **quote, 'odd': odd, 'quote_status': 'recent',
                           'quote_executable': True, 'probability_model': VERSION,
                           'selected_market_fair_pct': 100 * fair_p[side], 'selected_margin_pct': margin})
    snapshot['markets'][event] = {'source_market_id': event, 'odd': odd, 'calibrated': p,
                                  'fair': fair_p[side], 'statistics': stats if stats is not None else p,
                                  'supported': True, 'quote': quote, 'pricing_evidence': {'basis': 'binary'},
                                  'ev_low': (p - .01) * odd - 1}
    snapshot['measurement']['markets'][event] = {'quote_usable': True, 'partitions': {
        'bookmaker_id': '8', 'bet_id': bet, 'spec': spec,
        'current': point(prices, UPDATED, SEEN),
        'opening': point(partition(before), EARLIEST, EARLIEST) if before else None,
    }}
    return record


def reserve_publication(fid='reserve'):
    record = publication(fid, markets=())
    snapshot = record['multimarket']['matrix']['v7']
    snapshot['triad'] = {role: dict(tier='NO_BET', quote_state='no_offer') for role in SIGNAL_ROLES}
    with_market(record, GOAL['over25_ft'], 1.65, .61, before=1.80)
    with_market(record, GOAL['over15_ht'], 2.05, .51, before=2.22)
    with_market(record, GG, 4.0, .27, before=4.5)
    return seal(record)


def build(*records, now=NOW):
    return build_report(records, [], stamp(now), DAY)


class TestGoldTriadReserves(unittest.TestCase):
    def test_fill_three_and_preserve_the_official_snapshot(self):
        record = reserve_publication()
        original = deepcopy(record)
        report = build(record)
        self.assertEqual([r['market'] for r in report['proposals']], [GOAL['over25_ft'], GOAL['over15_ht'], GG])
        self.assertEqual([r['model_probability'] for r in report['proposals']], [.61, .51, .27])
        self.assertEqual(report, build(record, deepcopy(record)))
        self.assertEqual(record, original)
        browser = browser_report(report)
        self.assertEqual(browser['selected'], 3)
        self.assertNotIn('excluded', browser)
        self.assertEqual(set(browser['fixtures']['reserve']), set(SIGNAL_ROLES))

    def test_occupied_slots_are_used_as_constraints(self):
        record = reserve_publication()
        snapshot = record['multimarket']['matrix']['v7']
        snapshot['triad']['most_probable'] = {'tier': 'BLU', 'market_id': UNDER15_PT, 'probability': .60}
        out = build(seal(record))
        self.assertNotIn(GG, [r['market'] for r in out['proposals']])
        self.assertNotIn(GOAL['over15_ht'], [r['market'] for r in out['proposals']])
        self.assertTrue(all(r['model_probability'] <= .60 for r in out['proposals']))
        self.assertTrue(out['excluded'])

    def test_pairwise_coherence_cannot_hide_a_three_way_contradiction(self):
        under = {'market': UNDER25_FT, 'model_probability': .65}
        second = {'market': market_id(specification('total', 'sh', 'over', .5)),
                  'model_probability': .51, 'price_supported': True,
                  'support': 'same_contract'}
        third = {'market': GG, 'model_probability': .23, 'price_supported': True, 'support': 'same_contract'}
        picked = fill_board([under, None, None], [[], [second], [third]])
        self.assertIs(picked[0], under)
        self.assertEqual(sum(bool(x) for x in picked), 2)

    def test_missing_stale_future_mixed_operator_or_native_market(self):
        record = reserve_publication()
        matrix = record['multimarket']['matrix']
        matrix['rows'][0]['bookmaker_id'] = '9'
        matrix['rows'][1]['bet_id'] = 26
        matrix['rows'][2]['quote_observed_at'] = '2026-12-11T13:16:00+01:00'
        report = build(record)
        self.assertEqual(report['proposals'], [])
        fresh_record = reserve_publication()
        self.assertEqual(build(fresh_record, now='2026-12-11T13:58:00+01:00')['proposals'], [])
        matrix['v7']['statistics_at'] = None
        self.assertEqual(build(seal(record))['excluded'][0]['reason'], 'unsupported_statistics')
        self.assertEqual(build(fresh_record, now=CAPTURED)['proposals'], [])

    def test_market_confirmation_and_price_support_stay_distinct(self):
        record = publication(markets=())
        record['multimarket']['matrix']['v7']['triad'] = {
            role: dict(tier='NO_BET', quote_state='no_offer') for role in SIGNAL_ROLES}
        with_market(record, GOAL['over15_ht'], 2.05, .463, before=2.20)
        report = build(seal(record))
        self.assertEqual(len(report['proposals']), 1)
        self.assertFalse(report['proposals'][0]['price_supported'])
        down = publication(markets=())
        down['multimarket']['matrix']['v7']['triad'] = record['multimarket']['matrix']['v7']['triad']
        with_market(down, GOAL['over15_ht'], 2.05, .50, before=1.90)
        self.assertEqual(build(seal(down))['proposals'], [])
        unverified = publication(markets=())
        unverified['multimarket']['matrix']['v7']['triad'] = record['multimarket']['matrix']['v7']['triad']
        with_market(unverified, GOAL['over15_ht'], 2.05, .50)
        self.assertEqual(build(seal(unverified))['proposals'], [])

    def test_tied_conflicting_references_block_even_extra_matrix_contracts(self):
        record = reserve_publication()
        changed = deepcopy(record)
        changed['multimarket']['matrix']['rows'][0]['bookmaker_id'] = '9'
        self.assertEqual(build(record, changed), build(changed, record))
        self.assertEqual(build(record, changed)['excluded'][0]['reason'], 'conflicting_publications')

    def test_market_gap_boundary_matches_the_display(self):
        self.assertTrue(gap_in_range('high_odds_shot', .17, .14, 8))
        self.assertFalse(gap_in_range('high_odds_shot', .17, .12, 8))
        self.assertTrue(gap_in_range('recommended_alternative', .485, .50, 2))
        self.assertFalse(gap_in_range('recommended_alternative', .4849, .50, 2))

    def test_current_policy_excludes_under_reserves_after_expansion(self):
        record = reserve_publication()
        original = build(record)
        with_market(record, UNDER15_PT, 1.50, .68, before=1.61)
        with_market(record, UNDER25_FT, 2.25, .46, before=2.42)
        actual = build(seal(record))
        self.assertEqual([c['market'] for c in original['proposals']],
                         [c['market'] for c in actual['proposals']])

    def test_shadow_reserves_and_shortlist_count_their_own_contracts(self):
        report = build(reserve_publication())
        other = {**report, 'protocol': 'v7-weekend-shortlist-v1', 'sha256': 'other'}
        rows = [{**r, 'published_at': NOW} for r in freeze_reports({'reserve': report, 'shortlist': other})]
        result = summarize(rows, {}, stamp(NOW))
        self.assertEqual(result['pending']['n'], 3)
        self.assertEqual(result['reserves']['pending']['n'], 3)
        self.assertEqual(result['reserves']['fixtures'], 1)
