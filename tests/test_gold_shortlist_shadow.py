from copy import deepcopy
from datetime import datetime, timezone
import unittest

from test_gold_storage import Fake
from gold_shadow_storage import INDEX, PUBLISHED, STAGED, confirm, get_document, prepare, read_catalog
from gold_shortlist_shadow import outcome, summarize
from gold_storage import sha
from multimarket_model import stamp
from v7_decision import fingerprint


DAY = '2026-12-10'
PUBLISHED_AT = '2026-12-10T11:15:00Z'
KICKOFF = '2026-12-10T12:00:00Z'
AFTER = '2026-12-10T15:00:00Z'
GOAL = '{"kind":"total","line":1.5,"period":"ht","side":"over"}'
ANTI = GOAL.replace('"over"', '"under"')


def report(market=GOAL, selected=True):
    item = {'fixture_id': 'game', 'kickoff': KICKOFF, 'published_at': '2026-12-10T11:08:00Z',
            'market': market, 'role': 'recommended_alternative', 'model_probability': .64,
            'field_probability': .61, 'market_probability': .52, 'historical_evidence': {'shadow_probability': .63},
            'quote': {'bookmaker_id': '8', 'bet_id': 6, 'provider_updated_at': '2026-12-10T11:00:00Z',
                      'quote_observed_at': '2026-12-10T11:02:00Z', 'quote_executable': True},
            'odd': 2.1, 'forecast_sha256': '3'*64, 'movement': {'status': 'verified'}}
    if not selected:
        item['reason'] = 'historical_uncertainty'
    return {DAY: {'date': DAY, 'as_of': '2026-12-10T11:10:00Z', 'sha256': fingerprint(item),
                  'protocol': 'v7-weekend-shortlist-v1', 'proposals': [item] if selected else [],
                  'excluded': [] if selected else [item]}}


def observation(market=GOAL, fixture='game', selected=True):
    from gold_shortlist_shadow import freeze_reports
    r = report(market, selected)
    for row in r[DAY]['proposals'] + r[DAY]['excluded']:
        row['fixture_id'] = fixture
    return {**freeze_reports(r)[0], 'published_at': PUBLISHED_AT}


def source():
    return {'sha256': 'f'*64, 'fixtures': {'game': {
        'kickoff': KICKOFF, 'status': 'settled', 'observed_at': '2026-12-10T14:10:00Z',
        'captured_at': '2026-12-10T11:59:00Z',
        'result': {'status': 'FT', 'provider_kickoff': KICKOFF, 'home_ht': 1, 'away_ht': 1,
                   'home_ft': 1, 'away_ft': 1},
        'measurement': {'markets': {GOAL: {'quote_usable': True, 'partitions': {
            'bookmaker_id': '8', 'bet_id': 6, 'spec': observation()['spec'], 'current': {
                'provider_updated_at': '2026-12-10T11:55:00Z', 'observed_at': '2026-12-10T11:56:00Z',
                'odds': {'over': 2., 'under': 1.90}},
        }}}},
    }}}


class Collision(Exception):
    response = {'Error': {'Code': 'PreconditionFailed'}}


class ShadowStore(Fake):
    def __init__(self):
        super().__init__()
        self.when = stamp(PUBLISHED_AT)
        self.modified = {}

    def put_object(self, **kw):
        key = kw['Key']
        if kw.get('IfNoneMatch') == '*' and key in self.objects:
            raise Collision()
        super().put_object(**kw)
        self.modified[key] = self.when

    def get_object(self, **kw):
        return {**super().get_object(**kw), 'LastModified': self.modified[kw['Key']]}

    def list_objects_v2(self, Bucket, Prefix, StartAfter):
        return {'Contents': [{'Key': k} for k in sorted(self.objects) if k.startswith(Prefix) and k > StartAfter]}


class ShadowMonitoring(unittest.TestCase):
    def test_exact_contract_deduplication_and_complementary_scoring(self):
        first, reverse = observation(), observation(ANTI)
        later = {**first, 'id': 'repeat', 'published_at': '2026-12-10T11:18:00Z'}
        excluded = observation(fixture='another', selected=False)
        data = summarize([later, excluded, reverse, first], {DAY: source()}, stamp(AFTER))
        self.assertEqual((data['observations'], data['proposals'], data['fixtures']), (4, 2, 1))
        self.assertEqual((data['closed']['won'], data['closed']['lost']), (1, 1))
        self.assertEqual(data['matched']['n'], 1)
        self.assertEqual(set(data['matched']['models']), {'v7', 'campo', 'fair', 'experimental'})
        self.assertEqual(data['matched']['evidence'], 'insufficient')
        self.assertAlmostEqual(data['roi']['value'], .05)
        self.assertIsNone(data['roi']['intervals']['fixture_id']['interval'])
        self.assertEqual(data['exclusions'], {'La frequenza storica prudente non supera la soglia media delle quote': 1})

    def test_refunds_and_halves_keep_payout_without_binary_scores(self):
        asian = '{"kind":"asian_total","line":2.25,"period":"ft","side":"over"}'
        rows = [observation(asian), observation(asian.replace('over','under')),
                observation(asian.replace('2.25','2.0'))]
        data = summarize(rows, {DAY: source()}, stamp(AFTER))
        self.assertEqual((data['closed']['half_wins'], data['closed']['half_losses'], data['closed']['refunded']), (1,1,1))
        self.assertAlmostEqual(data['roi']['value'], .05/3)
        self.assertIsNone(data['hit_rate']['value'])
        self.assertEqual(data['matched']['n'], 0)

    def test_missing_ambiguous_and_future_result_remain_pending(self):
        row = observation()
        cutoff = stamp(AFTER)
        self.assertEqual(outcome(row, {}, cutoff)['reason'], 'awaiting_result')
        self.assertEqual(outcome(row, source(), cutoff, conflicting=True)['reason'], 'ambiguous_kickoff')
        fixtures = source()
        fixtures['fixtures']['game']['result']['provider_kickoff'] = '2026-12-10T13:00:00Z'
        self.assertEqual(outcome(row, fixtures, cutoff)['reason'], 'ambiguous_kickoff')
        fixtures = source()
        fixtures['fixtures']['game']['result']['home_ht'] = None
        self.assertEqual(outcome(row, fixtures, cutoff)['reason'], 'unresolved_contract')
        self.assertEqual(outcome(row, source(), stamp('2026-12-10T13:00:00Z'))['reason'], 'result_timing')
        later = {**row, 'id':'late', 'published_at':'2026-12-10T15:05:00Z'}
        self.assertEqual(summarize([later], {DAY: source()}, cutoff)['observations'], 0)

    def test_clv_requires_same_native_contract_and_pre_kickoff_observation(self):
        row = observation()
        cutoff = stamp(AFTER)
        self.assertAlmostEqual(outcome(row, source(), cutoff)['clv']['value'], .05)
        for field, unequal in (('bookmaker_id', '9'), ('bet_id', 34), ('spec', observation(ANTI)['spec'])):
            archive = source()
            archive['fixtures']['game']['measurement']['markets'][GOAL]['partitions'][field] = unequal
            self.assertIsNone(outcome(row, archive, cutoff)['clv'])
        later = source()
        point = later['fixtures']['game']['measurement']['markets'][GOAL]['partitions']['current']
        point['observed_at'] = '2026-12-10T12:01:00Z'
        self.assertIsNone(outcome(row, later, cutoff)['clv'])
        stale = deepcopy(row)
        stale['quote']['provider_updated_at'] = '2026-12-10T09:00:00Z'
        settled = outcome(stale, source(), cutoff)
        self.assertEqual(settled['status'], 'closed')
        self.assertIsNone(settled['roi'])
        self.assertIsNone(settled['clv'])

    def test_append_only_receipt_and_recovery_use_served_catalog(self):
        store = ShadowStore()
        projection, ref = prepare(store, 'gold', {}, report(), stamp(PUBLISHED_AT))
        self.assertEqual((projection['pending']['n'], projection['confirmed_observations']), (1,0))
        stage = store.objects[STAGED+ref]
        self.assertIsNone(confirm(store, 'gold', ref, ({}, stamp(PUBLISHED_AT))))
        self.assertFalse(any(k.startswith(PUBLISHED) for k in store.objects))
        store.put_object(Bucket='gold', Key='arab_quote_model_research.json', Body=(
            '{"_gold_shadow_receipt":"'+ref+'"}'
        ).encode())
        delivery = confirm(store, 'gold', ref, read_catalog(store, 'gold'))
        self.assertEqual(stamp(delivery[1]['rows'][0]['published_at']), stamp(PUBLISHED_AT))
        self.assertEqual(confirm(store, 'gold', ref, read_catalog(store, 'gold')), delivery)
        store.when = datetime(2026,12,10,11,30,tzinfo=timezone.utc)
        next_report, _ = prepare(store, 'gold', {}, {}, store.when)
        self.assertEqual((next_report['pending']['n'], next_report['confirmed_observations']), (1,1))
        self.assertEqual(store.objects[STAGED+ref], stage)
        self.assertIn(delivery[0], get_document(store, 'gold', INDEX)['batches'])

    def test_empty_shortlist_retains_coverage_without_a_virtual_bet(self):
        empty = report()
        empty[DAY]['proposals'] = []
        store = ShadowStore()
        projection, _ = prepare(store, 'gold', {}, empty, stamp(PUBLISHED_AT))
        self.assertEqual((projection['observations'], projection['proposals']), (1,0))
        self.assertEqual(projection['exclusions'], {'Giornata senza fotografia utile': 1})

    def test_verified_result_refresh_links_without_rewriting_prematch(self):
        import json
        store = ShadowStore()
        _, ref = prepare(store, 'gold', {}, report(), stamp(PUBLISHED_AT))
        store.put_object(Bucket='gold', Key='arab_quote_model_research.json', Body=json.dumps({
            '_gold_shadow_receipt': ref,
        }).encode())
        key, _ = confirm(store, 'gold', ref, read_catalog(store, 'gold'))
        original = store.objects[key]

        def proof(fixture_source):
            payload = json.dumps(fixture_source).encode()
            checksum = sha(payload)
            store.put_object(Bucket='gold', Key='state/objects/'+checksum, Body=payload)
            return {f'auditarchive/prematch_{DAY}_v7.json': {'sha256': checksum, 'bytes': len(payload)}}

        complete = proof(source())
        paid, _ = prepare(store, 'gold', complete, {}, stamp(AFTER))
        self.assertEqual((paid['pending']['n'], paid['closed']['won'], paid['clv']['n']), (0,1,1))
        conflicting = source()
        conflicting['fixtures']['game']['kickoff_conflict'] = True
        corrected, _ = prepare(store, 'gold', proof(conflicting), {}, stamp(AFTER))
        self.assertEqual((corrected['pending']['n'], corrected['closed']['n']), (1,0))
        self.assertEqual(store.objects[key], original)
        self.assertEqual(len([k for k in store.objects if '/results/' in k]), 2)
