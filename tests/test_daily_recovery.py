import copy
from datetime import date, datetime, timedelta
from io import BytesIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'src'), str(ROOT/'auditor')]
from audit_official_scores import LOOKBACK_DAYS
from audit_storage import read_store, write_store
from gold_storage import collect, previous_manifest, sha, write_manifest
from recover_daily import FORECASTS, checkpoint_sources, install, next_recovery_day, prepare, report_path, source_set
from test_daily_audit import record
from test_gold_storage import Fake
from current_audit import archive, fetch_results, settle_day
from audit_journal import ingest
from nightly_auditor import PROGRESS

DAY = date(2026, 10, 30)
NOW = datetime.fromisoformat('2026-10-31T08:00:00+01:00')
JOURNAL = 'data/arab_quote_scan_journal_20261030T130000000000_forecasts.json'
LATER = 'data/arab_quote_scan_journal_20261031T060000000000_forecasts.json'


def sources(storage, root, *, with_pending=False):
    model = 'lateral-matrix-v5.0'
    r = record('2026-10-30T09:00:00+01:00')
    r['fixture'].update(kickoff='2026-10-30T17:00:00+01:00', match='Casa - Ospite')
    r['model_version'] = r['multimarket']['model_id'] = model
    r['multimarket']['markets'][0]['published_selection'] = True
    scores = r.pop('settlement')['result']
    forecasts = {model+'::1': r}
    if with_pending:
        pending = copy.deepcopy(r)
        pending['fixture'].update(fixture_id='2', match='Casa B - Ospite B')
        forecasts[model+'::2'] = pending
    write_store(root / FORECASTS, {'fixtures':{}, 'multimarket_evaluations':forecasts}, chunk_bytes=120)
    latest = copy.deepcopy(r)
    latest['captured_at'] = '2026-10-30T14:00:00+01:00'
    latest['multimarket']['markets'][0]['odd'] = 2.75
    update = {model+'::1::'+latest['captured_at']: latest}
    write_store(root / JOURNAL, {'journal_type':'forecasts','updated_at':latest['captured_at'],'analysis_updates':update})
    index = {}
    for path, raw in collect(root).items():
        digest = sha(raw)
        storage.put_object(Bucket='test', Key='state/objects/'+digest, Body=raw)
        index[path] = {'sha256':digest,'bytes':len(raw)}
    write_manifest(storage,'test',index)
    return {'days':[{'matches':[{'fixture':{'fixture_id':'1','result':scores}}]}]}


class DailyRecoveryTests(unittest.TestCase):
    def priority_freeze(self, storage, root):
        from audit_ledger import AuditLedger, entries
        from gold_storage import publish
        official = sources(storage, root)
        index = previous_manifest(storage, 'test')
        dated = f'auditordata/prematch_{DAY}.json'
        with AuditLedger() as ledger:
            ledger.metadata.update(schema_version=1, audit_date=str(DAY),
                priority_journals={'version':1, 'sha256':{JOURNAL:index[JOURNAL]['sha256']}})
            for name in (FORECASTS, JOURNAL):
                for collection,key,row in entries(root/name):
                    if collection and key is not None:
                        ledger.put(collection,key,row)
            ledger.write(root/dated)
        publish(storage,'test',root,checkpoint_only=True,selected_paths=[dated])
        return official

    def test_saved_priority_freeze_avoids_global_replay_and_survives_unrelated_master_updates(self):
        import gzip
        from audit_ledger import AuditLedger
        storage=Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, \
                patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            root=Path(seed);official=self.priority_freeze(storage,root)
            dated=f'auditordata/prematch_{DAY}.json'
            frozen=previous_manifest(storage,'test')[dated]
            with patch('recover_daily.entries',side_effect=AssertionError('Journal replay forbidden')), \
                    patch('recover_daily.ForecastHistory',side_effect=AssertionError('No history rebuild')), \
                    patch('recover_daily.AuditLedger',wraps=AuditLedger) as load:
                digest=prepare(storage,'test',Path(work),DAY,NOW,lambda *_:official,existing_forecasts=True)
            self.assertEqual(sum(str(call.args[0]).endswith(dated) for call in load.call_args_list),1)
            staged=json.loads(gzip.decompress(storage.objects['audit-recovery/'+digest+'.json.gz']))
            self.assertEqual(staged['source_mode'],'frozen_day')
            self.assertNotIn(FORECASTS,staged['sources'])
            self.assertEqual(staged['sources'][JOURNAL],previous_manifest(storage,'test')[JOURNAL]['sha256'])
            index=previous_manifest(storage,'test')
            # Today's master can advance while yesterday's evidence is unchanged.
            write_manifest(storage,'test',{**index,FORECASTS:{'sha256':'f'*64,'bytes':10}})
            install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertEqual(previous_manifest(storage,'test')[dated],frozen)
            self.assertEqual(previous_manifest(storage,'test')[FORECASTS],{'sha256':'f'*64,'bytes':10})

    def test_priority_recovery_still_rejects_a_changed_journal_before_publication(self):
        storage=Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, \
                patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            official=self.priority_freeze(storage,Path(seed))
            digest=prepare(storage,'test',Path(work),DAY,NOW,lambda *_:official,existing_forecasts=True)
            index=previous_manifest(storage,'test')
            write_manifest(storage,'test',{**index,JOURNAL:{'sha256':'0'*64,'bytes':12}})
            pointer=storage.objects['state/current.json']
            with self.assertRaisesRegex(ValueError,'sources changed'):
                install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertEqual(storage.objects['state/current.json'],pointer)

    def test_priority_recovery_rejects_a_changed_processed_journal_before_result_calls(self):
        storage=Fake();fetch=Mock()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work:
            self.priority_freeze(storage,Path(seed))
            index=previous_manifest(storage,'test')
            write_manifest(storage,'test',{**index,JOURNAL:{'sha256':'0'*64,'bytes':12}})
            with self.assertRaisesRegex(ValueError,'Previously frozen priority journal changed'):
                prepare(storage,'test',Path(work),DAY,NOW,fetch,existing_forecasts=True)
            fetch.assert_not_called()

    def test_new_journal_extends_an_incomplete_freeze_without_replaying_the_master(self):
        import gzip
        from gold_storage import publish
        storage=Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, \
                patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            root=Path(seed);official=self.priority_freeze(storage,root)
            new=JOURNAL.replace('T130000','T150000')
            addition = read_store(root/JOURNAL)
            row = next(iter(addition['analysis_updates'].values()))
            row['captured_at'] = f'{DAY}T16:00:00+01:00'
            row['multimarket']['markets'][0]['odd'] = 3.15
            key = row['model_version']+'::1::'+row['captured_at']
            addition['analysis_updates'] = {key: row}
            write_store(root/new, addition)
            publish(storage,'test',root,checkpoint_only=True,selected_paths=[new])
            read_sources = []
            from recover_daily import entries as source_entries

            def counted(path, **kwargs):
                read_sources.append(Path(path).name)
                yield from source_entries(path, **kwargs)

            with patch('recover_daily.entries', side_effect=counted):
                digest=prepare(storage,'test',Path(work),DAY,NOW,lambda *_:official,existing_forecasts=True)
            staged=json.loads(gzip.decompress(storage.objects['audit-recovery/'+digest+'.json.gz']))
            self.assertEqual(staged.get('source_mode'),'frozen_day')
            self.assertIn(new,staged['sources'])
            self.assertNotIn(FORECASTS,staged['sources'])
            self.assertEqual(read_sources, [Path(new).name])
            report = install(storage, 'test', Path(dest), DAY, digest, NOW)
            self.assertEqual(report['all_results'][0]['odd'], 3.15)
            frozen = read_store(Path(dest)/f'auditordata/prematch_{DAY}.json')
            self.assertIn(key, frozen['analysis_updates'])
            self.assertIn(new, frozen['priority_journals']['sha256'])

    def test_missing_yesterday_freeze_is_built_from_priority_journals(self):
        import gzip
        storage = Fake()
        with (TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest,
              patch.dict(os.environ, {'API_SPORTS_KEY': 'test'})):
            official = sources(storage, Path(seed))
            index = previous_manifest(storage, 'test')
            # A large legacy master is irrelevant to the current nightly source set.
            inaccessible = {'sha256': 'f'*64, 'bytes': 999999999}
            write_manifest(storage, 'test', {**index, FORECASTS: inaccessible})
            digest = prepare(storage, 'test', Path(work), DAY, NOW, lambda *_: official,
                             existing_forecasts=True)
            staged = json.loads(gzip.decompress(storage.objects['audit-recovery/'+digest+'.json.gz']))
            self.assertEqual(staged['source_mode'], 'frozen_day')
            self.assertEqual(set(staged['sources']), {JOURNAL})
            public = install(storage, 'test', Path(dest), DAY, digest, NOW)
            self.assertTrue(public['available'])
            self.assertEqual(public['all_results'][0]['odd'], 2.75)
            self.assertEqual(previous_manifest(storage, 'test')[FORECASTS], inaccessible)

    def test_legacy_yesterday_freeze_uses_current_journals_and_keeps_original_forecasts(self):
        from gold_storage import publish
        storage = Fake()
        with (TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest,
              patch.dict(os.environ, {'API_SPORTS_KEY': 'test'})):
            root = Path(seed)
            official = sources(storage, root)
            original = read_store(root/FORECASTS)
            dated = f'auditordata/prematch_{DAY}.json'
            write_store(root/dated, {**original, 'audit_date': str(DAY)})
            publish(storage, 'test', root, checkpoint_only=True, selected_paths=[dated])
            index = previous_manifest(storage, 'test')
            inaccessible = {'sha256': 'e'*64, 'bytes': 999999999}
            write_manifest(storage, 'test', {**index, FORECASTS: inaccessible})
            digest = prepare(storage, 'test', Path(work), DAY, NOW, lambda *_: official,
                             existing_forecasts=True)
            public = install(storage, 'test', Path(dest), DAY, digest, NOW)
            frozen = read_store(Path(dest)/dated)
            self.assertEqual(frozen['multimarket_evaluations'], original['multimarket_evaluations'])
            self.assertIn('priority_journals', frozen)
            self.assertEqual(public['all_results'][0]['odd'], 2.75)
            self.assertEqual(previous_manifest(storage, 'test')[FORECASTS], inaccessible)

    def test_priority_recovery_rejects_a_concurrent_frozen_day_update(self):
        storage=Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, \
                patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            official=self.priority_freeze(storage,Path(seed))
            digest=prepare(storage,'test',Path(work),DAY,NOW,lambda *_:official,existing_forecasts=True)
            dated=f'auditordata/prematch_{DAY}.json'
            index=previous_manifest(storage,'test')
            write_manifest(storage,'test',{**index,dated:{'sha256':'1'*64,'bytes':12}})
            pointer=storage.objects['state/current.json']
            with self.assertRaisesRegex(ValueError,'sources changed'):
                install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertEqual(storage.objects['state/current.json'],pointer)

    def test_prepare_uses_the_same_closed_day_window_as_the_planner(self):
        now = datetime.fromisoformat('2026-12-02T04:05:00+01:00')
        for age in (18, LOOKBACK_DAYS):
            day = now.date() - timedelta(days=age)
            with self.subTest(day=day), TemporaryDirectory() as work:
                with patch('recover_daily.previous_manifest', side_effect=LookupError('manifest read')) as read:
                    with self.assertRaisesRegex(LookupError, 'manifest read'):
                        prepare(None, 'test', Path(work), day, now)
                    read.assert_called_once()
        for age in (-1, 0, LOOKBACK_DAYS + 1):
            with self.subTest(age=age), patch('recover_daily.previous_manifest') as read:
                with self.assertRaisesRegex(ValueError, 'closed Rome date'):
                    prepare(None, 'test', None, now.date() - timedelta(days=age), now)
                read.assert_not_called()

    def test_delayed_scheduled_recovery_defers_during_the_rome_night(self):
        with patch('recover_daily.previous_manifest') as read:
            for observed in ('2026-12-10T23:09:00+00:00', '2026-12-11T04:29:59+00:00',
                             '2026-07-10T22:09:00+00:00'):
                with self.subTest(observed=observed):
                    self.assertIsNone(next_recovery_day(None, 'test', None, datetime.fromisoformat(observed)))
            read.assert_not_called()

    def test_scheduled_recovery_resumes_at_the_end_of_the_rome_night(self):
        storage = Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work:
            sources(storage, Path(seed))
            daytime = NOW.replace(hour=5, minute=30)
            self.assertEqual(next_recovery_day(storage, 'test', Path(work), daytime), DAY)

    def test_verified_empty_day_with_prospective_receipt_is_not_reselected(self):
        from audit_daily_evidence import evidence_paths, receipt_path
        storage = Fake()
        day = date(2026, 12, 25)
        now = datetime.fromisoformat('2026-12-26T08:00:00+01:00')
        paths = evidence_paths(day) | {f'auditarchive/prematch_{day}_prospective.jsonl'}
        receipt = {'version': 1, 'date': str(day),
                   'checked_at': '2026-12-26T04:00:00+01:00', 'fixtures': {},
                   'pending_fixtures': 0,
                   'sha256': {path: format(i + 1, '064x') for i, path in enumerate(sorted(paths))}}
        with TemporaryDirectory() as seed, TemporaryDirectory() as work:
            root = Path(seed)
            write_store(root / receipt_path(day), receipt)
            index = {}
            for path, raw in collect(root).items():
                digest = sha(raw)
                storage.put_object(Bucket='test', Key='state/objects/' + digest, Body=raw)
                index[path] = {'sha256': digest, 'bytes': len(raw)}
            index.update({path: {'sha256': digest, 'bytes': 0}
                          for path, digest in receipt['sha256'].items()})
            write_manifest(storage, 'test', index)
            self.assertIsNone(next_recovery_day(storage, 'test', Path(work), now))

    def test_verified_empty_day_closes_without_invented_results(self):
        import hashlib
        from audit_daily_evidence import evidence_paths, receipt_path
        from audit_ledger import AuditLedger
        from auditor_history_chunks import seal_day
        storage = Fake()
        day = date(2026, 12, 25)
        now = datetime.fromisoformat('2026-12-26T08:00:00+01:00')
        with (TemporaryDirectory() as seed, TemporaryDirectory() as work,
              TemporaryDirectory() as dest, patch.dict(os.environ, {'API_SPORTS_KEY': 'test'})):
            root = Path(seed)
            dated = f'auditordata/prematch_{day}.json'
            with AuditLedger() as ledger:
                ledger.metadata.update(schema_version=1, audit_date=str(day))
                ledger.write(root / dated)
            results = f'auditarchive/prematch_{day}_results.json'
            with AuditLedger() as ledger:
                ledger.metadata.update(schema_version=1, result_attempts={})
                ledger.write(root / results)
            prospective = f'auditarchive/prematch_{day}_prospective.jsonl'
            (root / prospective).parent.mkdir(parents=True, exist_ok=True)
            (root / prospective).write_bytes(b'')
            write_store(root / report_path(day), {
                'audit_date': str(day),
                'prospective_export': {'path': prospective,
                                       'sha256': hashlib.sha256(b'').hexdigest()},
                'score_coverage': {'observed_fixtures': 0, 'pending_fixtures': 0,
                                   'confirmed_finals': 0, 'void_fixtures': 0,
                                   'excluded_after_two_attempts': 0}})
            (root / f'auditarchive/prematch_{day}_daily.md').write_text('No matches.\n')
            write_store(root / f'auditarchive/prematch_{day}_v7.json',
                        {'date': str(day), 'fixtures': {}, 'counts': {},
                         'rejected_forecasts': 0, 'incomplete_fixtures': 0,
                         'samples': []})
            paths = evidence_paths(day) | {prospective}
            receipt = {'version': 1, 'date': str(day),
                       'checked_at': '2026-12-26T04:00:00+01:00', 'fixtures': {},
                       'pending_fixtures': 0,
                       'sha256': {path: hashlib.sha256((root / path).read_bytes()).hexdigest()
                                  for path in sorted(paths)}}
            write_store(root / receipt_path(day), receipt)
            index = {}
            for path, raw in collect(root).items():
                digest = sha(raw)
                storage.put_object(Bucket='test', Key='state/objects/' + digest, Body=raw)
                index[path] = {'sha256': digest, 'bytes': len(raw)}
            write_manifest(storage, 'test', index)
            fetch = Mock(side_effect=AssertionError('No provider call for an empty day'))

            def legacy(root, day, now, queried):
                write_store(root / f'auditarchive/prematch_{day}_calibration.json', {})
                seal_day(root, day, now, False, queried)
                return 'complete', None

            with patch('recover_daily.recover_legacy', side_effect=legacy):
                digest = prepare(storage, 'test', Path(work), day, now, fetch,
                                 refresh=True, existing_forecasts=True)
            self.assertNotEqual(digest, 'existing')
            fetch.assert_not_called()
            report = install(storage, 'test', Path(dest), day, digest, now)
            self.assertFalse(report['available'])
            self.assertEqual(report['daily']['settled'], 0)
            after = previous_manifest(storage, 'test')
            self.assertIn(f'auditarchive/prematch_{day}_calibration.json', after)
            self.assertIn(f'auditarchive/prematch_{day}_checkpoint.json', after)
            daily = read_store(Path(dest) / report_path(day))
            self.assertEqual(daily['score_coverage']['observed_fixtures'], 0)

    def test_legacy_journal_does_not_block_verified_empty_day(self):
        from unittest.mock import MagicMock
        from audit_daily_evidence import receipt_path
        from recover_daily import verified_empty_day
        day = date(2026, 12, 25)
        receipt = {'fixtures': {}, 'pending_fixtures': 0, 'sha256': {}}
        ledger = MagicMock()
        ledger.__enter__.return_value.metadata = {'audit_date': str(day)}
        ledger.__enter__.return_value.records.return_value = []
        daily = {'audit_date': str(day),
                 'score_coverage': {'observed_fixtures': 0, 'pending_fixtures': 0}}
        index = {receipt_path(day): {'sha256': 'a' * 64, 'bytes': 1},
                 'data/arab_quote_scan_journal_20251220T120000000000_forecasts.json':
                     {'sha256': 'b' * 64, 'bytes': 1}}
        with (patch('recover_daily.restore_subset'),
              patch('recover_daily.read_receipt', return_value=receipt),
              patch('recover_daily.receipt_matches_index', return_value=True),
              patch('recover_daily.verified_evidence', return_value=object()),
              patch('recover_daily.read_store', return_value=daily),
              patch('recover_daily.AuditLedger', return_value=ledger)):
            self.assertTrue(verified_empty_day(Mock(), 'test', Path('/tmp'), index, day))
            dated = dict(index)
            dated['data/arab_quote_scan_dated_20261224T120000000000_20261225_forecasts.json'] = {
                'sha256': 'c' * 64, 'bytes': 1}
            self.assertFalse(verified_empty_day(Mock(), 'test', Path('/tmp'), dated, day))

    def test_empty_day_without_verified_receipt_still_fails(self):
        from audit_ledger import AuditLedger
        storage = Fake()
        day = date(2026, 12, 25)
        now = datetime.fromisoformat('2026-12-26T08:00:00+01:00')
        with TemporaryDirectory() as seed, TemporaryDirectory() as work:
            root = Path(seed)
            dated = f'auditordata/prematch_{day}.json'
            with AuditLedger() as ledger:
                ledger.metadata.update(schema_version=1, audit_date=str(day))
                ledger.write(root / dated)
            index = {}
            for path, raw in collect(root).items():
                digest = sha(raw)
                storage.put_object(Bucket='test', Key='state/objects/' + digest, Body=raw)
                index[path] = {'sha256': digest, 'bytes': len(raw)}
            write_manifest(storage, 'test', index)
            with self.assertRaisesRegex(ValueError, 'No eligible frozen observations'):
                prepare(storage, 'test', Path(work), day, now, Mock(),
                        refresh=True, existing_forecasts=True)

    def test_discontinued_dates_are_rejected_before_storage_or_provider_access(self):
        now = datetime.fromisoformat('2026-11-13T08:00:00+01:00')
        storage, fetcher = Mock(), Mock()
        for day in (date(2026, 11, 7), date(2026, 11, 8)):
            with self.assertRaisesRegex(ValueError, 'recovery has been discontinued'):
                prepare(storage, 'test', None, day, now, fetcher)
            with self.assertRaisesRegex(ValueError, 'recovery has been discontinued'):
                install(storage, 'test', None, day, 'existing', now)
        self.assertEqual(storage.mock_calls, [])
        fetcher.assert_not_called()

    def test_refresh_uses_existing_closed_day_and_rechecks_the_certificate(self):
        from audit_daily_evidence import receipt_path
        storage = Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            root = Path(seed)
            official = sources(storage, root)
            original = prepare(storage, 'test', Path(work), DAY, NOW, lambda *args: official)
            install(storage, 'test', Path(dest), DAY, original, NOW)
            index = previous_manifest(storage, 'test')
            self.assertIn(receipt_path(DAY), checkpoint_sources(index, DAY))
            correction = copy.deepcopy(official)
            result = correction['days'][0]['matches'][0]['fixture']['result']
            result.update(home_ht=0, away_ht=0, home_ft=0, away_ft=0)
            fetch = Mock(return_value=correction)
            with TemporaryDirectory() as refresh:
                digest = prepare(storage, 'test', Path(refresh), DAY, NOW, fetch,
                                 refresh=True, recheck_results=True, existing_forecasts=True)
            fetch.assert_called_once_with(str(DAY), 'test')
            dated = f'auditordata/prematch_{DAY}.json'
            public = install(storage, 'test', Path(dest), DAY, digest, NOW)
            self.assertEqual(public['daily']['losses'], 1)
            self.assertEqual(previous_manifest(storage, 'test')[dated], index[dated])

    def test_recovery_can_publish_a_verified_pending_receipt_after_midnight(self):
        from auditor_history_chunks import receipt_path, reusable

        storage = Fake()
        prepared_at = datetime.fromisoformat('2026-10-31T23:50:00+01:00')
        published_at = datetime.fromisoformat('2026-11-01T00:10:00+01:00')
        with (TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest,
              patch.dict(os.environ, {'API_SPORTS_KEY': 'test'})):
            official = sources(storage, Path(seed), with_pending=True)
            digest = prepare(storage, 'test', Path(work), DAY, prepared_at, lambda *args: official)
            self.assertTrue(read_store(receipt_path(work, DAY))['pending'])
            self.assertFalse(reusable(work, DAY, published_at))
            install(storage, 'test', Path(dest), DAY, digest, published_at)
            receipt = read_store(receipt_path(dest, DAY))
            self.assertTrue(receipt['pending'])
            self.assertIn(report_path(DAY), previous_manifest(storage, 'test'))

    def test_delayed_fixtures_recovered_by_id_without_regressing_completed_rows(self):
        def row(fid, status, ft=None):
            return {'fixture': {'id': fid, 'status': {'short': status}},
                    'score': {'halftime': {'home': 0, 'away': 0}, 'fulltime': ft}}

        ft = {'home': 1, 'away': 0}
        responses = [[row(1, 'FT', ft), row(2, 'NS')], [row(2, 'FT', ft), row(3, 'FT', ft), row(4, 'FT', ft)]]
        requests = []
        def provider(request, timeout):
            requests.append(parse_qs(urlparse(request.full_url).query))
            response = BytesIO(json.dumps({'response': responses.pop(0)}).encode())
            response.headers = {'x-ratelimit-requests-limit': '75000', 'x-ratelimit-requests-remaining': '10000',
                                'x-ratelimit-remaining': '20'}
            return response
        with patch('current_audit.urlopen', provider), \
                patch('current_audit.time.monotonic', side_effect=[100.0, 100.0625, 100.25]), \
                patch('current_audit.time.sleep') as sleep:
            output = fetch_results('2026-10-30', 'test', (1, 2, 3))
        sleep.assert_called_once_with(0.1875)
        self.assertEqual(requests[1]['ids'], ['2-3'])
        self.assertEqual(requests[1]['timezone'], ['Europe/Rome'])
        results = {r['fixture']['fixture_id']: r['fixture']['result'] for r in output['days'][0]['matches']}
        self.assertEqual(set(results), {'1', '2', '3'})
        self.assertTrue(all(r['status'] == 'FT' and r['home_ft'] == 1 for r in results.values()))

    def test_policy_journals_recover_the_last_published_analysis_and_keep_original_sources(self):
        storage=Fake()
        policy='data/arab_quote_scan_journal_20261030T150000000000_policies.json'
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            root=Path(seed);official=sources(storage,root)
            latest=copy.deepcopy(read_store(root/JOURNAL)['analysis_updates'])
            previous=next(iter(latest.values()))
            previous['captured_at']='2026-10-30T16:00:00+01:00'
            previous['multimarket']['markets'][0]['odd']=3.15
            write_store(root/policy,{'schema_version':1,'journal_type':'policies',
                'gold':{'fixtures':{}},'platinum':{'fixtures':{}},
                'analysis_updates':{'lateral-matrix-v5.0::1::'+previous['captured_at']:previous}})
            index=previous_manifest(storage,'test')
            for path,raw in collect(root).items():
                digest=sha(raw);storage.put_object(Bucket='test',Key='state/objects/'+digest,Body=raw)
                index[path]={'sha256':digest,'bytes':len(raw)}
            write_manifest(storage,'test',index)
            original=source_set(index,DAY)
            self.assertIn(policy,original)
            digest=prepare(storage,'test',Path(work),DAY,NOW,lambda *a:official)
            result=install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertEqual(result['all_results'][0]['odd'],3.15)
            self.assertEqual(result['all_results'][0]['captured_at'],previous['captured_at'])
            after=previous_manifest(storage,'test')
            self.assertEqual({p:after[p] for p in index},index)

    def test_missing_day_is_recovered_from_immutable_prematch_journal_with_one_call(self):
        storage = Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            fetch = Mock(return_value=sources(storage, Path(seed)))
            before = previous_manifest(storage,'test')
            digest = prepare(storage,'test',Path(work),DAY,NOW,fetch)
            fetch.assert_called_once_with('2026-10-30', 'test')
            self.assertEqual(previous_manifest(storage,'test'),before)
            # A newer Saturday scan can commit while offline preparation is running.
            new_scan = {LATER:{'sha256':'a'*64,'bytes':2},PROGRESS:{'sha256':'b'*64,'bytes':3}}
            write_manifest(storage, 'test', {**before, **new_scan})
            public = install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertTrue(public['available'])
            self.assertEqual(public['daily']['wins'],1)
            self.assertEqual(public['all_results'][0]['odd'],2.75)
            self.assertEqual(public['all_results'][0]['captured_at'],'2026-10-30T14:00:00+01:00')
            after = previous_manifest(storage,'test')
            self.assertEqual({p:after[p] for p in new_scan}, new_scan)
            self.assertEqual({p:after[p] for p in before}, before)
            for suffix in ('results.json','calibration.json','checkpoint.json'):
                self.assertIn(f'auditarchive/prematch_{DAY}_{suffix}',after)
            self.assertIn(report_path(DAY), after)
            self.assertEqual(prepare(storage,'test',Path(work),DAY,NOW,fetch),'existing')
            with TemporaryDirectory() as retry:
                self.assertEqual(install(storage,'test',Path(retry),DAY,'existing',NOW), public)
            self.assertEqual(fetch.call_count,1)
            refreshed = prepare(storage, 'test', Path(work), DAY, NOW, fetch, refresh=True)
            self.assertNotEqual(refreshed, 'existing')
            self.assertEqual(fetch.call_count, 1)  # Final official scores are reused, not invented or fetched again.
            install(storage, 'test', Path(dest), DAY, refreshed, NOW)

    def test_existing_report_missing_learning_chain_recovers_journal_without_rewriting_predictions(self):
        from audit_ledger import AuditLedger
        from daily_audit import fingerprint
        storage = Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, patch.dict(os.environ, {'API_SPORTS_KEY':'test'}):
            root = Path(seed)
            official = sources(storage, root)
            # Archive before journal ingestion, reproducing the November 5 gap.
            archive(root, NOW)
            settle_day(root, DAY, NOW, lambda *args: official)
            dated = f'auditordata/prematch_{DAY}.json'
            with AuditLedger(root/dated) as ledger:
                original = {(c,k): fingerprint(r) for c,k,r in ledger.records()}
            index = previous_manifest(storage, 'test')
            for path, raw in collect(root).items():
                if path.endswith(('_calibration.json', '_checkpoint.json')): continue
                digest = sha(raw)
                storage.put_object(Bucket='test', Key='state/objects/'+digest, Body=raw)
                index[path] = {'sha256': digest, 'bytes': len(raw)}
            write_manifest(storage, 'test', index)
            fetch = Mock(return_value=official)
            digest = prepare(storage, 'test', Path(work), DAY, NOW, fetch)
            self.assertNotEqual(digest, 'existing')
            install(storage, 'test', Path(dest), DAY, digest, NOW)
            with AuditLedger(Path(dest)/dated) as ledger:
                for (c,k), checksum in original.items():
                    self.assertEqual(fingerprint(ledger[c][k]), checksum)
                self.assertGreater(sum(1 for _ in ledger.records()), len(original))
            self.assertIn(f'auditarchive/prematch_{DAY}_calibration.json', previous_manifest(storage, 'test'))
            fetch.assert_called_once()

    def test_recovery_reproduces_the_normal_frozen_daily_report(self):
        storage = Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            normal = Path(seed)
            official = sources(storage,normal)
            # The legacy master fixture may contain only multimarket rows.
            fetch = lambda *args: official
            digest = prepare(storage,'test',Path(work),DAY,NOW,fetch)
            install(storage,'test',Path(dest),DAY,digest,NOW)
            ingest(normal)
            archive(normal, NOW)
            settle_day(normal, DAY, NOW, fetch)
            recovered = read_store(Path(dest)/report_path(DAY))
            ordinary = read_store(normal/report_path(DAY))
            # Recovery and normal ingestion retain different original labels and byte hashes.
            from auditor_history_chunks import digest as file_digest
            for folder, report in ((Path(dest), recovered), (normal, ordinary)):
                hashes = report['evidence_provenance'].pop('input_files')
                self.assertTrue(hashes)
                for path, checksum in hashes.items():
                    self.assertEqual(checksum, file_digest(folder/path))
            self.assertEqual(recovered, ordinary)

    def test_changed_source_or_corrupt_preparation_leaves_official_pointer_alone(self):
        storage = Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            fetch = Mock(return_value=sources(storage,Path(seed)))
            digest = prepare(storage,'test',Path(work),DAY,NOW,fetch)
            original = previous_manifest(storage,'test')
            write_manifest(storage,'test',{**original, JOURNAL:{'sha256':'0'*64,'bytes':12}})
            pointer = storage.objects['state/current.json']
            with self.assertRaisesRegex(ValueError,'sources changed'):
                install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertEqual(storage.objects['state/current.json'],pointer)
            storage.objects['audit-recovery/'+digest+'.json.gz'] = b'corrupt'
            with self.assertRaisesRegex(ValueError,'checksum'):
                install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertEqual(storage.objects['state/current.json'],pointer)

    def test_recovers_v7_and_results_when_legacy_is_partial(self):
        from recover_daily import recovery_status
        storage = Fake()
        with TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest, patch.dict(os.environ,{'API_SPORTS_KEY':'test'}):
            official = sources(storage, Path(seed))
            with patch('recover_daily.recover_legacy', return_value=('partial_v51_skip','deadline')):
                digest = prepare(storage,'test',Path(work),DAY,NOW,lambda *args:official)
            report = install(storage,'test',Path(dest),DAY,digest,NOW)
            self.assertTrue(report['available'])
            self.assertIn(f'auditarchive/prematch_{DAY}_v7.json',previous_manifest(storage,'test'))
            self.assertEqual(read_store(Path(dest)/recovery_status(DAY))['status'],'partial_v51_skip')

    def test_empty_official_results_keep_the_frozen_day_pending(self):
        from audit_daily_evidence import read_receipt
        storage = Fake()
        with (TemporaryDirectory() as seed, TemporaryDirectory() as work, TemporaryDirectory() as dest,
              patch.dict(os.environ,{'API_SPORTS_KEY':'test'})):
            sources(storage,Path(seed))
            before = storage.objects['state/current.json']
            digest = prepare(storage,'test',Path(work),DAY,NOW,lambda *args: {'days':[]})
            self.assertEqual(storage.objects['state/current.json'],before)
            report = install(storage, 'test', Path(dest), DAY, digest, NOW)
            self.assertFalse(report['available'])
            self.assertEqual(report['daily']['settled'], 0)
            self.assertEqual(read_receipt(dest, DAY)['pending_fixtures'], 1)
