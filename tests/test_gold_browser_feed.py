import sys, unittest, json, gzip, hashlib
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'src'))
from gold_browser_feed import project

class GoldBrowserFeed(unittest.TestCase):
    def test_exact_forecasts_and_lazy_history_without_mutating_input(self):
        matches=[{'fixture':{'fixture_id':i,'kickoff':'2026-11-07T19:00:00Z'},'multimarket':{'captured_at':'2026-11-07T09:00:00Z','probability':i/13,'evidence':['日本','città']}} for i in range(25)]
        yesterday=[{'fixture':{'fixture_id':100+i,'kickoff':'2026-11-06T19:00:00Z'},'multimarket':{'captured_at':'2026-11-06T09:00:00Z'}} for i in range(3)]
        source={'date':'2026-11-07','matches':matches,'previous_day':{'date':'2026-11-06','history_version':'gold-history-v1','matches':yesterday}}
        before=json.dumps(source);parts={};result=project(source,lambda key,data:parts.__setitem__(key,data),500)
        self.assertEqual(json.dumps(source),before)
        self.assertEqual(result['matches'],[])
        def unpack(index):
            rows=[]
            for p in index['pages']:
                raw=gzip.decompress(parts['_audit_parts/'+p['sha256']+'.json.gz'])
                self.assertEqual(hashlib.sha256(raw).hexdigest(),p['sha256']);self.assertEqual(len(raw),p['bytes'])
                page=json.loads(raw);self.assertEqual(len(page),p['count']);rows.extend(page)
            self.assertEqual(len(rows),index['match_count']);return rows
        self.assertEqual(unpack(result),matches)
        self.assertEqual(unpack(result['previous_day']),yesterday)
        self.assertGreater(len(result['pages']),1)
    def test_daily_projection_deduplicates_by_actual_kickoff_and_latest_prematch(self):
        old={'fixture':{'fixture_id':7,'kickoff':'2026-11-07T19:00:00Z'},
             'multimarket':{'captured_at':'2026-11-06T18:00:00Z','odd':2.1}}
        latest={'fixture':{'fixture_id':7,'kickoff':'2026-11-07T19:00:00Z'},
                'multimarket':{'captured_at':'2026-11-07T17:00:00Z','odd':2.3}}
        wrong_day={'fixture':{'fixture_id':8,'kickoff':'2026-11-08T00:30:00Z'},
                   'multimarket':{'captured_at':'2026-11-07T12:00:00Z'}}
        parts={}
        index=project({'date':'2026-11-07','matches':[old,latest,wrong_day]},parts.__setitem__)
        page=index['pages'][0]
        rows=json.loads(gzip.decompress(parts['_audit_parts/'+page['sha256']+'.json.gz']))
        self.assertEqual([row['fixture']['fixture_id'] for row in rows],[7])
        self.assertEqual(rows[0]['multimarket']['odd'],2.3)
    def test_empty_and_non_day_payload(self):
        self.assertEqual(project({'summary':{}},lambda *_:self.fail('upload')),{'summary':{}})
        self.assertEqual(project({'matches':[]},lambda *_:self.fail('upload'))['match_count'],0)

    def test_orphaned_inactive_fixtures_follow_active_and_archived_analyses(self):
        postponed = {'fixture': {'fixture_id': 1, 'status_short': 'PST'},
                     'multimarket': {'status': 'no_prematch_snapshot', 'matrix': {'rows': []}}}
        active = {'fixture': {'fixture_id': 2, 'status_short': 'NS'}}
        saved = {'fixture': {'fixture_id': 3, 'status_short': 'ABD'},
                 'multimarket': {'matrix': {'v7': {'status': 'published'}}}}
        cancelled = {'fixture': {'fixture_id': 4, 'status_short': 'CANC'}}
        matches = [postponed, active, saved, cancelled]
        pages = {}
        index = project({'matches': matches}, pages.__setitem__)
        page, = index['pages']
        published = json.loads(gzip.decompress(pages['_audit_parts/'+page['sha256']+'.json.gz']))
        self.assertEqual(published, [active, saved, postponed, cancelled])
        self.assertEqual(matches[0], postponed)

    def test_catalog_publication_preserves_social_feeds_and_rejects_changed_sources(self):
        import io
        from gold_browser_feed import publish_catalog, encoded
        class S3:
            def __init__(self):
                self.files={'arab_quote_model_research.json':encoded({'summary':{'existing':True}}), 'arab_quote_prediction_audit.json':encoded({'summary':{'wins':4},'records':[1,2]})}
                self.files.update({f'arab_quote_day{i}.json':encoded({'date':'2026-11-07','matches':[{'fixture':{'id':i}}]}) for i in range(1,6)})
                self.changed=False
            def get_object(self, **kw):
                b=self.files[kw['Key']];return {'Body':io.BytesIO(b),'ETag':hashlib.sha256(b).hexdigest()}
            def head_object(self, **kw):
                return {'ETag':'changed' if self.changed else hashlib.sha256(self.files[kw['Key']]).hexdigest()}
            def put_object(self, **kw):self.files[kw['Key']]=kw['Body']
        s=S3();original=dict(s.files);publish_catalog(s,'test')
        for key in original:
            if key!='arab_quote_model_research.json':self.assertEqual(s.files[key],original[key])
        catalog=json.loads(s.files['arab_quote_model_research.json']);self.assertTrue(catalog['summary']['existing']);self.assertEqual(len(catalog['_gold_browser_days']),3)
        s.changed=True;before=s.files['arab_quote_model_research.json']
        with self.assertRaisesRegex(ValueError,'changed'):publish_catalog(s,'test')
        self.assertEqual(s.files['arab_quote_model_research.json'],before)
