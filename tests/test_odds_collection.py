import sys, unittest, importlib.util
from pathlib import Path
from copy import deepcopy
from unittest.mock import Mock
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from odds_collection import OddsEnricher, merge_payload, coverage
NOW='2026-10-23T09:00:00+00:00'

def payload(book=1, values=None, updated='2026-10-23T08:00:00+00:00', fid=100):
    return {'collection':{'complete':True},'response':[{'fixture':{'id':fid,'date':'2026-10-23T19:00:00+00:00'},
            'update':updated,'bookmakers':[{'id':book,'name':f'Book {book}','bets':[{'id':5,'name':'Goals Over/Under',
            'values':values if values is not None else [{'value':'Over 2.5','odd':'1.8'},{'value':'Under 2.5','odd':'2.1'}]}]}]}]}

class MergeTests(unittest.TestCase):
    def test_adds_new_book_and_preserves_timestamp(self):
        a=payload();b=payload(2);result=merge_payload(a,b,100,NOW)
        self.assertEqual(coverage(result,100,NOW),{('over25_ft','1'),('over25_ft','2')})
        self.assertEqual(len(a['response'][0]['bookmakers']),1)
    def test_never_manufactures_complete_pair(self):
        a=payload(values=[{'value':'Over 2.5','odd':'1.8'}])
        b=payload(values=[{'value':'Under 2.5','odd':'2.1'}],updated='2026-10-23T08:30:00+00:00')
        self.assertEqual(coverage(merge_payload(a,b,100,NOW),100,NOW),set())
    def test_stable_quote_is_kept_and_expired_future_wrong_fixture_ignored(self):
        stable = payload(2, updated='2026-10-21T09:00:00+00:00')
        self.assertEqual(coverage(merge_payload(payload(),stable,100,NOW),100,NOW),
                         {('over25_ft','1'), ('over25_ft','2')})
        for b in (payload(2,updated='2026-10-18T08:59:00+00:00'),payload(2,updated='2026-10-23T10:00:00+00:00'),payload(2,fid=200)):
            self.assertEqual(coverage(merge_payload(payload(),b,100,NOW),100,NOW),{('over25_ft','1')})
    def test_older_quote_does_not_replace_newer(self):
        a=payload(updated='2026-10-23T08:30:00+00:00'); b=payload(values=[])
        self.assertEqual(coverage(merge_payload(a,b,100,NOW),100,NOW),{('over25_ft','1')})

class RecoveryTests(unittest.TestCase):
    def collector(self,response,quota=1000, state=None):
        client=Mock();client.request_count=0
        def get(path,params,**kwargs):
            client.request_count+=1
            if path=='status':return {'response':{'requests':{'current':quota,'limit_day':75000}}}
            return deepcopy(response)
        client.get.side_effect=get
        return OddsEnricher(client,state or {},now=NOW,max_calls=2,market_catalog=[
            {'id':903,'name':'Over/Under primo tempo'}, {'id':904,'name':'BTTS 1h'},
            {'id':905,'name':'Total Goals Asian FT'}, {'id':906,'name':'Over/Under 2h'}]),client
    def test_counts_real_recovery_and_caps_calls(self):
        c,client=self.collector(payload(2));result=c.enrich(payload(),100)
        self.assertEqual(c.stats['odds_targeted_books_recovered'],1)
        self.assertEqual(c.stats['odds_targeted_markets_recovered'],1)
        self.assertEqual(c.stats['odds_targeted_requests'],2)
        self.assertEqual(len(coverage(result,100,NOW)),2)
    def test_match_winner_queried_first_when_missing(self):
        candidate=payload()
        candidate['response'][0]['bookmakers'][0]['bets']=[{
            'id':1,'name':'Match Winner','values':[
                {'value':'Home','odd':'2.10'},
                {'value':'Draw','odd':'3.30'},
                {'value':'Away','odd':'3.80'}]}]
        c,client=self.collector(candidate)
        result=c.enrich(payload(),100)
        requested=[call.args[1] for call in client.get.call_args_list
                   if call.args and call.args[0]=='odds']
        self.assertTrue(requested)
        self.assertEqual(requested[0],{'fixture':100,'bet':1})
        self.assertIn(('1x2_ft','1'),coverage(result,100,NOW))

    def test_early_uncovered_fixture_bounds_result_and_goal_probes(self):
        candidate=payload(updated='2026-10-23T08:00:00+00:00')
        candidate['response'][0]['fixture']['date']='2026-10-25T09:00:00+00:00'
        candidate['response'][0]['bookmakers'][0]['bets']=[{
            'id':1,'name':'Match Winner','values':[
                {'value':'Home','odd':'2.10'},
                {'value':'Draw','odd':'3.30'},
                {'value':'Away','odd':'3.80'}]}]
        c,client=self.collector(candidate)
        c.register_fixture({'fixture_id':100,'kickoff':'2026-10-25T09:00:00+00:00'})
        empty={'collection':{'complete':True},'response':[]}
        result=c.enrich(empty,100)
        requested=[call.args[1] for call in client.get.call_args_list
                   if call.args and call.args[0]=='odds']
        self.assertEqual(requested,[{'fixture':100,'bet':1},{'fixture':100,'bet':5}])
        self.assertIn(('1x2_ft','1'),coverage(result,100,NOW))

    def test_unknown_or_low_quota_does_not_probe(self):
        c,client=self.collector(payload(2),quota=74900)
        c.enrich(payload(),100)
        self.assertEqual(c.calls,0)
        c,client=self.collector(payload(2));client.get.side_effect=lambda *a,**k:None
        c.enrich(payload(),100);self.assertEqual(c.calls,0)

    def test_five_day_fixture_can_recover_goals_even_when_1x2_is_unavailable(self):
        from datetime import datetime, timedelta
        start=(datetime.fromisoformat(NOW)+timedelta(hours=100)).isoformat()
        answer=payload()
        answer['response'][0]['fixture']['date']=start
        answer['response'][0]['bookmakers'][0]['bets']=[{'id':5,'name':'Goals Over/Under','values':[
            {'value':'Over 2.5','odd':'1.9'},{'value':'Under 2.5','odd':'1.9'}]}]
        requests=[]
        client=Mock();client.request_count=0
        def get(path,params,**kw):
            client.request_count+=1
            if path=='status':return {'response':{'requests':{'current':1000,'limit_day':75000}}}
            requests.append(params)
            return answer if params.get('bet')==5 else {'response':[]}
        client.get.side_effect=get
        c=OddsEnricher(client,{},NOW,max_calls=2,market_catalog=[{'id':8,'name':'Both Teams Score'}])
        c.register_fixture({'fixture_id':100,'kickoff':start})
        recovered=c.enrich({'collection':{'complete':True},'response':[]},100)
        self.assertEqual(requests,[{'fixture':100,'bet':1},{'fixture':100,'bet':5}])
        self.assertEqual(coverage(recovered,100,NOW),{('over25_ft','1')})
        self.assertNotIn(('1x2_ft','1'),coverage(recovered,100,NOW))
    def test_cooldown_persists_and_failed_requests_not_cached(self):
        c,client=self.collector({'response':[]});c.enrich(payload(),100)
        state=c.finish();self.assertEqual(len(state['queries']),2)
        c2,client2=self.collector(None,state=state);c2.enrich(payload(),100)
        self.assertGreaterEqual(c2.stats['odds_targeted_cooldown_skips'],2)
        self.assertEqual(len(c2.finish()['queries']),2)
    def test_incomplete_and_started_baseline_do_not_probe(self):
        for a in ({'collection':{'complete':False}}, {'response':[]},payload()):
            if a.get('response'):a['response'][0]['fixture']['date']='2026-10-23T08:00:00+00:00'
            c,client=self.collector(payload(2));self.assertEqual(c.enrich(a,100),a);client.get.assert_not_called()
    def test_partial_targeted_response_does_not_remove_complete_market(self):
        c,client=self.collector(payload(values=[],updated='2026-10-23T08:30:00+00:00'))
        r=c.enrich(payload(),100);self.assertEqual(coverage(r,100,NOW),{('over25_ft','1')})
    def test_retention_prunes_old_queries_and_cursors(self):
        c,client=self.collector(None,state={'queries':{'old:bet:5':'2026-09-01T00:00:00+00:00'},'cursors':{'old':9}})
        self.assertEqual(c.finish()['cursors'],{})

class CatalogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec=importlib.util.spec_from_file_location('deep_catalog_engine',Path(__file__).resolve().parents[1]/'src/3appdays.py')
        cls.e=importlib.util.module_from_spec(spec);sys.modules[spec.name]=cls.e;spec.loader.exec_module(cls.e)
    def test_refresh_filters_null_names_and_does_not_erase_on_error(self):
        from unittest.mock import patch
        e=self.e;client=Mock();client.get.return_value={'response':[{'id':1,'name':'Match Winner'},{'id':2,'name':None}]}
        with patch.object(e,'atomic_write_json') as write:
            self.assertEqual(len(e.fetch_bet_catalog(client)['bets']),1);write.assert_called_once()
        client.get.return_value=None
        with patch.object(e,'atomic_write_json') as write, patch.object(e,'read_json',return_value={'bets':[{'id':1}]}):
            self.assertEqual(e.fetch_bet_catalog(client)['bets'],[{'id':1}]);write.assert_not_called()

if __name__=='__main__':unittest.main()

class AdaptiveTests(unittest.TestCase):
    def test_only_same_fixture_query_is_cooled_down(self):
        client=Mock();client.request_count=0
        requests=[]
        def get(path,params,**kw):
            client.request_count += 1
            if path == 'status':return {'response':{'requests':{'current':1000,'limit_day':75000}}}
            requests.append(params)
            return {'response':[]}
        client.get.side_effect=get
        state={'route_health':{'bet':{'paused_at':NOW,'no_gain_streak':24},'bookmaker':{'paused_at':NOW,'no_gain_streak':24}},
               'queries':{'99:bet:5':NOW, '100:bet:1':NOW}, 'bookmakers':[{'id':2}]}
        c=OddsEnricher(client,state,now=NOW,market_catalog=[{'id':5,'name':'Goals Over/Under'}])
        c.enrich(payload(),100)
        self.assertEqual(requests,[{'fixture':100,'bet':5},{'fixture':100,'bet':6},{'fixture':100,'bet':34},{'fixture':100,'bet':50},{'fixture':100,'bet':336},{'fixture':100,'bet':72},{'fixture':100,'bookmaker':2}])
        self.assertEqual(c.stats['odds_targeted_cooldown_skips'],1)
        self.assertNotIn('route_health',c.state)

    def test_7500_plan_has_usable_supplemental_quota(self):
        client = Mock(request_count=0)
        client.get.return_value = {'response': {'requests': {'current': 0, 'limit_day': 7500}}}
        enricher = OddsEnricher(client, {}, now=NOW)
        self.assertTrue(enricher.allowed())
        self.assertEqual((enricher.reserve, enricher.max_seconds), (375, 900))
    def test_statistics_quota_check_ignores_collector_time_limit(self):
        client=Mock();client.request_count=0
        client.get.return_value={'response':{'requests':{'current':5000,'limit_day':75000}}}
        c=OddsEnricher(client,{},now=NOW,max_seconds=0)
        self.assertFalse(c.allowed())
        self.assertTrue(c.allowed(check_limits=False))

class MarketPreservationTests(unittest.TestCase):
    def test_recovery_cannot_drop_other_complete_lines(self):
        base=payload(values=[{'value':'Over 1.5','odd':'1.3'},{'value':'Under 1.5','odd':'3.2'},
                             {'value':'Over 2.5','odd':'1.8'},{'value':'Under 2.5','odd':'2.1'}])
        c,client=RecoveryTests().collector(payload(updated='2026-10-23T08:30:00+00:00'))
        result=c.enrich(base,100)
        self.assertIn(('over15_ft','1'),coverage(result,100,NOW,target_only=False))
