import json
import sys
import unittest
from copy import deepcopy
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'src'), str(ROOT/'auditor')]
from gold_live_watch import update_watch
from lateral_matrix import market_id, specification
from matrix_quotes import collect, ledger_offers
from test_quote_sources import bet, feed
from test_v7_market_first import offer
from test_v7_shortlist import CAPTURED, KICKOFF, publication
from triad_studies import settlement, studies
from v7_decision import GG_FT, GOAL, RESULTS, capture, compatible, is_coherent_with_selected, winning_scores
from v7_probability import stamp
from v7_ranked import BANDS, POLICY, band, display_status, home_price_group
from v7_triad import elect_market_first

AT = CAPTURED.replace('-11T','-15T')
KO = KICKOFF.replace('-11T','-15T')


def fixture():
    rec = publication(markets=())
    for k, odd, p in ((GOAL['over25_ft'],1.78,.65),(GG_FT,1.82,.64),(GOAL['over15_ht'],2.3,.52),
                       (GOAL['over35_ft'],2.4,.51),(GOAL['over25_ht'],4.2,.30)):
        _, src = offer(rec,k,odd,p,before=odd*1.08)
        src.update(quote_confirmation='confirmed', quote_verified_at=src['quote_observed_at'],
                   quality='supported', family='standard', label=k)
    return json.loads(json.dumps(rec).replace('2026-12-11','2026-12-15'))


def elect(rec, previous=None):
    matrix = rec['multimarket']['matrix']
    return elect_market_first(matrix['v7']['markets'],{x['id']:x for x in matrix['rows']},1.65,
                              {'field':{},'market':{}},as_of=AT,kickoff=KO,certify_candidate=lambda *args:{'tier':'BLU'}, previous=previous)


class RankedGold(unittest.TestCase):
    def test_reddis_same_slot_and_probability_order(self):
        from v7_ranked import alternatives
        def option(event, p):
            return dict(event=event, key=event, priority=0, probability=p)
        a,b,c = BANDS
        under = option(market_id(specification('total','ht','under',1.5)), .561)
        over = option(GOAL['over15_ht'], .439)
        board = {a:under, b:option(GOAL['over35_ft'],.447), c:option(GOAL['over25_sh'],.305)}
        pool = {a:[under, over, option(GG_FT,.44)], b:[], c:[]}
        self.assertEqual(alternatives(pool,board)[a], [under])
        board[b] = None
        self.assertNotIn(over, alternatives(pool,board)[a])
        board[a] = None
        pool[a] = [under,over]
        self.assertEqual(alternatives(pool,board)[a], [under])

    def test_arosa_under_and_favorite_gap(self):
        from v7_ranked import favorite_gap, coherent, alternatives, elect_pool
        paths = dict(field=dict(lambda_home=dict(ft=1.28), lambda_away=dict(ft=1.45)),
                     market=dict(favorite=dict(side='2', odd=1.12)))
        self.assertTrue(favorite_gap(paths))
        paths['field']['lambda_away']['ft'] = 3.2
        self.assertFalse(favorite_gap(paths))
        self.assertFalse(favorite_gap({}))
        def under(period, line, p):
            key = market_id(specification('total',period,'under',line))
            return dict(key=key, event=key, probability=p, priority=1, field='price',
                        market='confirmed', favorite_gap=True)
        a,b,c = BANDS
        x,y,z = under('ft',3.5,.529),under('ft',2.5,.314),under('sh',.5,.145)
        pool = {a:[x],b:[y],c:[z]}
        board = elect_pool(pool)
        self.assertEqual(sum(bool(v) for v in board.values()),1)
        self.assertEqual(sum(map(len, alternatives(pool,board).values())),1)
        for pick in (x,y,z):
            pick['favorite_gap'] = False
        self.assertFalse(coherent([x,y]))
        self.assertTrue(coherent([x,z]))

    def test_period_board(self):
        from v7_ranked import assess_periods, elect_pool, coherent
        def pick(event, p, score):
            return dict(event=event, key=event, probability=p, priority=1,
                        market='stable', field='price', two_engines={'score':score})
        pt = pick(GOAL['over15_ht'], .52, 2)
        st = pick(GOAL['over15_sh'], .58, 3)
        ft = pick(GOAL['over35_ft'], .445, 3)
        a,b,c = BANDS
        pool = {a:[st,pt], b:[ft], c:[]}
        assess_periods(pool)
        self.assertIs(elect_pool(pool)[a], pt)
        pt['two_engines']['score'] = 0
        self.assertIs(elect_pool(pool)[a], st)
        under = pick(market_id(specification('total','ft','under',2.5)), .44, 3)
        self.assertFalse(coherent([st, under]))

    def test_open_game_needs_period_evidence(self):
        from v7_ranked import assess_periods
        ft = dict(event=GOAL['over35_ft'], market='confirmed', field='price')
        pt = dict(event=GOAL['over15_ht'], market='stable', field='fair')
        st = dict(event=GOAL['over15_sh'], market='stable', field='below_fair')
        under = dict(event=market_id(specification('total','ht','under',1.5)),
                     market='stable',field='price')
        assess_periods({'test':[ft,pt,st,under]})
        self.assertEqual(pt['period_support'],'ht')
        self.assertNotIn('period_support',st)
        self.assertTrue(under['against_open'])
        under['market']='confirmed'
        assess_periods({'test':[ft,under]})
        self.assertFalse(under['against_open'])

    def test_production_capture_and_rerelection(self):
        from statistics_first import statistical_analysis
        from test_statistics_first import match
        rec = fixture()
        source = rec['multimarket']['matrix']
        chosen = elect(rec)
        first = chosen['most_probable']
        self.assertEqual(first['event'],GOAL['over25_ft'])
        self.assertEqual(first['alternatives'][0]['event'],GG_FT)
        f = match()
        meta = {**f['fixture'],'kickoff':KO}
        a = statistical_analysis({**f,'fixture':meta},AT)
        a['matrix']={'rows':deepcopy(source['rows'])}
        snapshot = capture(a,meta,AT)
        self.assertEqual(snapshot['ranked_policy'],POLICY)
        self.assertTrue(any(p.get('market_id') for p in snapshot['triad'].values()))
        self.assertTrue(all('alternatives' in p for p in snapshot['triad'].values()))
        for row in source['rows']:
            if row['id']==first['event']:row['quote_confirmation']='unconfirmed'
        old={'most_probable':{'market_id':first['event'],'alternatives':[{'market_id':GG_FT}]}}
        self.assertEqual(elect(rec,old)['most_probable']['event'],GG_FT)
        rep=capture(a,meta,AT,commitments=old)
        self.assertEqual(rep['ranked_policy'],POLICY)

    def test_contradictions_both_directions_and_coherent_goal_markets(self):
        under15=market_id(specification('total','ft','under',1.5))
        under25=market_id(specification('total','ft','under',2.5))
        over15=market_id(specification('total','ft','over',1.5))
        for a,b in [(RESULTS['1'],RESULTS['2']),(under25,GOAL['over25_ft']),(under15,GOAL['over15_ht'])]:
            self.assertEqual(winning_scores(a)&winning_scores(b),0)
            for x,y in [(a,b),(b,a)]:
                self.assertFalse(compatible(x,y))
                self.assertFalse(is_coherent_with_selected(x,[y]))
        self.assertTrue(compatible(GG_FT,over15))
        self.assertTrue(band('most_probable',RESULTS['1'],1.5))
        self.assertFalse(band('most_probable',market_id(specification('asian_total','ft','over',2.5)),1.9))
        self.assertFalse(band('most_probable',market_id(specification('total','sh','under',1.5)),1.9))
        self.assertEqual([display_status('BLU',x) for x in (.02,0,-.01,None)],
                         ['BLU_VALORE','EV_NEUTRO','BLU_OSSERVAZIONE_EV_NEG','EV_NON_DISPONIBILE'])

    def test_exact_tie_and_protected_sign(self):
        from v7_ranked import elect_pool
        pool={role:[] for role in BANDS}
        key='most_probable'
        def option(event,p):
            return dict(key=event,event=event,priority=0,probability=p,market='confirmed',field='price')
        goal,sign=option(GG_FT,.64),option(RESULTS['1'],.64000001)
        pool[key]=[goal,sign]
        self.assertEqual(elect_pool(pool)[key]['event'],RESULTS['1'])
        sign['probability']=.64
        self.assertEqual(elect_pool(pool)[key]['event'],GG_FT)

    def test_preserved_fixture_ages_and_explicit_reasons(self):
        from importlib import import_module
        preserve=import_module('3appdays')._preserve_existing_match
        original={'fixture':{'fixture_id':'11','fixture_updated_at':AT,'scan_attempted_at':AT}}
        for reason in ('fixtures_api_unavailable','empty_refresh_guard','fixture_PST','fixture_CANC','fixture_ABD','out_of_refresh_scope'):
            status=reason.split('_')[-1] if reason.startswith('fixture_') else 'NS'
            item=preserve(original,{'fixture':{'status':{'short':status}}},reason)['fixture']
            self.assertEqual(item['preserved_reason'],reason)
            self.assertEqual(item['fixture_updated_at'],AT)
            self.assertEqual(item['status_short'],status)
            self.assertEqual(item['scan_attempted_at']==AT,reason=='out_of_refresh_scope')

    def test_identical_api_price_and_missing_contract(self):
        at1, at2='2026-12-15T12:00:00Z','2026-12-15T12:05:00Z'
        payload=feed([bet(5,2.5)],at=at1)
        payload['response'][0]['fixture']['date']=KO
        state={}
        groups,_=collect(payload,100,at1)
        first=ledger_offers(state,100,groups,at1,KO)[GOAL['over25_ft']][0]
        self.assertEqual(stamp(first['quote_verified_at']),stamp(at1))
        groups,_=collect(payload,100,at2)
        nxt=ledger_offers(state,100,groups,at2,KO)[GOAL['over25_ft']][0]
        self.assertEqual(stamp(nxt['quote_verified_at']),stamp(at2))
        self.assertEqual(nxt['quote_changed_at'],first['quote_changed_at'])
        cached={k:{**v,'_reused_price':True} for k,v in groups.items()}
        old=ledger_offers(state,100,cached,at2,KO)[GOAL['over25_ft']][0]
        self.assertEqual(old['quote_confirmation'],'unconfirmed')
        self.assertEqual(old['quote_verified_at'],nxt['quote_verified_at'])

    def test_live_home_group_and_freeze(self):
        q={'odd':1.568,'quote':{'first_odd':1.6,'first_observed_at':'2026-12-15T11:00:00Z','quote_verified_at':AT,
                               'confirmation':'confirmed','bookmaker_id':7,'bet_id':1,'odds_1x2':{'1':1.568,'x':4.,'2':5.}}}
        self.assertIsNone(home_price_group({**q,'quote':{**q['quote'],'first_bookmaker_id':13}},KO))
        group=home_price_group(q,KO)
        self.assertEqual(group['group'],'down')
        m={'fixture':{'fixture_id':'18','kickoff':KO,'status_short':'NS'},'multimarket':{'matrix':{'v7':{
            'fixture_id':'18','kickoff':KO,'captured_at':AT,'ranked_policy':POLICY,'status':'published','home_price_group':group}}}}
        frozen=update_watch({},[m],stamp(AT))
        self.assertEqual(frozen['18']['bookmaker_id'],7)
        m['multimarket']['matrix']['v7']['home_price_group']=None
        self.assertEqual(update_watch(frozen,[m],stamp(KO)),frozen)
        self.assertFalse(update_watch(frozen,[m],stamp(AT)))

    def test_first_half_cohorts_and_priced_settlement(self):
        from gold_half_study import summarize_half
        groups = [dict(group='down',opening_in_range=True,final_in_range=False,bookmaker_id=7),
                  dict(group='stable',opening_in_range=True,final_in_range=True,bookmaker_id=7)]
        base = dict(home_price_group=groups[0], fixture_id='11', outcome=dict(status='FT',pt=dict(available=True,home=1,away=0)))
        observations=[{'state':'below_threshold','at':AT,'goals':{'home':0,'away':0},'elapsed':30}]
        data={'11':{'group':groups[0],'entry':{'odd':2.1,'published_at':AT},'observations':observations}}
        result=summarize_half([base,base,{**base,'fixture_id':'12','home_price_group':groups[1]}],'2026-12-15',lambda *_:(data,'read'))
        self.assertEqual(result['fixtures'],2)
        cohort=result['cohorts']['opening/down']
        self.assertEqual(cohort['counts']['published_entries'],1)
        self.assertEqual(cohort['counts']['zero_zero_verified'],1)
        self.assertAlmostEqual(cohort['net_units'],1.1)
        self.assertIsNone(result['cohorts']['opening/stable']['roi_pct'])

    def test_shadow_pool_and_return_are_independent(self):
        rec=fixture()
        chosen=elect(rec)
        snap=rec['multimarket']['matrix']['v7']
        snap.update(ranked_policy=POLICY,unused_field_signals={p:{s:{'sample':8} for s in ('home','away')} for p in ('ht','ft')})
        snap['triad']={r:{'market_id':p['key'],'odd':p['row']['odd'],'alternatives':[]} for r,p in chosen.items()}
        for k,r in snap['markets'].items():
            r.update(ev=-.02 if k==GOAL['over25_ft'] else .03,features={'margin_pct':5})
            r['quote'].update(confirmation='confirmed',quote_age_minutes=12)
        original=deepcopy(snap)
        result={'status':'FT','home_ht':1,'away_ht':1,'home_ft':2,'away_ft':1}
        computed=studies(snap,result)['most_probable']
        self.assertEqual(computed['strict_price_fresh']['base']['skip']['status'],'no_bet')
        self.assertEqual(computed['strict_price_fresh']['base']['reelect']['market_id'],GG_FT)
        self.assertEqual(snap,original)
        self.assertAlmostEqual(settlement({'market_id':GOAL['over25_ft'],'odd':1.78},result)['net_units'],.78)
