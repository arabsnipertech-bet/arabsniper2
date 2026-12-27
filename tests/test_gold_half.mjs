// diag count 3 test_gold_half.mjs temporary
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<3;i++)console.log('::error title=diagcount::x');process.exit(1);});
import assert from 'node:assert/strict';
import test from 'node:test';
import {halfMarkets, observeHalf, updateHalf, collectHalf} from '../workers/live-scores/gold-half.mjs';
import worker from '../workers/live-scores/worker.mjs';

const now=Date.parse('2026-12-15T12:33:00Z');
const group={fixture_id:'123',group:'down',opening_in_range:true,kickoff:'2026-12-15T12:00:00Z'};
const goals={home:0,away:0};
const score=(elapsed=33)=>({fixture_id:123,status:'1H',goals,elapsed,observed_at:new Date(now).toISOString()});
const market=(odd='2.10')=>({id:42,name:'Total Goals 1st Half',values:[{value:'Over',handicap:'0.5',odd,suspended:false}]});
function raw(elapsed=33,odd='2.10'){
  return {fixture:{id:123,status:{long:'1st Half',elapsed}},teams:{home:{goals:0},away:{goals:0}},
    update:new Date(now).toISOString(),status:{stopped:false,blocked:false,finished:false},odds:[market(odd)]};
}
const observe=(r,s=score())=>observeHalf(r,s,[42],now);

test('First-half catalog, 29/30, 1.99/2, stoppage time and ambiguous or stale feed',()=>{
  assert.deepEqual(halfMarkets([market(),{id:12,name:'Total Goals'}]),[42]);
  assert.equal(observe(raw(29)).state,'before_window');
  assert.equal(observe(raw(30,'1.99')).state,'below_threshold');
  assert.equal(observe(raw(30,'2.00')).state,'eligible');
  assert.equal(observe(raw(47)).state,'eligible');
  const alternate=raw();alternate.odds[0].values[0].main=false;
  assert.equal(observe(alternate).state,'eligible');
  let r=raw();r.status.stopped=true;assert.equal(observe(r).state,'suspended');
  r=raw();r.odds[0].name='Total Goals';assert.equal(observe(r).state,'market_missing');
  r=raw();r.update=new Date(now-61000).toISOString();assert.equal(observe(r).state,'stale_or_missing');
  r=raw();r.odds[0].values[0].suspended=true;assert.equal(observe(r).state,'market_missing');
  r=raw();r.odds.push(market('2.34'));assert.equal(observe(r).state,'ambiguous_price');
  r=raw();r.fixture.status.long='Half Time';assert.equal(observe(r).state,'clock_unverified');
  r=raw();r.teams.home.goals=1;assert.equal(observe(r).state,'score_disagreement');
  assert.equal(observe(r,{...score(),goals:{home:1,away:0}}).state,'goal_before_entry');
  assert.equal(observe(null).state,'price_missing');
});

test('first published entry survives retry, restart, VAR goal and half-time correction',()=>{
  let state=updateHalf(null,group,score(30),observe(raw(30,'1.99')),now);
  assert.equal(state.entry,null);
  state=updateHalf(state,group,score(),observe(raw()),now);
  const first=structuredClone(state.entry);
  state=updateHalf(JSON.parse(JSON.stringify(state)),group,score(),observe(raw(34,'2.50')),now);
  assert.deepEqual(state.entry,first);
  assert.equal(first.elapsed,33);assert.equal(first.odd,2.1);
  state=updateHalf(state,group,{status:'HT',halftime:{home:1,away:0}},null,now);
  assert.equal(state.settlement.status,'won');assert.equal(state.settlement.net_units,1.1);
  state=updateHalf(state,group,{status:'FT',halftime:goals},null,now);
  assert.equal(state.settlement.net_units,-1);
  assert.equal(updateHalf(state,group,{status:'ABD'},null,now).settlement.net_units,0);
  const corrected=updateHalf(null,group,score(),{state:'goal_before_entry',at:new Date(now-60000).toISOString()},now);
  assert.equal(corrected.entry,null);
  assert.equal(updateHalf(corrected,group,score(),observe(raw()),now).entry.odd,2.1);
  const control=updateHalf(null,{...group,group:'stable'},score(),observe(raw()),now);
  assert.equal(control.entry,null);assert.equal(control.control_entry.odd,2.1);
});

test('durable store, private archive and authenticated/public views',async()=>{
  const keys=new Map(),files=new Map(),calls=[];
  const storage={get:async k=>structuredClone(keys.get(k)),put:async(k,v)=>keys.set(k,structuredClone(v))};
  const bucket={get:async k=>k.endsWith('2026-12-15.json')?{json:async()=>({'123':group})}:null,
                put:async(k,v)=>files.set(k,JSON.parse(v))};
  const state={quota:{},scores:{123:score()}};
  const api=async path=>{calls.push(path);return {response:path==='odds/live/bets'?[market()]:[raw()]};};
  await collectHalf({OFFICIAL_RESULTS:bucket},storage,state,api,now);
  await collectHalf({OFFICIAL_RESULTS:bucket},storage,state,api,now);
  assert.equal(calls.filter(s=>s==='odds/live/bets').length,1);
  const saved=files.get('gold-live/audit/2026-12-15/123.json');
  assert.equal(saved.observations.length,1);assert.deepEqual(saved.entry,keys.get('gold-half:123').entry);
  const res=await worker.fetch(new Request('https://arabsniperbet.com/api/live-scores/gold'),{});
  assert.equal(res.status,401);
});