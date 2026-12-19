import test from 'node:test';
import assert from 'node:assert/strict';
import {collectNear,decide,due,interceptChoices,scoreInterceptor} from '../workers/live-scores/proximity.mjs';
const role='most_probable',g={initial:{[role]:{market:'old',tier:'BLU',odd:1.9}}};
const a={role,market:'new',index:0,excluded:[0],spec:{kind:'total',side:'over',period:'ft'},probability:.56,field:.57,odd:2,ev:.12,margin:.04,fair:.48,provider:100,delta:.01,trend:{oci:[30,null,null]},booksCount:2};
const run=xs=>decide(g,xs,null,100,15);
test('replacement, price and direction gates',()=>{
 const r=run([a]);assert.equal(r.current[role].tier,'GOLD');assert.equal(r.changes[0].previous.market,'old');
 for(const change of [{ev:-.1},{odd:1.6},{delta:-.01},{conflict:true},{margin:.1},{provider:-1000000}])
  assert.equal(run([{...a,...change}]).changes[0].state,'Revocata');
});
test('persistent flow plus related line, no duplicate pick',()=>{
 const b={...a,market:'gg',role:'recommended_alternative',spec:{kind:'btts',side:'yes',period:'ft'}};
 const r=run([{...a,persistent:true},b]);
 assert.equal(r.current[role].tier,'PLATINUM');assert.equal(Object.keys(r.current).length,1);
 assert.equal(run([{...a,persistent:true}]).current[role].tier,'GOLD');
});

test('real fixture path, fresh samples, reclassification, archive and kickoff',async()=>{
 const ko=Date.parse('2026-12-16T13:00Z'), kickoff=new Date(ko).toISOString();
 const entry={...g,version:2,kickoff,captured:'2026-12-16T10:00Z',
  prices:[{role,book:'7',market:'new',index:0,excluded:[0],field:.57,probability:.56,
   spec:{kind:'result',period:'ft',side:'1'}}]};
 const db=new Map(),storage={get:k=>db.get(k),put:(k,v)=>db.set(k,v)};
 const bucket={head:k=>db.has(k),put:storage.put,get:k=>({json:()=>k.includes('/watch/')?{42:entry}:JSON.parse(db.get(k))})};
 const s={calls:0,scores:{}};
 let calls=0;
 async function tick(slot,odd){
  const at=ko-slot*60000;
  s.quota={current:0,limit:3000,checked_at:at};
  await collectNear({OFFICIAL_RESULTS:bucket},storage,s,async path=>{
   calls++;assert.equal(path,'odds?fixture=42');
   return {response:[{update:new Date(at).toISOString(),fixture:{id:42,date:kickoff},
    bookmakers:[7,8].map(id=>({id,bets:[{id:1,values:['Home','Draw','Away'].map((value,i)=>({value,odd:[odd,3.5,4][i]}))}]}))}]};
  },at,1500,()=>at);
  return db.get('near:42').decision;
 }
 assert.equal((await tick(60,2.02)).current[role].tier,'BLU');
 assert.equal((await tick(30,2)).current[role].tier,'GOLD');
 assert.equal((await tick(15,2.04)).changes[0].state,'Revocata');
 assert.ok(db.has('prematch/decisions/42/'+ko+'/15.json'));
 await tick(15,2.04);await tick(0,2);assert.equal(calls,3);
 assert.equal(s.nearVerified,3);assert.equal(s.nearBoards,2);assert.equal(s.nearWatched,0);
});

test('three distinct choices max, respecting other roles and excluding stale offers',()=>{
 const candidate=(index,probability)=>({...a,index,market:'m'+index,excluded:[index],probability});
 const second={...candidate(5,.51),role:'recommended_alternative',excluded:[5,4]};
 const r=run([a,second,candidate(1,.54),candidate(1,.54),candidate(2,.53),candidate(3,.52),
  candidate(4,.55),candidate(6,.50),{...candidate(7,.55),provider:-1000000}]);
 assert.equal(r.current[role].market,'new');
 assert.deepEqual(r.alternatives[role].map(x=>x.market),['m1','m2']);
 assert.deepEqual(r.alternatives[second.role],[]);
 assert.ok(r.alternatives[role].every(x=>x.reason&&x.oci===30));
 assert.deepEqual(run([]).alternatives,{});
});

test('provider delay can recover only the missed window and cannot extend past kickoff',()=>{
 const start=Date.parse('2026-12-16T10:00Z'),min=60000;
 const w={42:{prices:[a],kickoff:new Date(start+60*min).toISOString()}};
 assert.equal(due(w,{},start+8*min).length,0);
 assert.equal(due(w,{},start+8*min,start+min)[0].slot,60);
 assert.equal(due(w,{42:{status:'1H'}},start+8*min,start+min).length,0);
 assert.equal(due(w,{},start+15*min,start+min).length,0);
 assert.equal(due(w,{},start+60*min,start+min).length,0);
});

test('interceptor price support, alternatives and clean triad parity',()=>{
 const q={spec:{kind:'total',period:'ht',side:'over',line:1.5},odd:2.4,fair:.4,field:.38,margin:.04,delta:0};
 const c=scoreInterceptor(q);
 assert.equal(c.score,1);assert.equal(c.level,'osservata');
 const ajax=scoreInterceptor({spec:q.spec,odd:2.3,fair:.44,field:.222,margin:.0521,delta:.0178,steam:true});
 assert.equal(ajax.level,'no_bet');assert.equal(ajax.shadow.steam_support,false);
 const good=scoreInterceptor({...q,field:.47,delta:.006});
 assert.equal(good.level,'intercettata');assert.equal(good.shadow.forte_gate,false);
 const r=interceptChoices([q,{spec:{kind:'btts',period:'ht',side:'yes'},odd:4.5,fair:.2,field:.19,margin:.07,delta:0},
  {spec:{kind:'result',period:'ft',side:'2'},odd:3.5,fair:.25,field:.24,margin:.07,delta:0}]);
 assert.equal(r.alternatives.length,2);
 assert.ok(r.alternatives.every(x=>x.display_level==='osservata'&&!x.validated));
 const gated=scoreInterceptor({...q,field:.47});
 assert.equal(gated.score,1);assert.equal(gated.level,'osservata');
 const secondary={spec:{kind:'total',period:'ft',side:'over',line:2.5},odd:2.4,fair:.4,field:.47,margin:.07,delta:0};
 const primary={...q,field:.41,delta:.006};
 const ranked=interceptChoices([secondary,primary]);
 assert.equal(ranked.pick.market,'over15_ht');assert.equal(ranked.alternatives[0].market,'over25_ft');
 assert.equal(interceptChoices([secondary]).level,'no_bet');
 const ptCtx={both_drought:true,peak_teams:2,lambda_pt:1.29,lambda_source:'goal_structure_normal',home:{drought:1,peak:true},away:{drought:1,peak:true}};
 const vol=scoreInterceptor({...q,odd:2.54,fair:.39,field:.36,pt_volatility:ptCtx});
 assert.equal(vol.level,'forte');assert.deepEqual(vol.tags,['PT Volatilità']);assert.equal(vol.pt_volatility.strong,true);assert.equal(vol.pt_volatility.lambda_source,'goal_structure_normal');
 const bristol=scoreInterceptor({...q,odd:2.21,fair:.44,field:.40,margin:.04,pt_volatility:ptCtx});assert.equal(bristol.level,'forte');
 const vvaren=scoreInterceptor({...q,odd:2.51,fair:.39,field:.36,margin:.04,pt_volatility:{...ptCtx,lambda_pt:1.17}});assert.equal(vvaren.level,'forte');
 const bournemouth=scoreInterceptor({...q,odd:2.34,fair:.41,field:.38,margin:.04,pt_volatility:{...ptCtx,lambda_pt:1.33}});assert.equal(bournemouth.level,'forte');
 const volBase=scoreInterceptor({...q,odd:2.52,fair:.39,field:.36,margin:.07,pt_volatility:{...ptCtx,peak_teams:1}});
 assert.equal(volBase.level,'intercettata');
 // V4 parity: 2 FT needs double validation; demoted below primary Osservata >=1.
 const awaySpec={kind:'result',period:'ft',side:'2'};
 const demoted=scoreInterceptor({spec:awaySpec,odd:3.5,fair:.25,field:.32,margin:.07,delta:0});
 assert.equal(demoted.level,'osservata');assert.match(demoted.reason,/manca doppia validazione 2 FT/);
 const awayGated=scoreInterceptor({spec:awaySpec,odd:3.5,fair:.25,field:.32,margin:.07,delta:.006});
 assert.equal(awayGated.level,'intercettata');assert.equal(awayGated.shadow.away_gate,true);
 const awayExtreme=scoreInterceptor({spec:awaySpec,odd:3.5,fair:.28,field:.40,margin:.03,delta:.006});
 assert.equal(awayExtreme.level,'osservata');
 const demotedRank=interceptChoices([{spec:awaySpec,odd:4.28,fair:.22,field:.32,margin:.07,delta:0},
  {spec:q.spec,odd:2.4,fair:.40,field:.38,margin:.04,delta:0}]);
 // V8 parity: weak Osservata is a labelled alternative, never the pick.
 assert.equal(demotedRank.level,'no_bet');assert.equal(demotedRank.pick,null);
 assert.equal(demotedRank.alternatives[0].market,'over15_ht');
 assert.equal(demotedRank.policy,'INTERCEPTOR_PT_INTERCETTATE_20261219_V8');
 // V8 GG PT two good independent proofs -> Intercettata, not Forte.
 const ggCtx={both_drought:true,peak_teams:2,lambda_pt:.7,home:{drought:1},away:{drought:1}};
 const gg=scoreInterceptor({spec:{kind:'btts',period:'ht',side:'yes'},odd:5,fair:.1896,field:.129,margin:.0547,delta:0,pt_volatility:ggCtx});
 assert.equal(gg.score,2.5);assert.equal(gg.level,'intercettata');
 assert.equal(gg.shadow.gg_gate,true);assert.equal(gg.shadow.forte_gate,false);
 const ggBlocked=scoreInterceptor({spec:{kind:'total',period:'ht',side:'over',line:2.5},odd:4.4,fair:.214,field:.044,margin:.0606,delta:0,pt_volatility:ggCtx});
 assert.equal(ggBlocked.level,'osservata');assert.equal(ggBlocked.shadow.gg_gate,false);
 const o15=scoreInterceptor({...q,field:.38,delta:.006});
 assert.equal(o15.level,'intercettata');assert.equal(o15.shadow.over15_price_movement_gate,true);
 for(const spec of [{kind:'total',period:'ft',side:'under',line:2.5},{kind:'btts',period:'ft',side:'no'},
  {kind:'result',period:'ft',side:'x'},{kind:'total',period:'sh',side:'over',line:1.5}]){
  const bad={...a,spec,market:'bad'};
  assert.equal(run([bad]).current[role],undefined);
 }
});
