// diag count 9 temporary 27/12/2026
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<9;i++)console.log('::error title=diagcount::x');console.log('::error title=diag test_proximity.mjs::'+String(e&&e.stack||e).replace(/%/g,'%25').replace(/\n/g,'|').slice(-2000));process.exit(1);});
import test from 'node:test';
import assert from 'node:assert/strict';
import {proximityOCI,due,collectNear,price,movement} from '../workers/live-scores/proximity.mjs';
const now=Date.parse('2026-12-16T12:00Z'), minute=60000;
const pick={market:'home',book:'7',bet:1,probability:.6,spec:{kind:'result',period:'ft',side:'1'}};
const watch={42:{kickoff:new Date(now+5*minute).toISOString(),priority:true,prices:[pick]}};
const raw={fixture:{id:42,date:watch[42].kickoff},update:new Date(now).toISOString(),bookmakers:[{id:7,bets:[{id:1,values:['Home','Draw','Away'].map((value,i)=>({value,odd:[2,3.5,4][i]}))}]}]};
test('windows, kickoff, non-priority and started',()=>{
 for(const t of [120,60,30,15,5])assert.equal(due(watch,{},now+(5-t)*minute)[0].slot,t);
 for(const t of [121,110,40,9,0,-1])assert.equal(due(watch,{},now+(5-t)*minute).length,0);
 assert.equal(due(watch,{42:{status:'1H'}},now).length,0);
 assert.equal(due({42:{...watch[42],priority:false}},{},now).length,0);
});
test('same book, complete contract, fair and reversal',()=>{
 assert.equal(price(raw,pick).odd,2);
 assert.equal(price(raw,{...pick,book:'9'}),undefined);
 assert.ok(Math.abs(price(raw,pick).ev-.2)<1e-8);
 assert.ok(movement([2,3,2].map((odd,i)=>({odd,at:now+i*minute})),now+2*minute).reversal);
});
test('one API request per slot with reserve and private archive',async()=>{
 const saved=new Map(),store={get:k=>saved.get(k),put:(k,v)=>saved.set(k,v)};
 const env={OFFICIAL_RESULTS:{head:k=>saved.has(k),get:()=>({json:()=>watch}),put:store.put}};
 const s={calls:0,scores:{},quota:{limit:3000,current:2000,checked_at:now}};
 let n=0;
 const run=()=>collectNear(env,store,s,async path=>{assert.equal(path,'odds?fixture=42');n++;return {response:[raw]}},now,1500,()=>now);
 await run();assert.equal(n,0);s.quota.current=100;
 await run();await run();assert.equal(n,1);assert.equal(saved.get('near:42').choices.length,1);
});
test('OCI requires two comparable bookmakers and distinct updates',()=>{
 const h=[0,1].map(i=>({at:now+i*minute,books:{1:{odd:2-i*.1,fair:.48+i*.02,provider:i}}}));
 assert.equal(proximityOCI(h,15),null);
 for(const x of h)x.books[2]={...x.books[1]};
 assert.ok(proximityOCI(h,15)>0);
 h[1].books[2].provider=0;
 assert.equal(proximityOCI(h,15),null);
});

test('open match respects half evidence, conflicts and probability order',async()=>{
 const {decide}=await import('../workers/live-scores/proximity.mjs');
 const make=(market,index,period,side,line,probability,role='most_probable')=>({
  role,market,index,excluded:[],spec:{kind:'total',period,side,line},probability,
  provider:now,field:.62,fair:.50,odd:2,ev:.05,delta:.01,margin:.04,trend:{oci:[2]},booksCount:2
 });
 const ft=make('FT',0,'ft','over',3.5,.447,'recommended_alternative');
 const pt=make('PT',1,'ht','over',1.5,.52);
 const st=make('ST',2,'sh','over',1.5,.53);
 const opposite={...make('under',3,'ht','under',1.5,.49),excluded:[1]};
 const low=make('low',4,'sh','over',2.5,.439);
 const underFT=make('underFT',5,'ft','under',2.5,.44,'recommended_alternative');
 const late=make('late',6,'sh','over',2.5,.31,'high_odds_shot');
 late.odd=3.25;
 for(const slot of [60,30,15]){
  const board=decide({initial:{}},[st,pt,late],null,now,slot).current;
  assert.equal(board.most_probable.market,'PT');
  assert.equal(board.high_odds_shot,undefined); // Bruno 17/12: no second-half Triade picks
  assert.equal(Object.keys(decide({initial:{}},[st,underFT],null,now,slot).current).length,0);
 }
 const wide=make('wide',7,'ft','under',3.5,.529);
 const blank={...make('blank',8,'sh','under',.5,.145,'high_odds_shot'),odd:6.60};
 for(const slot of [60,30,15]){
  const picks=decide({initial:{},favorite_gap:true},[wide,underFT,blank],null,now,slot);
  assert.deepEqual(Object.keys(picks.current),[]); // Bruno 17/12: no Under Triade picks
  assert.equal(Object.keys(decide({initial:{}},[wide,underFT],null,now,slot).current).length,0);
 }
 const result=decide({initial:{}},[st,ft,pt,opposite,low],null,now,15);
 assert.equal(result.current.most_probable.market,'PT');
 assert.deepEqual(result.alternatives.most_probable,[]);
 assert.equal(decide({initial:{}},[st,pt],null,now,30).current.most_probable.market,'PT');
});

test('rescheduled kickoff moves proximity window; missing probability has no EV',()=>{
 const moved=new Date(now+65*minute).toISOString();
 const queue=due(watch,{42:{status:'NS',provider_kickoff:moved}},now+5*minute);
 assert.equal(queue[0].slot,60);
 assert.equal(queue[0].ko,Date.parse(moved));
 assert.equal(price(raw,{...pick,probability:null}).ev,null);
});
