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
