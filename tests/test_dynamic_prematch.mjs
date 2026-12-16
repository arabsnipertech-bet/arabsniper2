import test from 'node:test';
import assert from 'node:assert/strict';
import {decide} from '../workers/live-scores/proximity.mjs';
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
