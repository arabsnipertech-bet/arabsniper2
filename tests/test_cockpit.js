const assert=require('node:assert/strict');
const api=require('../web/lateral-matrix.js');
const row={id:'a',label:'Over 2,5 FT',family:'totals',period:'ft',spec:{kind:'total',period:'ft',side:'over',line:2.5},category:'mature',market_behavior:'convergence',ev_pct:18,ev_low_pct:5,quote_status:'recent',quality:'supported',selected_margin_pct:0,oci:0,delta_pct:0,odd:1.85,first_odd:1.85,statistical_pct:64,opportunity:{policy_id:'gold-goals-v5',eligible:true,rank:1,priority:0,min_probability_pct:35,min_ev_pct:0,min_ev_low_pct:2,structural_supported:true,market_checks_passed:true,signal:'convergence',reasons:[]}};
const match={fixture:{kickoff:'2026-10-26T20:00:00Z'},multimarket:{matrix:{rows:[row]}}};
const before=JSON.stringify(match);
assert.equal(api.cockpitTier(match).name,'GOLD');
const html=api.cockpit(match);
assert.match(html,/64,0%/);assert.match(html,/0,0%/);assert.match(html,/Invariata/);assert(!html.includes('NaN'));
assert.equal(JSON.stringify(match),before,'Presentation must not mutate forecasts or quotes');
const study={...match,multimarket:{matrix:{rows:[{...row,opportunity:null}]}}};
assert.equal(api.cockpitTier(study).name,'STUDIO');
assert.match(api.cockpit(study),/Scegli un mercato/);assert(!api.cockpit(study).includes('PROPOSTA GOLD'));
assert(!api.instrument('OCI',null,-100,100,'','').includes('class="mx-needle"'));
assert(api.instrument('OCI',0,-100,100,'','').includes('rotate(90 110 110)'));
assert(api.instrument('Aggio',25,0,20,'%','').includes('25,0%'));
assert(!api.instrument('<script>',0,0,100,'','').includes('<script>'));
const missing={...match,multimarket:{status:'no_prematch_snapshot',matrix:{rows:[]}}};
assert.equal(api.cockpitTier(missing).row,null);
console.log('PASS cockpit: unchanged decisions, immutable inputs, zero/missing/out-of-scale metrics, study separation and escaping');

for(const [fair,value,tone] of [[55,'+5,0%','positive'],[65,'-5,0%','negative'],[60,'0,0%','neutral'],[60.01,'0,0%','neutral'],[null,'—','neutral'],[undefined,'—','neutral']]){
 const pick={signal:{tier:'BLU',ev:.2},record:{label:'GG FT',calibrated:.6,ev:.1},source:{...row,selected_market_fair_pct:fair}};
 const view={triad:{most_probable:pick},v7:{}};
 const html=api.triadPanel(view,true,match);
 assert.ok(html.includes('data-tone="'+tone+'"'));
 assert.ok(html.includes('vs Mercato '+value+'</span>'));
 assert.match(html,/<details class="ck-slot-detail"><summary>[^<]+<\/summary><small>EV \+10,0%/);
 assert.doesNotMatch(html,/NaN/);
}
