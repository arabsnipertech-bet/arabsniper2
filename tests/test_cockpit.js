// diag count 1 temporary 27/12/2026
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<1;i++)console.log('::error title=diagcount::x');console.log('::error title=diag test_cockpit.js::'+String(e&&e.stack||e).replace(/%/g,'%25').replace(/\n/g,'|').slice(-2000));process.exit(1);});
const assert=require('node:assert/strict');
const api=require('../web/lateral-matrix.js');
const row={id:'a',label:'Over 2,5 FT',family:'totals',period:'ft',spec:{kind:'total',period:'ft',side:'over',line:2.5},category:'mature',market_behavior:'convergence',ev_pct:18,ev_low_pct:5,quote_status:'recent',quality:'supported',selected_margin_pct:0,oci:0,delta_pct:0,odd:1.85,first_odd:1.85,bookmaker_id:'book-1',first_observed_at:'2026-10-26T19:00:00Z',quote_observed_at:'2026-10-26T19:30:00Z',statistical_pct:64,opportunity:{policy_id:'gold-goals-v5',eligible:true,rank:1,priority:0,min_probability_pct:35,min_ev_pct:0,min_ev_low_pct:2,structural_supported:true,market_checks_passed:true,signal:'convergence',reasons:[]}};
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

const bands={
 most_probable:[-2.5,0,4.5,7],
 recommended_alternative:[-1.5,.5,5,7.5],
 high_odds_shot:[0,1,4.5,6.5]
};
for(const [role,[low,start,end,high]] of Object.entries(bands)){
 for(const [delta,tone] of [[low-.01,'red'],[low,'amber'],[start-.01,'amber'],[start,'green'],
  [end,'green'],[end+.01,'amber'],[high,'amber'],[high+.01,'red'],[null,'neutral']]){
  const pick={signal:{tier:'BLU',ev:.2},record:{label:'GG FT',odd:5.5,calibrated:.58,ev:.1},source:{...row,selected_market_fair_pct:delta===null?null:58-delta}};
  const html=api.triadPanel({triad:{[role]:pick},v7:{}},true,match);
  const badge=html.match(/<span class="mx-market-gap"[^>]+>[^<]+<\/span>/)[0];
  assert.ok(badge.includes('data-tone="'+tone+'"'),role+' '+delta);
  if(delta===null)assert.ok(badge.includes('vs Mercato —'));
  assert.match(html,/<details class="ck-slot-detail"><summary>[^<]+<\/summary>/);
  assert.match(html,/data-ev-state="unknown"/);
  assert.doesNotMatch(html,/NaN/);
 }
}

const {marketGap}=require('../web/gold-explorer-qualification.js');
for(const [odd,p] of [[8,.18],[11.04,.2],[12,.2],[50,.12],[5.5,.1799]]){
 for(const [delta,tone] of [[-.01,'red'],[0,'amber'],[2,'amber'],[4,'amber'],[4.01,'red']]){
  assert.ok(marketGap('high_odds_shot',p,100*p-delta,odd).includes('data-tone="'+tone+'"'));
 }
 assert.ok(marketGap('high_odds_shot',p,null,odd).includes('data-tone="neutral"'));
}
assert.ok(marketGap('high_odds_shot',.18,16,7.99).includes('data-tone="green"'));

const independent={signal:{tier:'BLU',choice_explanation:{independent_tracks:{market:{probability:.48},field:{probability:.55}}}},
 record:{label:'Over 2,5 FT',odd:1.85,calibrated:.52},source:{...row,selected_market_fair_pct:48}};
const independentMarkup=api.triadPanel({triad:{most_probable:independent},v7:{}},true,match);
assert.match(independentMarkup,/P fair 48,0% · P Campo 55,0%/);
assert.match(independentMarkup,/data-tone="amber".*vs Mercato \+4,0 pp/);
assert.match(independentMarkup,/vs Pareggio -2,1 pp · soglia 54,1%/);
