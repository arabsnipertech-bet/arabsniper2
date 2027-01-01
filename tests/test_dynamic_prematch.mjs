import test from 'node:test';
import assert from 'node:assert/strict';
import {collectNear,decide,due,ftMeansTotal,judgeSession,openMatchContext,sessionFromChoices} from '../workers/live-scores/proximity.mjs';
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

test('session judge: groups, relations, Blu/Studio/Osservazione, combo cap, NO BET only without sensible quote',()=>{
 const cand=(spec,label,odd,fair,extra={})=>({market_id:label,spec,label,odd,fair,
  margin_pct:5,movement_pp:0,campo:null,...extra});
 const over={kind:'total',period:'ht',side:'over',line:1.5};
 const gg={kind:'btts',period:'ht',side:'yes'};
 const res2={kind:'result',period:'ft',side:'2'};
 // No relation anywhere: three Blu selections, match BLU, not promoted.
 let r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4),cand(gg,'GG PT',4.5,.2),
  cand(res2,'2 FT',3.5,.25)],{});
 assert.equal(r.level,'BLU');assert.equal(r.promoted,false);
 assert.equal(r.no_bet_reason,null);assert.equal(r.selections.length,3);
 assert.ok(r.selections.every(x=>x.level==='BLU'));
 // Alternatives without relation: first STUDIO, then OSSERVAZIONE.
 const overSt={kind:'total',period:'sh',side:'over',line:1.5};
 const ggSt={kind:'btts',period:'sh',side:'yes'};
 const res1={kind:'result',period:'ft',side:'1'};
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4),cand(overSt,'Over 1,5 ST',2,.47),
  cand(gg,'GG PT',4.5,.2),cand(ggSt,'GG ST',3.25,.29),
  cand(res2,'2 FT',3.5,.25),cand(res1,'1 FT',2.2,.44)],{});
 assert.deepEqual(r.alternatives.map(x=>x.level),['STUDIO','OSSERVAZIONE','OSSERVAZIONE']);
 assert.ok(r.alternatives[0].reason.startsWith('Da valutare'));
 assert.ok(r.alternatives.slice(1).every(x=>x.reason.startsWith('Non consigliata')));
 // Combo Over 0,5 PT + Over 0,5 ST: specific 10.5% margin cap, only that.
 const combo={kind:'halves_total',period:'ft',side:'over',line:.5,extra:.5};
 r=judgeSession([cand(combo,'Over 0,5 PT + Over 0,5 ST',2.1,.43,{margin_pct:10.5})],{});
 assert.equal(r.level,'BLU');assert.equal(r.selections[0].group,4);
 r=judgeSession([cand(combo,'Over 0,5 PT + Over 0,5 ST',2.1,.43,{margin_pct:10.6})],{});
 assert.equal(r.level,'NO_BET');assert.ok(r.discarded_counts['aggio sopra 10,5%']);
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4,{margin_pct:9})],{});
 assert.equal(r.level,'NO_BET');assert.ok(r.discarded_counts['aggio sopra 8%']);
 // Eligible combo stays visible as alternative, never cut by the slice.
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4),cand(overSt,'Over 1,5 ST',2,.47),
  cand(gg,'GG PT',4.5,.2),cand(ggSt,'GG ST',3.25,.29),
  cand(res2,'2 FT',3.5,.25),cand(res1,'1 FT',2.2,.44),
  cand(combo,'Over 0,5 PT + Over 0,5 ST',1.9,.47,{margin_pct:10})],{});
 assert.ok(r.alternatives.some(x=>x.label==='Over 0,5 PT + Over 0,5 ST'));
 // B 22/12: price+movement alone is Blu support, never Gold; old
 // Gold label recorded in shadow_old only.
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4,{movement_pp:.6,margin_pct:4})],{});
 assert.equal(r.level,'BLU');assert.deepEqual(r.selections[0].relations,[]);
 assert.deepEqual(r.selections[0].support,['prezzo_movimento']);
 assert.equal(r.shadow.shadow_old.level,'GOLD');
 assert.deepEqual(r.shadow.shadow_old.selections[0].relations,['prezzo_movimento']);
 assert.equal(r.shadow.shadow_old.differs_from_visible,true);
 // PT volatility + price/movement support: GOLD, never PLATINUM.
 const pt={both_drought:true,peak_teams:2,lambda_pt:.8};
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4,{movement_pp:.6,margin_pct:4})],
  {pt_volatility:pt});
 assert.equal(r.level,'GOLD');assert.deepEqual(r.selections[0].relations,['pt_volatilita']);
 assert.equal(r.shadow.shadow_old.level,'PLATINUM');
 // Two true relations (favorita + PT volatilita): PLATINUM.
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4)],
  {pt_volatility:pt,fav_vulnerable:true,favorite_movement_pp:1.4});
 assert.equal(r.level,'PLATINUM');assert.equal(r.selections[0].relations.length,2);
 // Strong contrary movement vetoes promotion.
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4,{movement_pp:-1.5})],{pt_volatility:pt});
 assert.equal(r.level,'BLU');assert.match(r.selections[0].reason,/Quota in salita/);
 // Favourite dropping + vulnerable defence promotes goal markets only.
 const ctx={fav_vulnerable:true,favorite_movement_pp:1.4};
 r=judgeSession([cand(gg,'GG PT',4.5,.2),cand(res2,'2 FT',3.5,.25)],ctx);
 // Probability order 30/12: 2 FT 25% before GG PT 20%+2pp.
 assert.deepEqual(r.selections.map(x=>x.label),['2 FT','GG PT']);
 assert.equal(r.selections[1].level,'GOLD');
 assert.equal(r.selections.find(x=>x.label==='2 FT').level,'BLU');
 // V6 unified list: group 5 competes by probability; support no bonus.
 const under={kind:'total',period:'ft',side:'under',line:2.5};
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4),cand(gg,'GG PT',4.5,.2),
  cand(res2,'2 FT',3.5,.25),cand(under,'Under 2,5 FT',2.5,.38,{movement_pp:.8,margin_pct:4})],{});
 assert.equal(r.level,'BLU');
 assert.deepEqual(r.selections.map(x=>x.label),['Over 1,5 PT','Under 2,5 FT','2 FT']);
 r=judgeSession([cand(under,'Under 2,5 FT',2.5,.38)],{});
 assert.equal(r.level,'BLU');assert.equal(r.selections[0].label,'Under 2,5 FT');
 // Non-binary and out-of-band quotes are discarded with a reason.
 r=judgeSession([cand({kind:'handicap',period:'ft',side:'home',line:-.5},'Casa AH -0,5 FT',2,.47),
  cand(over,'Over 1,5 PT',1.5,.63)],{});
 assert.equal(r.level,'NO_BET');assert.equal(r.selections.length,0);
 assert.ok(r.discarded_counts['quota fuori fascia 1,70–5,00']);
 // Shadow evidence parity: A fair-first/2pp tie-break, B combo
 // fair>=48% odd<=1.95, tags prospective. Visible unchanged, no promotion.
 r=judgeSession([cand(overSt,'Over 1,5 ST',2,.47),
  cand(over,'Over 1,5 PT',2.4,.4,{movement_pp:.6,margin_pct:4})],{});
 // 29/12: support is not precedence, visible fair-first agrees with A.
 assert.equal(r.selections[0].label,'Over 1,5 ST');assert.equal(r.level,'BLU');
 assert.equal(r.shadow.recording_only,true);
 assert.equal(r.shadow.version,'SHADOW_EVIDENZA_20261231_V7');
 assert.equal(r.shadow.shadow_a.selections[0].label,'Over 1,5 ST');
 assert.equal(r.shadow.shadow_a.differs_from_visible,true);
 assert.deepEqual(r.alternatives[0].tags,['prezzo_movimento']);
 // Support within 2pp earns no shadow A bonus since 27/12.
 r=judgeSession([cand(overSt,'Over 1,5 ST',2,.47),
  cand(over,'Over 1,5 PT',2.4,.45,{movement_pp:.6,margin_pct:4})],{});
 assert.equal(r.shadow.shadow_a.selections[0].label,'Over 1,5 ST');
 assert.equal(r.shadow.shadow_a.differs_from_visible,true);
 assert.equal(r.shadow.shadow_old.differs_from_visible,true);
 // 30/12 shadow A pure probability: visible +2pp relation wins,
 // shadow A records the higher fair.
 r=judgeSession([cand(overSt,'Over 1,5 ST',2,.47),
  cand(over,'Over 1,5 PT',2.4,.45,{})],{pt_volatility:pt});
 assert.equal(r.selections[0].label,'Over 1,5 ST');
 assert.equal(r.alternatives[0].label,'Over 1,5 PT');
 assert.equal(r.shadow.shadow_a.selections[0].label,'Over 1,5 ST');
 assert.equal(r.shadow.shadow_a.differs_from_visible,true);
 // Combo never main while another sensible quote exists; sole quote
 // is a main Blu proposal, never promoted.
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4),
  cand(combo,'Over 0,5 PT + Over 0,5 ST',1.85,.5,{margin_pct:10})],{});
 assert.deepEqual(r.selections.map(x=>x.label),['Over 1,5 PT']);
 assert.ok(r.alternatives.some(x=>x.label==='Over 0,5 PT + Over 0,5 ST'));
 r=judgeSession([cand(combo,'Over 0,5 PT + Over 0,5 ST',1.85,.5,{margin_pct:10})],
  {fav_vulnerable:true,favorite_movement_pp:1.4});
 assert.equal(r.level,'BLU');assert.equal(r.selections[0].level,'BLU');
 assert.equal(r.shadow.shadow_b.visible_slot,'selection');
 // Shadow arms: recording only, versioned, segno 1 only.
 const over35={kind:'total',period:'ft',side:'over',line:3.5};
 const over25={kind:'total',period:'ft',side:'over',line:2.5};
 r=judgeSession([cand(over35,'Over 3,5 FT',3.4,.27,{campo:.34}),
  cand(res1,'1 FT',2.6,.36,{campo:.43}),cand(res2,'2 FT',2.6,.36,{campo:.43}),
  cand(combo,'Over 0,5 PT + Over 0,5 ST',1.85,.5,{margin_pct:10}),
  cand(over25,'Over 2,5 FT',1.65,.56,{campo:.63}),
  cand(over,'Over 1,5 PT',2.4,.4,{campo:.52}),
  cand(gg,'GG PT',4.5,.2,{campo:.24})],
  {pt_volatility:{both_drought:false,peak_teams:0,
   home:{gg_pt_last8:{sample:8,frequency:.5}},
   away:{gg_pt_last8:{sample:7,frequency:.57}}}});
 const arms=Object.fromEntries(r.shadow.arms.map(a=>[a.arm,a]));
 assert.equal(r.shadow.arms.length,17);
 assert.ok(r.shadow.arms.every(a=>a.recording_only&&
  a.version==='SHADOW_EVIDENZA_20261231_V7'));
 assert.equal(arms.over35_ft_campo_forte.selection.label,'Over 3,5 FT');
 assert.equal(arms.segno1_campo.selection.label,'1 FT');
 assert.ok(arms.combo_05_stretta.selection);
 assert.ok(arms.over25_ft_campo_5_10.selection);
 assert.equal(arms.over25_ft_campo_0_2.selection,null);
 assert.ok(arms.over15_pt_campo_10plus.selection);
 assert.ok(arms.gg_pt_frequenza_ultime8.selection);
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4),cand(overSt,'Over 1,5 ST',2,.47),
  cand(gg,'GG PT',4.5,.2),cand(ggSt,'GG ST',3.25,.29),
  cand(res2,'2 FT',3.5,.25),cand(res1,'1 FT',2.2,.44),
  cand(combo,'Over 0,5 PT + Over 0,5 ST',1.95,.48,{margin_pct:10})],{});
 assert.equal(r.shadow.shadow_b.selection.label,'Over 0,5 PT + Over 0,5 ST');
 assert.equal(r.shadow.shadow_b.visible_slot,'alternative');
 assert.ok(!r.selections.some(x=>x.label==='Over 0,5 PT + Over 0,5 ST'));
 assert.equal(r.level,'BLU');
 r=judgeSession([cand(combo,'Over 0,5 PT + Over 0,5 ST',1.96,.48,{margin_pct:10})],{});
 assert.equal(r.shadow.shadow_b.selection,null);
 r=judgeSession([cand(over,'Over 1,5 PT',2.4,.4,{movement_pp:-1.5})],
  {pt_volatility:pt});
 assert.deepEqual(r.selections[0].tags,['pt_volatilita']);
 assert.deepEqual(r.selections[0].relations,[]);assert.equal(r.level,'BLU');
 // Real Melbourne 29/12: contrary 46%/35% must not lose to 23%.
 const over25St={kind:'total',period:'sh',side:'over',line:2.5};
 r=judgeSession([cand(over,'Over 1,5 PT',2.68,.3511,{movement_pp:-2.391,margin_pct:6.279}),
  cand(overSt,'Over 1,5 ST',2.05,.4605,{movement_pp:-1.17,margin_pct:5.923}),
  cand(over25St,'Over 2,5 ST',4.1,.2308,{movement_pp:-.587,margin_pct:5.691}),
  cand(ggSt,'GG ST',3,.3119,{margin_pct:6.863}),
  cand(res1,'1 FT',2.41,.4028,{movement_pp:-.719,margin_pct:3.015}),
  cand(res2,'2 FT',3.03,.3187,{movement_pp:.364,margin_pct:3.568}),
  cand(combo,'Over 0,5 PT + Over 0,5 ST',1.7,.5491,{movement_pp:null,margin_pct:7.133})],
  {field_verdict:'RITMO_PT_ALTO'});
 assert.deepEqual(r.selections.map(x=>x.label),['Over 1,5 ST','1 FT','GG ST']);
 assert.ok(r.alternatives.some(x=>x.label==='Over 1,5 PT'));
 assert.ok(![...r.selections,...r.alternatives].some(x=>x.label==='Over 2,5 ST'));
 // Brisbane-like 30/12 parity: probability order, weak GG not
 // second, contrary sign visible, drought unconfirmed, reading.
 const bx={pt_volatility:{both_drought:true,peak_teams:0,lambda_pt:.9,
  home:{drought:2,peak:false},away:{drought:1,peak:false}}};
 r=judgeSession([cand(over,'Over 1,5 PT',2.5,.38),
  cand(overSt,'Over 1,5 ST',2.05,.46),cand(gg,'GG PT',4.4,.21),
  cand(ggSt,'GG ST',3.25,.29),
  cand(res1,'1 FT',2.15,.44,{movement_pp:.8,margin_pct:4}),
  cand({kind:'result',period:'ft',side:'x'},'X FT',3.6,.26),
  cand(res2,'2 FT',3.1,.30,{movement_pp:-1.4}),
  cand(combo,'Over 0,5 PT + Over 0,5 ST',1.85,.52,{margin_pct:10})],bx);
 assert.deepEqual(r.selections.map(x=>x.label),['Over 1,5 ST','1 FT','GG ST']);
 assert.equal(r.level,'BLU');
 assert.equal(r.selections[1].reason,'Solo probabilità, nessuna conferma');
 const balts=Object.fromEntries(r.alternatives.map(x=>[x.label,x]));
 assert.match(balts['2 FT'].reason,/segno contrario/);
 assert.match(balts['2 FT'].reason,/quota in salita/);
 assert.doesNotMatch(balts['Over 1,5 PT'].reason,/senza conferma/);
 assert.match(balts['Over 1,5 PT'].reason,/Casa digiuno PT 2 gare/);
 assert.match(balts['Over 1,5 PT'].reason,/Ospite digiuno PT 1 gara/);
 assert.ok([...r.selections,...r.alternatives].every(x=>x.reason.split(/\s+/).filter(w=>w!=='·').length<=17));
 assert.deepEqual(balts['Over 1,5 PT'].relations,[]);
 assert.equal(r.reading.label,'Primo tempo contrastante');
 const barms=Object.fromEntries(r.shadow.arms.map(a=>[a.arm,a]));
 assert.equal(barms.segno_contrario.selection.label,'2 FT');
 assert.equal(barms.medie_basse_mercato_aperto.selection.label,'Over 1,5 PT');
 assert.equal(barms.digiuno_forte_picco.selection,null);
 // Strong drought+peak both: full text, Gold, shadow arm fires.
 r=judgeSession([cand(over,'Over 1,5 PT',2.5,.38)],
  {pt_volatility:{both_drought:true,peak_teams:2,lambda_pt:.9,
   home:{drought:3,peak:true},away:{drought:1,peak:true}}});
 assert.equal(r.level,'GOLD');
 assert.match(r.selections[0].reason,/Casa digiuno PT 3 gare/);
 assert.match(r.selections[0].reason,/Entrambe hanno già fatto partite con tanti gol/);
 assert.equal(Object.fromEntries(r.shadow.arms.map(a=>[a.arm,a]))
  .digiuno_forte_picco.selection.label,'Over 1,5 PT');
 // sessionFromChoices maps worker choices (margin/delta fractions).
 const s=sessionFromChoices({pt_volatility:pt},[{market:'m1',spec:over,label:'Over 1,5 PT',
  odd:2.4,fair:.4,margin:.04,delta:.006,field:.38,trend:{}}]);
 assert.equal(s.level,'GOLD');assert.equal(s.policy,'SESSIONE_GIORNALIERA_20270101_V11');
 for(const spec of [{kind:'total',period:'ft',side:'under',line:2.5},{kind:'btts',period:'ft',side:'no'},
  {kind:'result',period:'ft',side:'x'},{kind:'total',period:'sh',side:'over',line:1.5}]){
  const bad={...a,spec,market:'bad'};
  assert.equal(run([bad]).current[role],undefined);
 }
});

test('Studio incomplete positive, Osservazione no signal',()=>{
 const cand=(spec,label,odd,fair,extra={})=>({market_id:label,spec,label,odd,fair,margin_pct:5,movement_pp:0,...extra});
 const pt={kind:'total',period:'ht',side:'over',line:1.5};
 const ggst={kind:'btts',period:'sh',side:'yes'};
 const st={kind:'total',period:'sh',side:'over',line:1.5};
 const res1={kind:'result',period:'ft',side:'1'};
 const board=()=>[cand(st,'Over 1,5 ST',1.9,.49),cand(ggst,'GG ST',2.9,.33),
  cand(res1,'1 FT',2.2,.44),cand(pt,'Over 1,5 PT',3.1,.31)];
 let r=judgeSession(board(),
  {pt_volatility:{both_drought:true,peak_teams:2,home:{drought:2,peak:true},away:{drought:1,peak:true}}});
 let alt=r.alternatives.find(x=>x.label==='Over 1,5 PT');
 assert.equal(alt.level,'STUDIO');
 assert.match(alt.reason,/^Da valutare/);
 assert.match(alt.reason,/Casa digiuno PT 2 gare/);
 assert.match(alt.reason,/Entrambe hanno già fatto partite con tanti gol/);
 r=judgeSession(board(),
  {pt_volatility:{both_drought:true,peak_teams:0,home:{drought:2,peak:false},away:{drought:1,peak:false}}});
 alt=r.alternatives.find(x=>x.label==='Over 1,5 PT');
 assert.equal(alt.level,'OSSERVAZIONE');
 assert.match(alt.reason,/^Non consigliata/);
 assert.match(alt.reason,/Nessuna storia con tanti gol/);
});

test('Brisbane V6: Over 2,5 FT 55% main first, combo reserved, contrary visible',()=>{
 const cand=(spec,label,odd,fair,extra={})=>({market_id:label,spec,label,odd,fair,margin_pct:5,movement_pp:0,campo:null,...extra});
 const r=judgeSession([
  cand({kind:'total',period:'ft',side:'over',line:2.5},'Over 2,5 FT',1.72,.55),
  cand({kind:'total',period:'sh',side:'over',line:1.5},'Over 1,5 ST',2.05,.46),
  cand({kind:'result',period:'ft',side:'1'},'1 FT',2.15,.44,{movement_pp:.8,margin_pct:4}),
  cand({kind:'btts',period:'sh',side:'yes'},'GG ST',3.25,.29),
  cand({kind:'result',period:'ft',side:'2'},'2 FT',3.1,.30,{movement_pp:-1.4}),
  cand({kind:'halves_total',period:'ft',side:'over',line:.5,extra:.5},'COMBO',1.85,.52,{margin_pct:10})],{});
 assert.deepEqual(r.selections.map(x=>x.label),['Over 2,5 FT','Over 1,5 ST','1 FT']);
 assert.ok(r.alternatives.some(x=>x.label==='COMBO'&&/^(Da valutare|Non consigliata)/.test(x.reason)));
 assert.ok(r.alternatives.some(x=>x.label==='2 FT'&&/segno contrario/.test(x.reason)));
});

test('Ritmo PT alto: PT choice visible',()=>{
 const cand=(spec,label,odd,fair)=>({market_id:label,spec,label,odd,fair,margin_pct:5,movement_pp:0});
 const r=judgeSession([
  cand({kind:'total',period:'sh',side:'over',line:1.5},'Over 1,5 ST',2,.47),
  cand({kind:'result',period:'ft',side:'1'},'1 FT',2.2,.44),
  cand({kind:'btts',period:'sh',side:'yes'},'GG ST',3,.31),
  cand({kind:'total',period:'ht',side:'over',line:1.5},'Over 1,5 PT',3.4,.27)],
  {pt_means_total:1.5});
 assert.equal(r.reading.label,'Ritmo PT alto');
 assert.ok([...r.selections,...r.alternatives].some(x=>x.label==='Over 1,5 PT'));
});

test('PT/ST V7: ST first, PT gate, Gold band, drought veto, weak shadow',()=>{
 const cand=(spec,label,odd,fair,extra={})=>({market_id:label,spec,label,odd,fair,margin_pct:5,movement_pp:0,...extra});
 const pt={kind:'total',period:'ht',side:'over',line:1.5};
 const st={kind:'total',period:'sh',side:'over',line:1.5};
 let r=judgeSession([cand(pt,'Over 1,5 PT',2.45,.42),cand(st,'Over 1,5 ST',1.85,.50)],{});
 assert.deepEqual(r.selections.map(x=>x.label),['Over 1,5 ST','Over 1,5 PT']);
 assert.equal(r.selections[1].pt_st.main_allowed,true);
 r=judgeSession([cand(pt,'Over 1,5 PT',2.65,.37),cand(st,'Over 1,5 ST',1.9,.49)],{});
 assert.deepEqual(r.selections.map(x=>x.label),['Over 1,5 ST']);
 assert.equal(r.alternatives[0].label,'Over 1,5 PT');
 assert.match(r.alternatives[0].reason,/secondo tempo più probabile/);
 assert.doesNotMatch(r.alternatives[0].reason,/punti|regola/);
 const bothPeak={pt_volatility:{both_drought:true,peak_teams:2,
  home:{drought:2,peak:true},away:{drought:1,peak:true}}};
 r=judgeSession([cand(pt,'Over 1,5 PT',2.5,.38),cand(st,'Over 1,5 ST',1.9,.49)],bothPeak);
 assert.equal(r.alternatives[0].level,'GOLD');
 r=judgeSession([cand(pt,'Over 1,5 PT',3.1,.31)],bothPeak);
 assert.equal(r.level,'BLU');
 r=judgeSession([cand(pt,'Over 1,5 PT',2.5,.38)],
  {pt_volatility:{both_drought:false,peak_teams:0,
   home:{drought:3,peak:false},away:{drought:0,peak:false}},
   fav_vulnerable:true,favorite_movement_pp:1.4});
 assert.equal(r.level,'BLU');assert.deepEqual(r.selections[0].relations,[]);
 assert.match(r.selections[0].reason,/Casa digiuno PT 3 gare/);
 assert.doesNotMatch(r.selections[0].reason,/promozione/);
 r=judgeSession([cand(pt,'Over 1,5 PT',2.8,.34)],
  {pt_volatility:{both_drought:false,peak_teams:0,
   home:{drought:1,peak:false},away:{drought:0,peak:false}}});
 const arm=r.shadow.arms.find(a=>a.arm==='digiuno_debole_quota_260_299');
 assert.equal(arm.selection.label,'Over 1,5 PT');assert.equal(arm.recording_only,true);
 assert.equal(r.level,'BLU');
 // 31/12 visible PT/ST + cup final coherence, no penalty.
 const plain=judgeSession([cand(pt,'Over 1,5 PT',2.4,.40)],{});
 r=judgeSession([cand(pt,'Over 1,5 PT',2.4,.40)],
  {lambda_pt:.7,lambda_st:1.5,lambda_home:{pt:.6,st:.4},
   lambda_away:{pt:.1,st:1.1},competition_type:'Cup',round:'Final'});
 assert.equal(r.selections[0].fair,plain.selections[0].fair);
 assert.equal(r.selections[0].level,'STUDIO');
 assert.match(r.selections[0].reason,/Squadre con tempi gol diversi/);
 assert.match(r.reading.text,/Finale di coppa, prudenza/);
 const over25={kind:'total',period:'ft',side:'over',line:2.5};
 r=judgeSession([cand(pt,'Over 1,5 PT',2.5,.38),cand(over25,'Over 2,5 FT',1.9,.50)],
  {lambda_pt:.7,lambda_st:1.5,lambda_home:{pt:.6,st:.4},
   lambda_away:{pt:.1,st:1.1},competition_type:'Cup',round:'Final',
   pt_volatility:{both_drought:true,peak_teams:2,
    home:{drought:2,peak:true},away:{drought:1,peak:true}}});
 assert.deepEqual(r.selections.map(x=>x.label),['Over 2,5 FT']);
 assert.equal(r.alternatives[0].level,'STUDIO');
 assert.deepEqual(r.alternatives[0].relations,[]);
 assert.equal(r.shadow.context.st_heavy_extreme,true);
 assert.equal(r.shadow.context.mismatch_strong,true);
 assert.equal(r.shadow.context.cup_final,true);
 for(const arm of ['over15_pt_st_heavy_extremo','over15_pt_mismatch_pt_st',
  'over15_pt_finale_coppa']){
  const found=r.shadow.arms.find(a=>a.arm===arm);
  assert.equal(found.selection.label,'Over 1,5 PT');
  assert.equal(found.recording_only,true);}
 r=judgeSession([cand(pt,'Over 1,5 PT',2.4,.40)],
  {competition_type:'Cup',round:'Semi-finals'});
 assert.equal(r.shadow.context.cup_final,false);
 assert.equal(plain.shadow.context.pt_share,null);
});

test('Open match 1/1/2027 Western: not three Under mains',()=>{
 const cand=(spec,label,odd,fair)=>({market_id:label,spec,label,odd,fair,margin_pct:5,movement_pp:0});
 const board=()=>[
  cand({kind:'total',period:'ft',side:'under',line:3.5},'Under 3,5 FT',1.76,.55),
  cand({kind:'total',period:'ht',side:'under',line:1.5},'Under 1,5 PT',1.80,.52),
  cand({kind:'total',period:'ft',side:'over',line:3.5},'Over 3,5 FT',2.19,.44),
  cand({kind:'total',period:'sh',side:'under',line:1.5},'Under 1,5 ST',2.22,.43),
  cand({kind:'total',period:'ht',side:'over',line:1.5},'Over 1,5 PT',2.20,.43)];
 let r=judgeSession(board(),{ft_means_total:3.25,pt_means_total:1.05,
  lambda_pt:1.05,lambda_st:1.72,lambda_ft:2.77,
  lambda_home:{pt:.75,st:.65},lambda_away:{pt:.30,st:1.07}});
 assert.equal(r.policy,'SESSIONE_GIORNALIERA_20270101_V11');
 assert.equal(r.reading.open,true);assert.equal(r.reading.open_applied,true);
 assert.deepEqual(r.selections.map(x=>x.label),['Under 1,5 PT','Over 3,5 FT']);
 assert.equal(r.selections[1].reason,'Partita aperta');
 const alts=Object.fromEntries(r.alternatives.map(x=>[x.label,x]));
 assert.equal(alts['Under 3,5 FT'].level,'STUDIO');
 assert.match(alts['Under 3,5 FT'].reason,/partita aperta, Under in alternativa/);
 assert.match(alts['Under 1,5 ST'].reason,/partita aperta, Under in alternativa/);
 assert.equal(alts['Over 1,5 PT'].level,'STUDIO');
 assert.match(alts['Over 1,5 PT'].reason,/Squadre con tempi gol diversi/);
 // Balanced and closed variants keep probability order, with the
 // more probable alternative reason written.
 for(const ctx of [{ft_means_total:2.6,lambda_pt:1.1,lambda_st:1.4,field_verdict:'NEUTRA'},
                   {ft_means_total:1.9,lambda_pt:.8,lambda_st:1.2,field_verdict:'GARA_CHIUSA'}]){
  r=judgeSession(board(),ctx);
  assert.equal(r.reading.open,false);assert.equal(r.reading.open_applied,false);
  assert.deepEqual(r.selections.map(x=>x.label),
   ['Under 3,5 FT','Under 1,5 PT','Under 1,5 ST']);
  assert.equal(r.alternatives[0].label,'Over 3,5 FT');
  assert.match(r.alternatives[0].reason,/incoerente con le principali/);}
 // No Goal swap parity.
 r=judgeSession([
  cand({kind:'btts',period:'ft',side:'no'},'No Goal FT',1.76,.55),
  cand({kind:'total',period:'ht',side:'under',line:1.5},'Under 1,5 PT',1.80,.52),
  cand({kind:'btts',period:'ft',side:'yes'},'GG FT',2.19,.44),
  cand({kind:'total',period:'sh',side:'under',line:1.5},'Under 1,5 ST',2.22,.43)],
  {ft_means_total:3.1,lambda_ft:2.8});
 assert.deepEqual(r.selections.map(x=>x.label),['Under 1,5 PT','GG FT']);
 assert.match(r.alternatives.find(x=>x.label==='No Goal FT').reason,
  /partita aperta, No Goal in alternativa/);
});

test('Open match inputs parity: FT means and lambda',()=>{
 const means={home:{ft:{trimmed_scored:1.8,trimmed_conceded:1.2,trimmed_sample:6}},
  away:{ft:{trimmed_scored:1.5,trimmed_conceded:1.7,trimmed_sample:6}}};
 assert.equal(ftMeansTotal(means),3.1);
 means.away.ft.trimmed_sample=2;assert.equal(ftMeansTotal(means),null);
 assert.equal(openMatchContext({ft_means_total:3.25}).open,true);
 assert.equal(openMatchContext({lambda_pt:1.05,lambda_st:1.72}).open,true);
 assert.equal(openMatchContext({ft_means_total:2.6,lambda_ft:2.5,
  field_verdict:'NEUTRA'}).open,false);
});

test('Ritmo PT alto 1/1/2027 Wellington: Over PT main Studio',()=>{
 const cand=(spec,label,odd,fair)=>({market_id:label,spec,label,odd,fair,margin_pct:5,movement_pp:0});
 const board=(underFair=.52,overFair=.44)=>[
  cand({kind:'total',period:'ht',side:'under',line:1.5},'Under 1,5 PT',1.80,underFair),
  cand({kind:'total',period:'ft',side:'under',line:3.5},'Under 3,5 FT',1.88,.51),
  cand({kind:'result',period:'ft',side:'1'},'1 FT',2.05,.48),
  cand({kind:'total',period:'ft',side:'over',line:3.5},'Over 3,5 FT',2.08,.45),
  cand({kind:'total',period:'ht',side:'over',line:1.5},'Over 1,5 PT',2.10,overFair)];
 // Real board 1/1/2027 22:51: card media PT 1,50, lambda PT 1,33,
 // PT/ST coherence note present; card media governs the swap.
 const ctx={ft_means_total:3.17,pt_means_total:1.50,
  lambda_pt:1.3333333333333333,lambda_st:1.0,
  lambda_ft:2.3333333333333335,lambda_home:{pt:1.0,st:.4},
  lambda_away:{pt:.3333333333333333,st:.6}};
 let r=judgeSession(board(),ctx);
 assert.equal(r.reading.label,'Ritmo PT alto');
 assert.ok(r.reading.coherence_notes.includes(
  'Squadre con tempi gol diversi'));
 assert.equal(r.reading.open,true);
 assert.equal(r.reading.ritmo_pt_applied,true);
 assert.deepEqual(r.selections.map(x=>x.label),
  ['1 FT','Over 3,5 FT','Over 1,5 PT']);
 assert.equal(r.selections[2].level,'STUDIO');
 assert.equal(r.selections[2].fair,.44);
 assert.deepEqual(r.selections[2].relations,[]);
 assert.match(r.selections[2].reason,/Da valutare · Ritmo PT alto/);
 const alts=Object.fromEntries(r.alternatives.map(x=>[x.label,x]));
 assert.equal(alts['Under 1,5 PT'].level,'STUDIO');
 assert.equal(alts['Under 1,5 PT'].fair,.52);
 assert.match(alts['Under 1,5 PT'].reason,/partita aperta, ritmo PT alto/);
 assert.notEqual(r.level,'GOLD');
 // Boundaries: below 40%, 13pp behind, not open, no Ritmo PT alto.
 r=judgeSession(board(.52,.39),ctx);
 assert.equal(r.reading.ritmo_pt_applied,false);
 r=judgeSession(board(.53,.40),ctx);
 assert.equal(r.reading.ritmo_pt_applied,false);
 r=judgeSession(board(),{ft_means_total:2.6,pt_means_total:1.50,lambda_ft:2.4});
 assert.equal(r.reading.open,false);
 assert.equal(r.reading.ritmo_pt_applied,false);
 r=judgeSession(board(),{ft_means_total:3.17,pt_means_total:1.20,lambda_ft:2.92});
 assert.equal(r.reading.open,true);
 assert.equal(r.reading.ritmo_pt_applied,false);
});
