// diag count 5 test_gold_qualification.cjs temporary
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<5;i++)console.log('::error title=diagcount::x');process.exit(1);});
const assert=require('node:assert/strict');
const {describe,render,marketGap,priceMetrics,ociReading}=require('../web/gold-explorer-qualification.js');
assert.equal(describe({ev:.4,calibrated:.9}),null,'Numbers never manufacture qualification');
const q={qualification_type:'study',observation_only:true,qualification_reasons:['ev_low_negative','study_only']};
const pick={calibrated:.459,ev:-.03,features:{margin_pct:5.2},confirmation:q};
const before=JSON.stringify(pick),context={statistics:{home_ht:.9,away_ht:.78},spec:{kind:'total',period:'ht'}};
const explained=describe(pick,context);
assert.equal(explained.summary,'λ stat PT 1,68 · P V7 45,9% · EV -3,0%');
assert.equal(explained.facts.length,3);assert(!/triade|modello|scelta|scenario|osservazione/i.test(explained.summary));
assert(explained.detail.includes('scenario prudente negativo'));
assert.equal(JSON.stringify(pick),before);
const saved={...pick,selection_facts:{kind:'total',period:'ht',lambda_home:.9,lambda_away:.78,margin_pct:5.2}};
assert.equal(describe(saved).summary,explained.summary,'Explorer and Gold show the same saved figures');
const flowing={...saved,confirmation:{...q,flow_confirmed:true,opening_delta_pct:-3.2}};
assert.equal(describe(flowing).summary,explained.summary,'Flow does not replace the event probability or original EV');
const value={probability:.204,ev:.059,confirmation:{observation_only:false,value_qualified:true}};
assert.equal(describe(value).summary,'P V7 20,4% · EV +5,9%');
const recovery={ev:-.06,confirmation:{observation_only:false,statistical_recovery:true}};
assert(describe(recovery).detail.includes('-6,0%'));assert(describe(recovery).summary.includes('EV -6,0%'));
assert.equal(describe({confirmation:{observation_only:true,value_qualified:true}}).type,'observation');
assert.equal(render({confirmation:{qualification_type:'<img src=x>'}}),'');
assert(!render(pick,context).includes('open>'));
assert(render(pick,context).includes('<strong class="v7-qualification-label">Perché questa scelta</strong>'));
assert(render(value).includes('<strong class="v7-qualification-label">Perché questa scelta</strong>'));
assert(!render(value).includes('Dati e limiti'));assert(!render(pick,context).includes('scenario prudente'));
assert(render(pick,context).includes('EV -3,0%'),'Negative EV remains visible as a number');
assert(require('../web/gold-explorer-qualification.js').help().includes('l’EV è +5%'));
assert.equal(describe(recovery).label,'Recupero statistico');
assert(!render(pick,context).includes('<strong class="v7-qualification-label">Valore documentato</strong>'));
assert.equal(describe({...value,confirmation:{observation_only:true,value_qualified:true}}).label,'Osservazione');
const trace={evidence_protocol:'V7_RESEARCH_TRACE_20261125_V1',period:'ht',sample_home:0,sample_away:4,without_peak:null,paired_books:0,agreeing_books:null};
const measured={...saved,selection_facts:{...saved.selection_facts,...trace}};
assert.equal(describe(measured).summary,explained.summary,'More trace never changes the three numerical references');
assert(describe(measured).detail.includes('Campioni PT: casa 0, ospite 4'));
assert(describe(measured).detail.includes('Tenuta senza picco: non registrata'));
assert(describe(measured).detail.includes('Bookmaker confrontabili: 0; concordi: non registrato'));
assert.equal(describe(measured).detail,describe(pick,{...context,evidence_protocol:trace.evidence_protocol,evidence:{sample_sizes:{home:{for_ht:0},away:{for_ht:4}},without_peak:null,flow_fields:{paired_books:0,agreeing_books:null}}}).detail,'Same saved trace in Gold and Explorer');
assert(describe({...measured,selection_facts:{...measured.selection_facts,without_peak:false}}).detail.includes('Tenuta senza picco: non verificata'));
assert.equal(describe({...saved,ev:null,features:{margin_pct:0},selection_facts:{...saved.selection_facts,margin_pct:null}}).summary,'λ stat PT 1,68 · P V7 45,9% · Aggio 0,0%');
const under={probability:.47564,odd:2.24,ev:.47564*2.24-1,
 selection_facts:{kind:'total',period:'ft',lambda_home:1.30,lambda_away:1.16},
 confirmation:{qualification_type:'documented_value',observation_only:false}};
const underBefore=JSON.stringify(under);
assert.equal(describe(under).summary,'λ stat FT 2,46 · P V7 47,6% · EV +6,5%');
assert.equal(JSON.stringify(under),underBefore,'Distinguishing sources never changes the saved estimates');
console.log('Compact saved facts: three numbers, period lambda, probability, margin/movement, exact status and original EV in details.');

const {proposalLabel}=require('../web/gold-explorer-qualification.js');
for(const [side,expected] of [['home','1 FT'],['away','2 FT']]){
 const spec={kind:'handicap',period:'ft',side,line:-.5};
 assert.equal(proposalLabel('AH',spec),expected);
 for(const line of [-1,-.25,0,.5])assert.equal(proposalLabel('AH',{...spec,line}),null);
 assert.equal(proposalLabel('AH',{...spec,period:'ht'}),null);
}
assert.equal(proposalLabel('GG FT',{kind:'btts'}),'GG FT');

const binary={kind:'total',period:'ft',side:'over',line:2.5};
const quarterLine={...binary,kind:'asian_total',line:2.25};
for(const role of ['most_probable','recommended_alternative','high_odds_shot']){
 const signal=marketGap(role,.49,47,2,binary);
 assert.match(signal,/data-tone="amber".*vs Mercato \+2,0 pp/);
 assert.match(signal,/P V7 al pareggio o sotto il pareggio/);
 assert.match(marketGap(role,.50,48,2,binary),/data-tone="amber"/);
 assert.match(marketGap(role,.51,49,2,binary),/data-tone="green"/);
 assert.match(marketGap(role,.51,49,2,quarterLine),/data-tone="amber"/);
 assert.doesNotMatch(marketGap(role,.51,49,null,binary),/data-tone="green"/);
}
assert.match(priceMetrics(.49,2,7,binary),/data-below-parity.*vs Pareggio -1,0 pp · soglia 50,0%/);
assert.match(priceMetrics(.49,2,7,binary),/data-margin-friction.*Aggio 7,0% · oltre 6,5%/);
assert.doesNotMatch(priceMetrics(.49,2,6.5,binary),/data-margin-friction/);
assert.match(priceMetrics(.49,2,6.51,binary),/data-margin-friction.*Aggio &gt; 6,5%/);
assert.match(priceMetrics(.49,2,0,binary),/Aggio 0,0%/);
assert.match(priceMetrics(.49,2,7,quarterLine),/vs Pareggio —/);
assert.doesNotMatch(priceMetrics(.49,2,7,quarterLine),/soglia 50/);
assert.match(priceMetrics(.49,null,null,binary),/Aggio —/);
assert.equal(ociReading(23,'current'),'+23,0 · aggiornato');
assert.equal(ociReading(0,'neutral'),'0 · neutro');
assert.equal(ociReading(null,'missing'),'mancante');
assert.equal(ociReading(null,'historical',23),'23,0 · storico');
