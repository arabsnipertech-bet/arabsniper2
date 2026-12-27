// diag count 4 temporary 27/12/2026
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<4;i++)console.log('::error title=diagcount::x');console.log('::error title=diag browser_ranked_gold.cjs::'+String(e&&e.stack||e).replace(/%/g,'%25').replace(/\n/g,'|').slice(-2000));process.exit(1);});
const assert=require('node:assert/strict');
const path=require('node:path');
const {chromium}=require('playwright');
const roles=['most_probable','recommended_alternative','high_odds_shot'];
function fixture(n){
  const specs=[{kind:'total',period:'ft',side:'over',line:2.5},{kind:'btts',period:'ft',side:'yes'},{kind:'total',period:'ht',side:'over',line:1.5}];
  const choices=specs.map((spec,i)=>({market_id:JSON.stringify(spec),spec,label:['Over 2,5 FT','GG FT','Over 1,5 PT'][i],
    odd:1.82+i*.02,probability:.62-i*.03,ev:[.03,0,-.02][i],fair:.52,tier:'BLU',
    decision_origin:['PREVALENZA_MERCATO','CONVERGENZA_AB','PREVALENZA_CAMPO'][i],
    choice_explanation:{selection_reason:'La probabilità fair aumenta sulla stessa linea.',
      independent_tracks:{market:{state:['confirmed','confirmed','stable'][i],probability:[.56,.54,.51][i]},
        field:{state:['below_fair','price','price'][i],probability:[.52,.62,.56][i]}}},
    quote:{confirmation:'confirmed',quote_verified_at:'2026-12-15T12:00:00Z'}}));
  return {v7:{ranked_policy:'V7_TRIAD_RANKED_20261214',fixture_id:'751',captured_at:'2026-12-15T12:00:00Z',
    kickoff:'2026-12-15T16:00:00Z',statistics:{home_ft:1.8,away_ft:1.1,home_ht:.8,away_ht:.5},means:{home:{ht:{trimmed_scored:.9,trimmed_conceded:.4,drought:1,peak:true},st:{trimmed_scored:1.1,trimmed_conceded:.5},ft:{trimmed_scored:2,trimmed_conceded:.9}},away:{ht:{trimmed_scored:.6,trimmed_conceded:.7,drought:2,peak:true},st:{trimmed_scored:.7,trimmed_conceded:.9},ft:{trimmed_scored:1.3,trimmed_conceded:1.6}}},
    triad:Object.fromEntries(roles.map((r,i)=>[r,n?(i?{
      ...choices[0],market_id:JSON.stringify({kind:'total',period:'ft',side:'over',line:2.5+i}),
      spec:{kind:'total',period:'ft',side:'over',line:2.5+i},label:i===1?'Over 3,5 FT':'Over 4,5 FT',
      odd:i===1?2.3:4,probability:i===1?.45:.25,alternatives:[]
    }:{...choices[0],alternatives:choices.slice(1,n)}):{tier:'NO_BET',no_bet_reason:'Quota non confermata'}]))}};
}
async function render(page,view,fixture={fixture_id:'751',status_short:'NS'}){
 await page.evaluate(({view,fixture})=>{
  document.querySelector('#gold').innerHTML=window.ArabMatrix.triadPanel(view,true,{fixture});
 },{view,fixture});
}
async function verifyReadings(page){
 const view=fixture(1),pick=view.v7.triad.most_probable;
 const reason=page.locator('[data-v7-slot="most_probable"] .mx-choice-reason');
 pick.decision_origin='PREVALENZA_CAMPO';
 const tracks=pick.choice_explanation.independent_tracks;
 tracks.market={state:'reference',probability:.42};tracks.field={state:'price',probability:.58};
 await render(page,view);
 assert.match(await reason.innerText(),/quote suggeriscono una partita da pochi gol.*statistiche indicano una partita più aperta/i);
 pick.market_id=JSON.stringify({kind:'total',period:'ht',side:'under',line:1.5});
 await render(page,view);
 assert.match(await reason.innerText(),/almeno due gol nel primo tempo.*al massimo un gol nel primo tempo/);
 tracks.market.probability=.56;
 await render(page,view);
 assert.match(await reason.innerText(),/non mostrano una tendenza/);
 assert.doesNotMatch(await reason.innerText(),/stabil/i);
 pick.market_id=JSON.stringify({kind:'result',period:'ft',side:'2'});
 pick.decision_origin='PREVALENZA_MERCATO';
 tracks.market={state:'confirmed',probability:.27};tracks.field={state:'below_fair',probability:.22};
 pick.choice_explanation.field_verdict='APERTA_EQUILIBRATA';
 await render(page,view);
 assert.match(await reason.innerText(),/vittoria degli ospiti.*gara equilibrata/);
 assert.doesNotMatch(await reason.innerText(),/favorit/i);
 pick.decision_origin='CONVERGENZA_AB';pick.probability=.27;pick.label='2 FT';
 tracks.field={state:'price',probability:.3};
 await render(page,view,{fixture_id:'751',status_short:'FT',result:{status:'FT',home_ft:1,away_ft:3,home_ht:0,away_ht:1}});
 const resultPane=page.locator('[data-v7-slot="most_probable"] [data-choice-pane]:visible');
 assert.equal(await resultPane.getByRole('meter').getAttribute('aria-valuetext'),'27,0%');
 assert.match(await resultPane.innerText(),/27,0%.*mercato si orienta verso la vittoria degli ospiti.*✓ VINTA/s);
 pick.decision_origin='PREVALENZA_MERCATO';
 pick.quote.confirmation='unconfirmed';
 await render(page,view);
 assert.match(await reason.innerText(),/quota.*attende conferma/i);
 pick.quote.confirmation='confirmed';
 delete pick.choice_explanation;
 delete view.v7.ranked_policy;
 const historic=await page.evaluate(v=>window.ArabMatrix.triadPanel(v,false,{gold_triad_layout:'ranked',fixture:{status_short:'FT'}}),view);
 assert.match(historic,/La scelta si basa sulle quote di mercato/);
 view.v7.ranked_policy='V7_TRIAD_RANKED_20261214';
 const meter=page.locator('[data-v7-slot="most_probable"] meter');
 for(const p of [0,1,null,1.2]){
  pick.probability=p;
  await render(page,view);
  if(p===0||p===1)assert.equal(await meter.evaluate(el=>el.value),p);
  else{assert.equal(await meter.count(),0);assert.match(await page.locator('[data-v7-slot="most_probable"]').innerText(),/Probabilità stimata non disponibile/);}
 }
}
async function run(){
 const browser=await chromium.launch({executablePath:process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH||process.env.CHROMIUM_PATH});
 try{
  for(const width of [390,1280]){
   const page=await browser.newPage({viewport:{width,height:820},hasTouch:true,reducedMotion:'reduce'});
   await page.clock.setFixedTime(new Date('2026-12-15T12:05:00Z'));
   await page.setContent('<body class="cockpit" data-gold-ui="2026-11"><main class="mx-compact"><section class="mx-compact-triad" id="gold"></section></main></body>');
   for(const asset of ['lateral-matrix.css','gold-explorer-cockpit.css'])await page.addStyleTag({path:path.resolve('web',asset)});
   for(const asset of ['competition-scope.js','gold-explorer-qualification.js','lateral-matrix.js'])
    await page.addScriptTag({path:path.resolve('web',asset)});
   for(const count of [0,1,2,3]){
    const finished={fixture_id:'751',status_short:'FT',result:{status:'FT',home_ft:3,away_ft:0,home_ht:1,away_ht:0}};
    await render(page,fixture(count),finished);
    const slots=page.locator('.mx-ranked-board > li'), slot=slots.first();
    assert.equal(await slots.count(),3);
    if(!count){assert.match(await slot.innerText(),/NO BET.*Quota non confermata/s);assert.equal(await slot.locator('meter').count(),0);continue;}
    const panes=slot.locator('[data-choice-pane]:visible'), next=slot.locator('[data-choice-step="1"]');
    assert.equal(await panes.count(),1);assert.equal(await next.count(),Number(count>1));
    assert.match(await panes.innerText(),/Over 2,5 FT/);
    assert.match(await panes.locator('.mx-choice-reason').innerText(),/almeno tre gol in partita.*meno peso/);
    assert.equal(await panes.getByRole('meter').getAttribute('aria-valuetext'),'62,0%');
    assert.equal(await slots.locator('meter:visible').count(),3);
    assert.equal(await panes.getByText('✓ VINTA').evaluate(el=>getComputedStyle(el).color),'rgb(220, 252, 231)');
    assert.doesNotMatch(await panes.innerText(),/probabilità fair|soglia di pareggio/i);
    await panes.locator('summary').click();assert.match(await panes.innerText(),/P fair.*1\/Q.*EV/s);
    assert.match(await panes.innerText(),/probabilità fair aumenta/);await panes.locator('summary').click();
    if(count>1){
     const height=await slot.evaluate(el=>el.clientHeight);
     assert.match(await next.innerText(),/2ª scelta/);await next.click();
     assert.match(await panes.innerText(),/GG FT.*Convergenza.*entrambe le squadre a segno.*EV neutro/s);
     assert.doesNotMatch(await panes.innerText(),/λ PT/);
     assert.equal(await page.locator('.mx-match-means').count(),1);
     assert.match(await page.locator('.mx-match-means').innerText(),/Media PT Casa 0,80 · Trasferta 0,50 · Totale 1,30[\s\S]*Media ST[\s\S]*Media FT Casa 1,80 · Trasferta 1,10 · Totale 2,90[\s\S]*Attesi λ Campo PT 1,30 · FT 2,90[\s\S]*Digiuno PT[\s\S]*Picco entrambe/);
     assert.equal(await panes.getByRole('meter').getAttribute('aria-valuetext'),'59,0%');
     assert.equal(await panes.getByText('✕ PERSA').evaluate(el=>getComputedStyle(el).color),'rgb(254, 226, 226)');
     assert.equal(await slot.evaluate(el=>el.clientHeight),height);
     assert.match(await slots.nth(1).locator('[data-choice-pane]:visible').innerText(),/Over 3,5 FT/);
     if(count===3){
      await slot.evaluate(el=>{for(const [name,x] of [['touchstart',220],['touchend',60]]){
       const event=new Event(name,{bubbles:true});Object.defineProperty(event,'changedTouches',{value:[{clientX:x,clientY:120}]});el.dispatchEvent(event);}});
      assert.match(await panes.innerText(),/Over 1,5 PT.*Campo.*Osservazione/s);
      assert.match(await panes.locator('.mx-choice-reason').innerText(),/almeno due gol nel primo tempo.*stabile/);
      assert.equal(await panes.getByRole('meter').getAttribute('aria-valuetext'),'56,0%');
     }
     await next.focus();await page.keyboard.press('ArrowRight');assert.match(await panes.innerText(),/Over 2,5 FT/);
    }
    assert.doesNotMatch(await slot.innerText(),/propost[ae] precedent/i);
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
   }
   const reddis=fixture(3), lead=reddis.v7.triad.most_probable;
   const total=(side,p)=>({...lead,alternatives:[],market_id:JSON.stringify({kind:'total',period:'ht',side,line:1.5}),
     label:side+' 1,5 PT',probability:p});
   reddis.v7.triad.most_probable={...total('under',.561),alternatives:[total('over',.50),{...lead.alternatives[0],probability:.439}]};
   await render(page,reddis);
   assert.equal(await page.locator('[data-v7-slot="most_probable"] [data-choice-pane]').count(),1);
   await verifyReadings(page);
   {
    const sample=fixture(1);
    sample.v7.decision_paths={market:{favorite:{side:'2',odd:1.12}}};
    Object.assign(sample.v7.statistics,{home_ft:1.28,away_ft:1.45});
    Object.assign(sample.v7.triad.most_probable,{two_engines:{label_id:'both'},probability:.314});
    await render(page,sample);
    assert.equal(await page.locator('[data-favorite-gap]').count(),1);
    assert.match(await page.locator('[data-v7-slot="most_probable"]').innerText(),/Stima gol da verificare.*50%/);
   }
   await page.evaluate(()=>{
    document.body.innerHTML='<main id="app"><article class="mx-card mx-compact" data-live-fixture="42"><ul class="mx-ranked-board" data-scan="scan" data-ko="2026-12-15T12:30:00Z" data-means="{&quot;home&quot;:{&quot;ht&quot;:{&quot;trimmed_scored&quot;:0.7,&quot;trimmed_conceded&quot;:0.4,&quot;drought&quot;:1,&quot;peak&quot;:true},&quot;st&quot;:{&quot;trimmed_scored&quot;:1,&quot;trimmed_conceded&quot;:1},&quot;ft&quot;:{&quot;trimmed_scored&quot;:1.7,&quot;trimmed_conceded&quot;:1.4}},&quot;away&quot;:{&quot;ht&quot;:{&quot;trimmed_scored&quot;:0.6,&quot;trimmed_conceded&quot;:0.5,&quot;drought&quot;:1,&quot;peak&quot;:false},&quot;st&quot;:{&quot;trimmed_scored&quot;:1,&quot;trimmed_conceded&quot;:1},&quot;ft&quot;:{&quot;trimmed_scored&quot;:1.6,&quot;trimmed_conceded&quot;:1.5}}}"></ul></article></main>';
    const at=Date.now(),ko=Date.parse('2026-12-15T12:30:00Z');
    const pick=i=>({label:'Linea '+i,tier:'GOLD',reason:'Motivo '+i,probability:.6,odd:2,ev:.2,
      field:.58,fair:.48,margin:.04,oci:20+i,delta:.01,provider:at,spec:{period:i===2?'ht':'ft'}});
    const decision={captured:'scan',changes:[],current:{most_probable:pick(1)},alternatives:{most_probable:[pick(2),pick(3)]}};
    window.fetch=async()=>({ok:true,json:async()=>({schema_version:1,enabled:true,fixtures:{},proximity:{42:{at,ko,decision,slot:30,choices:[]}}})});
   });
   await page.addScriptTag({path:path.resolve('web','live-scores.js')});
   await page.evaluate(()=>window.ArabLive.poll());
   const live=page.locator('[data-dynamic] li').first();
   await live.getByRole('button',{name:'Scelta successiva'}).click();
   await live.locator('summary').click();
   assert.match(await live.innerText(),/2ª di 3.*Linea 2.*Motivo 2.*Campo.*Mercato.*Aggio.*OCI 22/s);
   assert.doesNotMatch(await live.innerText(),/λ PT/);
   assert.equal(await page.locator('.mx-match-means').count(),1);
   assert.match(await page.locator('.mx-match-means').innerText(),/Media PT[\s\S]*Media ST[\s\S]*Media FT[\s\S]*Digiuno PT[\s\S]*Picco/);
   await live.getByRole('button',{name:'Scelta successiva'}).click();
   assert.match(await live.innerText(),/Linea 3.*Motivo 3/s);
   assert.equal(await page.locator('[data-fast-archive]').count(),1);
   const html=require('node:fs').readFileSync('web/gold-dashboard-live.html','utf8');
   const controls=html.slice(html.indexOf('<section id="goldQuick"'),html.indexOf('<details id="goldShortlist"'));
   await page.setContent('<body class="gold-snella"><main id="app">'+controls+'<div id="matchResearch"><section class="mx-dashboard"></section></div></main></body>');
   await page.addStyleTag({content:html.split('<style id="gold-snella-v1">')[1].split('</style>')[0]});
   await page.evaluate(()=>{
     window.currentPayload={gold_triad_layout:'ranked',matches:['1H','FT','NS'].map((status_short,i)=>({fixture:{fixture_id:i+1,status_short,match:['Napoli Roma','Lazio Bari','Torino Milan'][i],league:i===1?'Serie B':'Serie A'}}))};
     window.contextFixture=m=>m.fixture;
     window.contextLiveView=()=>({stale:true});
     window.contextState=m=>({FT:'finished',NS:'upcoming','1H':'live'})[m.fixture.status_short];
     document.querySelector('.mx-dashboard').innerHTML=currentPayload.matches.map(({fixture:f})=>'<article class="mx-card" data-live-fixture="'+f.fixture_id+'">'+f.match+'</article>').join('');
   });
   await page.addScriptTag({content:html.slice(html.indexOf('const qFilter='),html.indexOf("let contextStateFilter='all'"))+'\nupdateQuick();'});
   const visible=page.locator('.mx-card:visible');
   for(const [phase,n] of [['live',1],['finished',1],['upcoming',1],['all',3]]){
    await page.locator('[data-qphase="'+phase+'"]').click();assert.equal(await visible.count(),n);
   }
   // A delayed live observation stays in Live and is labelled as stale.
   await page.locator('[data-qphase="live"]').click();
   assert.equal(await visible.count(),1);
   assert.match(await page.locator('#goldQuickStatus').innerText(),/live con ultimo stato da aggiornare/);
   await page.locator('[data-qphase="all"]').click();
   await page.locator('#goldQuery').fill('serie a');assert.equal(await visible.count(),2);
   await page.locator('#goldQuery').fill('napoli');assert.equal(await visible.innerText(),'Napoli Roma');
   await page.locator('[data-qphase="live"]').click();
   await page.evaluate(()=>{currentPayload.matches[0].fixture.status_short='FT';updateQuick()});
   assert.equal(await visible.count(),0);
   await page.locator('[data-qphase="finished"]').click();assert.equal(await visible.innerText(),'Napoli Roma');
   await page.close();
  }
  console.log('PASS Gold ranked board: 0/1/2/3, desktop 1280 and mobile 390, arrows, touch, keyboard and stable height');
 }finally{await browser.close();}
}
run().catch(e=>{console.error(e);process.exitCode=1;});
