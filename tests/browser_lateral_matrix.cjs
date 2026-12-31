// End-to-end UI on synthetic backend output. No account or provider calls.
const {chromium}=require('playwright');
const fs=require('node:fs'),assert=require('node:assert/strict'),cp=require('node:child_process');
async function matrixPage(browser,payload,options={}){
 const page=await browser.newPage(options);await page.route('**/*',r=>r.abort());
 await page.setContent(fs.readFileSync('web/gold-dashboard-live.html','utf8'));
 await page.addStyleTag({content:fs.readFileSync('web/lateral-matrix.css','utf8')});
 await page.addStyleTag({content:fs.readFileSync('web/gold-explorer-cockpit.css','utf8')});
 for(const name of ['competition-scope.js','gold-explorer-qualification.js','lateral-matrix.js','live-scores.js'])
  await page.addScriptTag({content:fs.readFileSync('web/'+name,'utf8')});
 const consoleErrors=[];
 page.on('console',msg=>{if(msg.type()==='error')consoleErrors.push(msg.text());});
 page.on('pageerror',error=>consoleErrors.push(error.message));
 page.__consoleErrors=consoleErrors;
 await page.evaluate(p=>{document.getElementById('app').hidden=false;document.getElementById('loginOverlay').classList.remove('show');currentPayload=p;renderMatchResearch(p)},payload);
 return page;
}
async function verifyCachedRelease(browser,payload){
 const http=require('node:http'),requests=[];
 const html=fs.readFileSync('web/gold-dashboard-live.html','utf8');
 const script=html.match(/<script src="(\/lateral-matrix\.js[^\"]*)"><\/script>/)[1];
 const assets=new Set(['gold-explorer-qualification.js','vendor/fflate-0.8.2.js','competition-scope.js','statistics-first.js','statistics-first.css','lateral-matrix.js','lateral-matrix.css','live-scores.js']);
 const oldScript='/lateral-matrix.js?v=5.10';
 const server=http.createServer((req,res)=>{
  requests.push(req.url);
  const url=new URL(req.url,'http://127.0.0.1');
  res.setHeader('Cache-Control','no-store');
  if(url.pathname==='/prime-cached-v6'){
   res.setHeader('Content-Type','text/html; charset=utf-8');
   return res.end('<!doctype html><script src="'+oldScript+'"></script>');
  }
  if(req.url===oldScript){
   res.setHeader('Cache-Control','public, max-age=31536000');
   res.setHeader('Content-Type','text/javascript');
   return res.end('window.ArabMatrix={POLICY:"gold-goals-v6",SCOPE:"gold-senior-whitelist-v2"};');
  }
  if(url.pathname==='/gold-dashboard-live'){
   res.setHeader('Content-Type','text/html; charset=utf-8');return res.end(html);
  }
  if(url.pathname==='/api/auth/session'){
   // Keep the initial session check in flight long enough to prove the
   // login interaction waits for it instead of racing its error message.
   return setTimeout(()=>{res.setHeader('Content-Type','application/json');res.end('{"active":false}');},300);
  }
  if(url.pathname==='/api/auth/request-code'){
   res.setHeader('Content-Type','application/json');return res.end(JSON.stringify({challenge:'a'.repeat(64)}));
  }
  if(url.pathname==='/api/auth/verify-code'){
   let body='';req.on('data',part=>body+=part);req.on('end',()=>{const valid=JSON.parse(body).code==='123456';res.statusCode=valid?200:400;res.setHeader('Content-Type','application/json');res.end(JSON.stringify(valid?{active:true}:{error:'Codice errato, scaduto o già utilizzato.'}));});return;
  }
  const file=url.pathname.slice(1);
  if(assets.has(file)){
   res.setHeader('Content-Type',file.endsWith('.css')?'text/css':'text/javascript');
   if(file==='lateral-matrix.js')res.setHeader('Cache-Control','no-cache, must-revalidate');
   return res.end(fs.readFileSync('web/'+file));
  }
  res.statusCode=404;res.end();
 });
 await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
 const origin='http://127.0.0.1:'+server.address().port,page=await browser.newPage();
 try{
  // Real HTTP cache, with no route interception or direct script injection.
  await page.goto(origin+'/prime-cached-v6');
  await page.waitForFunction(()=>window.ArabMatrix&&ArabMatrix.POLICY==='gold-goals-v6');
  await page.goto(origin+'/prime-cached-v6?second=1');
  await page.waitForFunction(()=>window.ArabMatrix&&ArabMatrix.POLICY==='gold-goals-v6');
  assert.equal(requests.filter(url=>url===oldScript).length,1,'Previous bundle is genuinely cached');
  assert.equal(await page.evaluate(()=>ArabMatrix.POLICY),'gold-goals-v6');
  await page.goto(origin+'/gold-dashboard-live');
  await page.waitForFunction(()=>window.ArabMatrix&&ArabMatrix.POLICY==='gold-goals-v6.1');
  assert.equal(await page.evaluate(()=>ArabMatrix.POLICY),'gold-goals-v6.1','Production HTML must replace the cached client');
  assert.equal(await page.evaluate(()=>ArabMatrix.SCOPE),payload.gold_scope.policy_id);
  assert.equal(requests.filter(url=>url===script).length,1,'Current content-versioned bundle requested');
  // Synthetic email flow on this local server: no real email or entitlement changes.
  // The initial inactive-session response must settle before requesting a
  // code; otherwise it can overwrite the code-sent status and error fields.
  await page.waitForFunction(()=>document.getElementById('loginError').textContent.includes('accesso non risulta attivo'));
  await page.evaluate(()=>{window.showApplication=()=>{window.loginVerified=true;};});
  await page.fill('#loginEmail','reader@example.com');
  await page.click('#loginButton');
  await page.waitForFunction(()=>!document.getElementById('loginCode').hidden);
  await page.waitForFunction(()=>document.getElementById('loginStatus').textContent.includes('reader@example.com'));
  await page.waitForFunction(()=>document.getElementById('resendCode').disabled);
  assert((await page.locator('#loginStatus').textContent()).includes('reader@example.com'));
  assert.equal(await page.locator('#loginError').textContent(),'');
  assert(await page.locator('#resendCode').isDisabled());
  await page.waitForFunction(()=>getComputedStyle(document.getElementById('loginButton')).backgroundColor==='rgb(232, 199, 131)');
  assert.equal(await page.locator('#loginButton').evaluate(el=>getComputedStyle(el).backgroundColor),'rgb(232, 199, 131)','Login action keeps its gold contrast despite shared dashboard styles');
  fs.mkdirSync('test-artifacts',{recursive:true});
  await page.setViewportSize({width:390,height:844});
  await page.screenshot({path:'test-artifacts/gold-login-code-mobile.png',fullPage:true});
  assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'Login fits mobile width');
  await page.fill('#loginCode','000000');await page.click('#loginButton');
  await page.waitForFunction(()=>document.getElementById('loginError').textContent.includes('Codice errato'));
  await page.fill('#loginCode','123456');await page.click('#loginButton');
  await page.waitForFunction(()=>window.loginVerified===true);
  await page.setViewportSize({width:1280,height:900});
  await page.evaluate(p=>{document.getElementById('app').hidden=false;document.getElementById('loginOverlay').classList.remove('show');currentPayload=p;renderMatchResearch(p)},payload);
  assert.equal(await page.locator('.mx-card').count(),payload.matches.length,'Current whitelist fixtures remain visible');
  assert((await page.locator('.mx-counters').textContent()).includes('Proposte su 5 mercati gol · Combo PT+ST'));
  assert(!(await page.locator('.mx-dashboard').textContent()).includes('Dati in aggiornamento alla whitelist'));
  fs.mkdirSync('test-artifacts',{recursive:true});
  await page.screenshot({path:'test-artifacts/matrix-cache-rollout.png'});
  const legacy=await page.evaluate(()=>buildMatchCard({
   fixture:{fixture_id:999,home:'Casa',away:'Ospite'},model:{probabilities_poisson:{over15_ht:{over:.5}}},
   statistics:{xg_layer:{home:{available:true,sample_all:3,xg_for_ft:1.5}},shots_layer:{home:{shots_on_target_for_sample:3,shots_on_target_for:0}}},
   display:{markets:{over15_ht:{model_pick:'over',selection_order:['over'],recommendation_gate:{eligible:false},
    selections:{over:{open_odd:2.5,current_odd:2,oci_as:0,delta_odd:-.5,model_probability_pct:60,marker:{shape:'circle'}}}}}}
  },0));
  for(const text of ['In osservazione','Poisson prematch<b>50.0%','Quota equa Poisson<b>2.00','xG medio FT 1.50','tiri in porta medi FT 0.0','OCI-AS<b>0'])assert(legacy.includes(text),text);
  console.log('PASS Gold release: cached v6 bundle replaced by versioned v6.1, current whitelist fixtures visible');
 }finally{await page.close();await new Promise(resolve=>server.close(resolve));}
}
async function verifyCalendarRollover(browser,payload){
 const http=require('node:http');
 let dates=['2026-10-28','2026-10-29','2026-10-30','2026-10-31','2026-11-01'];
 const assets=new Set(['gold-explorer-qualification.js','vendor/fflate-0.8.2.js','competition-scope.js','statistics-first.js','statistics-first.css','lateral-matrix.js','lateral-matrix.css','live-scores.js']);
 const server=http.createServer((req,res)=>{
  const url=new URL(req.url,'http://127.0.0.1');
  res.setHeader('Cache-Control','no-store');
  if(url.pathname==='/gold-dashboard-live'){
   res.setHeader('Content-Type','text/html; charset=utf-8');return res.end(fs.readFileSync('web/gold-dashboard-live.html'));
  }
  if(url.pathname==='/api/auth/session'){
   res.setHeader('Content-Type','application/json');return res.end('{"active":true}');
  }
  if(url.pathname.startsWith('/api/gold-data/')){
   const slot=url.pathname.match(/arab_quote_day([1-5])\.json$/);
   res.setHeader('Content-Type','application/json');
   if(!slot)return res.end('{}');
   const date=dates[Number(slot[1])-1],match=structuredClone(payload.matches[0]);
   match.fixture={...match.fixture,fixture_id:date,match:'Partita di prova '+date,
    date,kickoff:date+'T18:00:00Z',status_short:'NS',time:'19:00'};
   const archived=structuredClone(match);
   archived.fixture.status_short='FT';archived.fixture.result={status:'FT',home_ft:2,away_ft:1,home_ht:1,away_ht:0};
   archived._gold_history={auditor_settled:true,version:'gold-history-v1',verified_prematch:true,name:'GOLD',tone:'gold',category:'gold',proposal_id:archived.multimarket.matrix.rows[0].id,captured_at:date+'T10:00:00Z',platinum_ids:[],radar_ids:[]};
   const current_day_archive={...payload,date,history_view:true,history_version:'gold-history-v1',matches:[archived]};
   return res.end(JSON.stringify({...payload,date,updated_at:'2026-10-28T23:22:00Z',matches:[match],current_day_archive}));
  }
  const file=url.pathname.slice(1);
  if(assets.has(file)){
   res.setHeader('Content-Type',file.endsWith('.css')?'text/css':'text/javascript');return res.end(fs.readFileSync('web/'+file));
  }
  res.statusCode=404;res.end();
 });
 await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
 const context=await browser.newContext({timezoneId:'America/Los_Angeles'});
 const page=await context.newPage();
 try{
  await page.clock.install({time:new Date('2026-10-29T05:30:00Z')});
  await page.goto('http://127.0.0.1:'+server.address().port+'/gold-dashboard-live');
  await page.waitForFunction(()=>document.getElementById('selectedDay').textContent==='Oggi · 29/10'&&document.querySelectorAll('.mx-card').length===1);
  assert((await page.locator('#fileSource').textContent()).includes('day2.json'));
  assert((await page.locator('.mx-card').textContent()).includes('Partita di prova 2026-10-29'));
  assert(!(await page.locator('#matchResearch').textContent()).includes('2026-10-28'));
  assert((await page.locator('#liveStatus').textContent()).includes('in attesa della nuova scansione'));
  for(const [name,width,height] of [['desktop',1280,1000],['mobile',360,800]]){
   await page.setViewportSize({width,height});
   assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
   await page.screenshot({path:`test-artifacts/calendar-${name}.png`,fullPage:true});
  }
  await page.locator('.day-btn[data-day="0"]').click();
  await page.waitForFunction(()=>document.getElementById('selectedDay').textContent==='Ieri · 28/10'&&document.querySelectorAll('.mx-card').length===1);
  await page.locator('[data-mx-open]').click();
  assert((await page.locator('dialog').textContent()).includes('Proposta prematch conservata'));
  await page.locator('[data-mx-close]').click();
  assert((await page.locator('.mx-card').textContent()).includes('Partita di prova 2026-10-28'));
  assert((await page.locator('.mx-card').textContent()).includes('FT (90 minuti): 2'));
  await page.screenshot({path:'test-artifacts/gold-yesterday-mobile.png',fullPage:true});
  await page.locator('.day-btn[data-day="2"]').click();
  await page.waitForFunction(()=>document.getElementById('fileSource').textContent.includes('day3.json'));
  assert((await page.locator('.mx-card').textContent()).includes('2026-10-30'));
  assert.equal(await page.locator('.day-btn').count(),4);
  await page.locator('.day-btn[data-day="3"]').click();
  await page.waitForFunction(()=>document.getElementById('liveStatus').textContent==='Giornata in aggiornamento');
  assert.equal(await page.locator('.mx-card').count(),0);
  assert((await page.locator('#matchResearch').textContent()).includes('31/10 non ancora pubblicati'));
  // New Night publication: the same calendar selection now resolves to day1.
  dates=['2026-10-29','2026-10-30','2026-10-31','2026-11-01','2026-11-02'];
  await page.locator('.day-btn[data-day="1"]').click();
  await page.waitForFunction(()=>document.getElementById('liveStatus').textContent==='Dati caricati · scansione separata');
  assert((await page.locator('#fileSource').textContent()).includes('day1.json'));
  // An already-open page rolls forward in Rome, independently of browser timezone.
  await page.clock.setFixedTime(new Date('2026-10-29T23:01:00Z'));
  await page.clock.runFor(60000);
  await page.waitForFunction(()=>document.getElementById('selectedDay').textContent==='Oggi · 30/10'&&document.getElementById('fileSource').textContent.includes('day2.json'));
  assert.equal(await page.locator('.day-btn.active').textContent(),'Oggi');
  assert((await page.locator('.mx-card').textContent()).includes('2026-10-30'));
  console.log('PASS Gold calendar: real HTTP stale/current feeds, desktop/mobile, missing date and open-page Rome midnight');
 }finally{await context.close();await new Promise(resolve=>server.close(resolve));}
}
(async()=>{
 const raw=cp.execFileSync('python',['-c',`
import sys,json,datetime,zoneinfo
_zoneinfo=zoneinfo.ZoneInfo
def _portable_zoneinfo(key,*args,**kwargs):
 try: return _zoneinfo(key,*args,**kwargs)
 except zoneinfo.ZoneInfoNotFoundError:
  if key=='Europe/Rome': return datetime.timezone(datetime.timedelta(hours=1),'Europe/Rome')
  raise
zoneinfo.ZoneInfo=_portable_zoneinfo
sys.path[:0]=['src','tests']
from test_statistics_first import match,NOW
from test_lateral_matrix import payload
from statistics_first import statistical_analysis
from lateral_matrix import build_matrix
from matrix_quotes import attach
from copy import deepcopy
from test_gold_scope_goals import example
from opportunity_policy import annotate
from platinum_policy import annotate as annotate_platinum
from test_opportunity_policy import row
from lateral_matrix import specification as S, label
from gold_competitions import SCOPE_ID
a=build_matrix(statistical_analysis(match(),NOW),NOW)
variants=[]
for first,last in [(2.5,2.1),(2.1,2.6)]:
 b=deepcopy(a);state={}
 attach(b,payload('2026-10-26T06:00:00Z',first,1.8),state,match()['fixture'],'2026-10-26T06:00:00Z')
 attach(b,payload('2026-10-26T07:00:00Z',(first+last)/2,1.8),state,match()['fixture'],'2026-10-26T07:00:00Z')
 attach(b,payload(NOW,last,1.8),state,match()['fixture'],NOW)
 variants.append(b)
contexts=[]
for args in [('home','1',None),('away','2',None),('away','1',None),('home','2',None),('home','1',.4)]:
 b=deepcopy(a);context=example(*args)
 b['inputs']=context['inputs']
 for source in context['matrix']['rows']:
  target=next(r for r in b['matrix']['rows'] if r['spec']==source['spec'])
  target.update({k:v for k,v in source.items() if k not in ('id','label')})
 annotate(b['matrix'],NOW,b)
 contexts.append(b)
caps=[]
for spec,price in [(S('btts','ht','yes'),5.5),(S('total','ft','over',3.5),4.5),
                   (S('asian_total','ft','over',3.5),4.5),(S('total','ht','over',1.5),3.5),
                   (S('total','ft','over',2.5),2.6),(S('total','ht','over',1.5),3.5001),
                   (S('total','ft','over',3.5),4.5001)]:
 b=deepcopy(a)
 b['matrix']['rows']=[row(spec=spec,period=spec['period'],label=label(spec),odd=price,statistical_pct=60)]
 annotate(b['matrix'],NOW)
 caps.append(b)
combo=deepcopy(next(r for r in a['matrix']['rows'] if r['spec']['kind']=='halves_total'))
reference=deepcopy(next(r for r in a['matrix']['rows'] if r['spec']==S('total','ft','over',2.5)))
reference['oci']=20
caps[0]['matrix']['rows'].extend([reference,combo])
annotate(caps[0]['matrix'],NOW,caps[0])
monitor=[]
watch=row(id='watch-ft',label='Over 2,5 FT',statistical_pct=43,odd=2.5,first_odd=2.5/.98,
          ev_pct=7.5,ev_low_pct=4,oci=30,delta_pct=-2,bookmaker='OPERATORE SINTETICO',
          selected_movement={'delta_pct':-2,'fair_delta_pp':1,'persistence':.5,'reversal':False})
pt=row(id='watch-ht',spec=S('total','ht','over',1.5),period='ht',label='Over 1,5 PT',
       statistical_pct=37,odd=3,first_odd=3/.92,ev_pct=11,ev_low_pct=4,oci=45,bookmaker='OPERATORE SINTETICO')
for rows in [[watch],[pt],[dict(watch,statistical_pct=10,ev_pct=-75,ev_low_pct=-90)],
             [dict(watch,oci=-45)],[dict(watch,selected_margin_pct=8.1)],
             [dict(watch,quality='prior_only',statistical_pct=None,ev_pct=None,ev_low_pct=None,fair_odd=None,ht_evidence=None,goal_evidence=None)],[watch,row(id='official',statistical_pct=60)],
             [dict(watch,quote_status='stale')],[dict(watch,selected_movement=None)]]:
 b=deepcopy(a);b['matrix']['rows']=deepcopy(rows)
 annotate(b['matrix'],NOW)
 monitor.append(b)
assert monitor[0]['matrix']['rows'][0]['opportunity']['reasons']==['probability']
assert monitor[1]['matrix']['rows'][0]['opportunity']['reasons']==['probability']
assert sum(r['opportunity']['eligible'] for b in monitor for r in b['matrix']['rows'])==1
elite=[]
strong=row(id='elite-ft',odd=2.5,first_odd=2.5/.96,statistical_pct=57,ev_pct=42.5,
           ev_low_pct=8,oci=35,bookmaker='OPERATORE SINTETICO',
           selected_movement={'delta_pct':-4,'fair_delta_pp':1,'persistence':.75,'reversal':False})
excellent=dict(strong,id='elite-ht',spec=S('total','ht','over',1.5),period='ht',label='Over 1,5 PT',
               statistical_pct=55,odd=2.4,first_odd=2.4/.96,ev_pct=32)
both=row(id='both',odd=2.5,first_odd=2.5/.96,bookmaker='BOOK SINTETICO')
for r in [strong,excellent,both,row(id='gold-only',oci=0),dict(strong,delta_pct=-2,first_odd=2.5/.98,
          selected_movement={'delta_pct':-2,'fair_delta_pp':1,'persistence':.75,'reversal':False}),dict(strong,oci=0),
          dict(strong,ev_pct=-15.0001,statistical_pct=33.99996)]:
 b=deepcopy(a);b['matrix']['rows']=[deepcopy(r)]
 annotate(b['matrix'],NOW)
 annotate_platinum(b['matrix'],match()['fixture'],NOW)
 elite.append(b)
assert sum(bool(b['matrix']['platinum_policy']['best_market_id']) for b in elite)==3
print(json.dumps({'variants':variants,'contexts':contexts,'caps':caps,'monitor':monitor,'elite':elite,'scope':SCOPE_ID}))
`],{encoding:'utf8',maxBuffer:10*1024*1024});
 const {variants,contexts,caps,monitor,elite,scope}=JSON.parse(raw),now=Date.now();
 Object.assign(caps[4].matrix.rows[0],{quote_status:'cached_stable',cache_source_at:new Date(now-2*3600000).toISOString(),cache_expires_at:new Date(now+10*3600000).toISOString()});
 const payload={gold_scope:{policy_id:scope},updated_at:new Date(now).toISOString(),multimarket_method:{model_id:'lateral-matrix-v5.0'},matches:Array.from({length:9},(_,i)=>({gold_scope:{policy_id:scope,allowed:true},fixture:{fixture_id:String(i+1),home:'Squadra casa',away:'Squadra ospite',
  kickoff:new Date(now+7200000+i*60000).toISOString(),status_short:'NS',time:'20:45',country:'Italia',league:'DATI SINTETICI DI VERIFICA',match:i===8?'Nome squadra molto lungo per verificare la visualizzazione da telefono – Avversaria':'Squadra '+(i+1)+' – Avversaria'},multimarket:structuredClone(variants[i%2])}))};
 // UI-only price fixtures exercise all three result cells and movement colors.
 for(const m of payload.matches)for(const row of m.multimarket.matrix.rows){
  if(row.spec.kind!=='result'||row.period!=='ft')continue;
  const [odd,delta_pct]={'1':[2.2,-12],x:[2.5,0],'2':[2.75,10]}[row.spec.side];
  Object.assign(row,{quote_status:'recent',first_odd:2.5,odd,delta_pct,bookmaker:'OPERATORE SINTETICO',
   first_observed_at:new Date(now-3600000).toISOString(),quote_observed_at:new Date(now).toISOString(),
   oci:55,paired_books:3,agreeing_books:3,margin_pct:4,margin_delta_pp:-1,margin_band:'low',ev_pct:-1,ev_low_pct:-2});
 }
 const nearCombo=payload.matches[3].multimarket.matrix.rows.find(r=>r.spec.kind==='halves_total');
 Object.assign(nearCombo,{statistical_pct:55,fair_odd:100/55});
 Object.assign(nearCombo.combo,{active:false,reasons:['combo_probability','combo_rates'],lambda_ht:1.12,lambda_sh:1.8,over25_ft_oci:0});
 const browser=await chromium.launch({headless:true,executablePath:process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH});
 try{
  await verifyCachedRelease(browser,payload);
  await verifyCalendarRollover(browser,payload);
  const page=await matrixPage(browser,payload);
  fs.mkdirSync('test-artifacts',{recursive:true});

  const original=await page.evaluate(()=>JSON.stringify(currentPayload));
  for(const [name,width,height] of [['desktop',1280,1000],['mobile',390,844],['small-mobile',360,800]]){
   await page.setViewportSize({width,height});
   assert.equal(await page.locator('.mx-card').count(),9);
   assert.equal(await page.locator('.mx-compact-quotes>section').count(),27);
   assert.equal(await page.locator('.mx-card .mx-cockpit,.mx-card .mx-study-base,.mx-card .mx-best').count(),0);
   for(const direction of ['down','flat','up'])assert.equal(await page.locator('.mx-compact-quotes [data-movement='+direction+']').count(),9);
   assert((await page.locator('.mx-compact-quotes').first().textContent()).includes('Prima osservata'));
   assert((await page.locator('.mx-compact-quotes-label span').first().getAttribute('title')).includes('non apertura ufficiale'));
   assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'List overflow '+name);
   await page.locator('.mx-card').first().scrollIntoViewIfNeeded();
   await page.screenshot({path:`test-artifacts/matrix-${name}.png`});
   await page.locator('[data-mx-open]').first().click();
   assert(await page.locator('dialog.mx-modal').isVisible());
   assert.equal(await page.locator('dialog .mx-cockpit .mx-goal-panel').count(),2);
   assert.equal(await page.locator('dialog .mx-1x2 .mx-quote-cell').count(),3);
   assert.equal(await page.locator('dialog [data-mx-instrument] option').count(),74);
   assert.equal(await page.getByRole('tooltip').count(),0);
   assert.equal(await page.locator('.mx-modal-scroll > .mx-best').count(),1,'Official analysis moved inside');
   for(const [section,count] of [['ft',8],['ht',10],['sh',8],['result',3],['btts',6],['asian',40],['combo',4],['targets',12]]){
    await page.locator('[data-mx-section="'+section+'"]').click();
    assert.equal(await page.locator('.mx-market-row').count(),count);
    assert.equal(await page.locator('.mx-market-row .mx-origin-badge').count(),count);
   }
   await page.keyboard.press('Shift+Tab');
   assert(await page.evaluate(()=>!!document.activeElement.closest('dialog')));
   assert(await page.locator('dialog').evaluate(e=>e.scrollWidth<=e.clientWidth),'Modal overflow '+name);
   await page.screenshot({path:`test-artifacts/matrix-details-${name}.png`});
   await page.keyboard.press('Escape');
   assert.equal(await page.locator('dialog').count(),0);
   assert(await page.locator('[data-mx-open]').first().evaluate(e=>e===document.activeElement));
   await page.locator('[data-mx-open]').first().click();
   await page.locator('[data-mx-section="ht"]').click();
   await page.evaluate(()=>renderMatchResearch(currentPayload));
   assert.equal(await page.locator('[data-mx-section="ht"]').getAttribute('aria-pressed'),'true');
   await page.locator('[data-mx-close]').click();
   await page.locator('[data-mx-category="combo"]').click();
   assert.equal(await page.locator('.mx-card').count(),5);
   await page.locator('[data-mx-category="all"]').click();
   assert.equal(await page.evaluate(()=>JSON.stringify(currentPayload)),original);
  }
  await page.evaluate(()=>{currentPayload.matches[0].fixture.kickoff=new Date(Date.now()-3600000).toISOString();currentPayload.matches[0].fixture.status_short='HT';currentPayload.matches[0].fixture.live={status:'HT',elapsed:45,goals:{home:1,away:1},halftime:{home:1,away:1},observed_at:new Date().toISOString()};renderMatchResearch(currentPayload)});
  assert.equal(await page.locator('[data-live-fixture="1"] [data-live-slot="halftime"]').textContent(),'PT 1–1 · concluso');
  const frozen=await page.evaluate(()=>{window.savedMatrixCard=document.querySelector('.mx-card');return JSON.stringify(currentPayload)});
  await page.evaluate(()=>{ArabLive.accept({schema_version:1,enabled:true,fixtures:{'1':{fixture_id:'1',status:'2H',elapsed:62,goals:{home:2,away:1},halftime:{home:1,away:1},observed_at:new Date(Date.now()+1000).toISOString()}}});window.dispatchEvent(new Event('arabsniper-live-update'))});
  assert.equal(await page.evaluate(()=>JSON.stringify(currentPayload)),frozen);
  assert(await page.evaluate(()=>savedMatrixCard===document.querySelector('.mx-card')));
  assert((await page.locator('.mx-card').first().textContent()).includes('2–1'));
  assert.equal(await page.locator('[data-live-fixture="1"] [data-live-slot="halftime"]').textContent(),'PT 1–1 · concluso','The second-half score never replaces PT');
  for(const [status,goals,halftime,offset,expected] of [
   ['1H',{home:1,away:0},{home:0,away:0},2000,'PT 1–0 · in corso'],
   ['HT',{home:0,away:0},{home:0,away:0},3000,'PT 0–0 · concluso'],
   ['2H',{home:2,away:0},null,4000,'PT 0–0 · concluso']
  ]){
   await page.evaluate(({status,goals,halftime,offset})=>{ArabLive.accept({schema_version:1,enabled:true,fixtures:{'2':{fixture_id:'2',status,elapsed:status==='1H'?25:status==='HT'?45:60,goals,halftime,observed_at:new Date(Date.now()+offset).toISOString()}}});window.dispatchEvent(new Event('arabsniper-live-update'))},{status,goals,halftime,offset});
   assert.equal(await page.locator('[data-live-fixture="2"] [data-live-slot="halftime"]').textContent(),expected);
   assert.equal(await page.evaluate(()=>JSON.stringify(currentPayload)),frozen);
   assert(await page.evaluate(()=>savedMatrixCard===document.querySelector('.mx-card')));
  }
  await page.locator('[data-live-fixture="2"] header').scrollIntoViewIfNeeded();
  await page.screenshot({path:'test-artifacts/matrix-halftime-live-small-mobile.png'});
  assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'Live overflow');

  // Categories and all research remain accessible inside the compact card.
  for(const [label,variantsToUse] of [['timing',contexts],['caps',caps],['radar',monitor],['platinum',elite]]){
   const sample={...payload,matches:variantsToUse.map((a,i)=>({...payload.matches[i%payload.matches.length],fixture:{...payload.matches[0].fixture,fixture_id:String(100+i),kickoff:new Date(Date.now()+7200000).toISOString()},multimarket:a}))};
   await page.evaluate(p=>{Object.assign(ArabMatrix.state,{category:'all',family:'all',period:'all',phase:'all'});currentPayload=p;renderMatchResearch(p)},sample);
   const snapshot=await page.evaluate(()=>JSON.stringify(currentPayload));
   assert.equal(await page.locator('.mx-card').count(),variantsToUse.length);
   for(let i=0;i<variantsToUse.length;i++){
    await page.locator('[data-mx-open]').nth(i).click();
    assert.equal(await page.locator('dialog .mx-cockpit').count(),1);
    assert(await page.locator('dialog .mx-best').count()>=1,label+' research remains available');
    assert(!/NaN|undefined/.test(await page.locator('dialog').innerText()));
    const select=page.locator('dialog [data-mx-instrument]');
    const choices=await select.locator('option').evaluateAll(opts=>opts.map(o=>o.value).filter(Boolean));
    if(choices.length){await select.selectOption(choices[0]);await page.evaluate(()=>renderMatchResearch(currentPayload));assert.equal(await select.inputValue(),choices[0]);}
    await page.locator('[data-mx-close]').click();
   }
   assert.equal(await page.evaluate(()=>JSON.stringify(currentPayload)),snapshot,label+' data immutable');
  }
  // Reproduce the current Gold modal (not the legacy context renderer).
  const singlePayload=structuredClone(payload);singlePayload.matches=singlePayload.matches.slice(0,1);
  const singleRow=singlePayload.matches[0].multimarket.matrix.rows.find(r=>r.spec.kind==='total'&&r.spec.side==='over');
  Object.assign(singleRow,{oci:null,paired_books:1,agreeing_books:1,movement_confirmed:false,
   quote_status:'cached_stable',odd:2,first_odd:2.4,movement_hours:2,
   selected_movement:{fair_delta_pp:2,persistence:1,reversal:false,observed_from:'2026-11-08T08:00:00Z',observed_to:'2026-11-08T10:00:00Z'}});
  for(const width of [1280,390,360]){
   await page.setViewportSize({width,height:900});
   await page.evaluate(p=>{Object.assign(ArabMatrix.state,{category:'all',family:'all',period:'all',phase:'all',search:''});currentPayload=p;renderMatchResearch(p)},singlePayload);
   const before=await page.evaluate(()=>JSON.stringify(currentPayload));
   await page.locator('[data-mx-open]').first().click();
   await page.locator('dialog [data-mx-instrument]').selectOption(singleRow.id);
   const gauge=page.locator('dialog .mx-instrument').first();
   assert((await gauge.innerText()).includes('Singolo bookmaker'));
   assert(!(await gauge.locator('strong').innerText()).includes('—'));
   assert(await page.evaluate(()=>{const d=document.querySelector('dialog');return d.scrollWidth<=d.clientWidth+1}));
   await page.screenshot({path:`test-artifacts/oci-single-${width}.png`});
   assert.equal(await page.evaluate(()=>JSON.stringify(currentPayload)),before);
   await page.locator('[data-mx-close]').click();
  }
  const activePayload=structuredClone(singlePayload),activeMatch=activePayload.matches[0];
  activeMatch.fixture.fixture_id='751';
  const matrix=activeMatch.multimarket.matrix,model='arabsniper-v7.0';
  matrix.publication_model=model;
  const v7=matrix.v7={version:model,status:'published',fixture_id:'751',tier:'PLATINUM',
   kickoff:activeMatch.fixture.kickoff,captured_at:new Date(now).toISOString(),
   rates:{home_ht:.65,away_ht:.44,home_ft:1.72,away_ft:1.29},means:{},triad:{},markets:{}};
  const picks=[
   ['most_probable',r=>r.spec.kind==='btts'&&r.period==='ft'&&r.spec.side==='yes','GG FT',1.90,.58,'BLU','◆ BLU','FT',"[FINALE 90']"],
   ['recommended_alternative',r=>r.spec.kind==='btts'&&r.period==='sh'&&r.spec.side==='yes','GG ST',2.95,.41,'PLATINUM','★ PLATINUM','ST','[2° TEMPO]'],
   ['high_odds_shot',r=>r.spec.kind==='btts'&&r.period==='ht'&&r.spec.side==='yes','GG PT',5.50,.21,'GOLD','● GOLD','PT','[1° TEMPO]']
  ];
  for(const [role,match,label,odd,prob,tier,badge,horizon,horizon_label] of picks){
   const source=matrix.rows.find(match);
   Object.assign(source,{probability_model:model,odd,first_odd:odd,statistical_pct:prob*100,
    quote_executable:true,quote_status:'recent',provider_updated_at:v7.captured_at,quote_observed_at:v7.captured_at});
   source.selected_market_fair_pct=({most_probable:53.4,recommended_alternative:45})[role];
   v7.triad[role]={market_id:source.id,source_market_id:source.id,odd,probability:prob,
    ev:prob*odd-1,tier,badge,horizon,horizon_label,niche_label:'Simmetria 1°+2°T',
    decision_origin:({most_probable:'STUDIO',recommended_alternative:'PREVALENZA_MERCATO',high_odds_shot:'CONVERGENZA_AB'})[role],
    field_verdict:'RITMO_PT_ALTO',market_verdict:'NEUTRA',
    motivation:'Probabilità V7 · Fair bookmaker · Prima osservata · Quota osservata · Aggio · OCI'};
   v7.markets[source.id]={label,odd,source_market_id:source.id,raw:prob,calibrated:prob,fair:prob,
    quote:{first_odd:odd,bookmaker:'Test'},features:{oci:12,margin_pct:5}};
   if(role==='most_probable'){
    const origin={origin_badge:"Indice GG 90'",origin_tooltip:'λ Casa 1,72 · Ospite 1,29. Prob. V7 58,0% → Quota equa 1,72.'};
    Object.assign(v7.triad[role],origin);
    Object.assign(v7.markets[source.id],origin);
   }
  }
  const auditPayload=structuredClone(activePayload),auditMatrix=auditPayload.matches[0].multimarket.matrix;
  const auditPick=auditMatrix.v7.triad.most_probable;
  const auditSource=auditMatrix.rows.find(r=>r.id===auditPick.source_market_id);
  const auditRecord=auditMatrix.v7.markets[auditPick.market_id];
  auditPick.tier='GOLD';auditPick.badge='● GOLD';auditPick.odd=2;auditPick.ev=-.05;auditSource.ev=-.05;
  const lastAuditAt=new Date(Date.now()-320*60000).toISOString();
  const firstAuditAt=new Date(Date.now()-350*60000).toISOString();
  auditMatrix.v7.captured_at=lastAuditAt;
  const auditKickoff=new Date(Date.now()+10*3600000).toISOString();
  auditPayload.matches[0].fixture.kickoff=auditKickoff;auditMatrix.v7.kickoff=auditKickoff;
  Object.assign(auditSource,{odd:2,first_odd:2.1,first_observed_at:firstAuditAt,
   quote_observed_at:lastAuditAt,provider_updated_at:lastAuditAt,quote_executable:true,
   bookmaker:'Book QA',bookmaker_id:'book-a',first_bookmaker_id:'book-a',last_bookmaker_id:'book-a'});
  Object.assign(auditRecord,{odd:2,ev:-.05,quote:{bookmaker:'Book QA',bookmaker_id:'book-a',
   first_bookmaker_id:'book-a',last_bookmaker_id:'book-a',contract_id:auditSource.id,
   first_contract_id:auditSource.id,last_contract_id:auditSource.id,first_odd:2.1,
   first_observed_at:firstAuditAt,odd:2,quote_observed_at:lastAuditAt}});
  const palettoSpec={kind:'total',period:'ft',side:'over',line:2.5};
  const missingSpec={kind:'total',period:'sh',side:'over',line:1.5};
  auditMatrix.v7.markets[JSON.stringify(palettoSpec)]={label:'Over 2,5 FT alternativo',odd:2.1,calibrated:.51,
   policy_exclusions:['margin_limit'],quote_executable:true};
  auditMatrix.v7.markets[JSON.stringify(missingSpec)]={label:'Over 1,5 ST non offerta',odd:null,calibrated:.42,
   quote_executable:false};
  for(const width of [1280,390,360]){
   await page.setViewportSize({width,height:900});
   await page.evaluate(p=>{currentPayload=p;renderMatchResearch(p)},auditPayload);
   const auditSlot=page.locator('.mx-card [data-v7-slot="most_probable"]');
   assert.match(await auditSlot.locator('.mx-quote-freshness').innerText(),/Book QA.*Età quota 5h 20m/);
   assert(await auditSlot.locator('.mx-quote-freshness').evaluate(el=>el.classList.contains('is-stale')));
   const profilePanel=auditSlot.locator('.mx-profile-price').filter({hasText:'Profilo storico accreditato: GOLD'}).first();
   assert(await profilePanel.count()>0,'Expected historical GOLD and current EV to be rendered in the same card');
   assert.equal(await profilePanel.getAttribute('data-ev-state'),'negative');
   assert.match(await profilePanel.innerText(),/Profilo storico accreditato: GOLD[\s\S]*EV al prezzo mostrato -5,0%/);
   const detail=auditSlot.locator('.ck-slot-detail');
   await detail.locator('summary').first().click();
   const candidateAudit=detail.locator('.mx-candidate-audit');
   await candidateAudit.locator('details > summary').click();
   assert.match(await candidateAudit.innerText(),/candidate slot[\s\S]*paletto[\s\S]*prezzo assente/);
   assert(await candidateAudit.evaluate(el=>el.scrollWidth<=el.clientWidth||el.scrollWidth<=el.parentElement.clientWidth));
   assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'Audit detail fits '+width);
   await detail.locator('summary').first().click();
  }
  await page.evaluate(p=>{currentPayload=p;renderMatchResearch(p)},activePayload);
  // Complete V7 matrix fixture for lazy Cartesian rendering and manual role previews.
  const simulatorPayload=structuredClone(activePayload),simulatorMatch=simulatorPayload.matches[0];
  const simulatorMatrix=simulatorMatch.multimarket.matrix,simulatorV7=simulatorMatrix.v7;
  simulatorV7.goal_structure={lambda_pt:1.09,lambda_st:1.92,lambda_ft:3.01,
   periods:{pt:{lambda_total:1.09,lambda_home:.62,lambda_away:.47},
    st:{lambda_total:1.92,lambda_home:1.02,lambda_away:.90},
    ft:{lambda_total:3.01,lambda_home:1.64,lambda_away:1.37}}};
  const sourceFor=(kind,period,side,line)=>simulatorMatrix.rows.find(r=>r.spec.kind===kind&&r.spec.period===period&&r.spec.side===side&&
   (line==null?r.spec.line==null:r.spec.line===line));
  for(const row of simulatorMatrix.rows){
   const probability=Number.isFinite(row.statistical_pct)?Math.max(.01,Math.min(.99,row.statistical_pct/100)):.35;
   if(!Number.isFinite(row.selected_market_fair_pct))row.selected_market_fair_pct=probability*100-2;
   row.probability_model=model;
   if(!simulatorV7.markets[row.id])simulatorV7.markets[row.id]={source_market_id:row.id,label:row.label,odd:Number.isFinite(row.odd)?row.odd:null,
    calibrated:probability,fair:row.selected_market_fair_pct/100,selected_market_fair_pct:row.selected_market_fair_pct,
    model_fair_odd:Number.isFinite(row.fair_odd)?row.fair_odd:1/probability,features:{margin_pct:row.selected_margin_pct??4}};
  }
  const altCurve=sourceFor('total','ft','over',2.5);
  Object.assign(altCurve,{probability_model:model,statistical_pct:56,selected_market_fair_pct:54,odd:1.55,quote_status:'recent',
   quote_executable:true,provider_updated_at:simulatorV7.captured_at,quote_observed_at:simulatorV7.captured_at,selected_margin_pct:4});
  Object.assign(simulatorV7.markets[altCurve.id],{label:'Over 2,5 FT',odd:1.55,calibrated:.56,fair:.54,
   selected_market_fair_pct:54,model_fair_odd:1.79,features:{margin_pct:4}});
  const halftimeCurve=sourceFor('total','ht','over',1.5);
  Object.assign(halftimeCurve,{probability_model:model,statistical_pct:48,selected_market_fair_pct:46,odd:2.50,quote_status:'recent',
   quote_executable:true,provider_updated_at:simulatorV7.captured_at,quote_observed_at:simulatorV7.captured_at,selected_margin_pct:4});
  Object.assign(simulatorV7.markets[halftimeCurve.id],{label:'Over 1,5 PT',odd:2.50,calibrated:.48,fair:.46,
   selected_market_fair_pct:46,model_fair_odd:2.08,features:{margin_pct:4}});
  const simulatorSource=JSON.stringify(simulatorPayload);
  await page.setViewportSize({width:1280,height:900});
  await page.evaluate(p=>{currentPayload=p;renderMatchResearch(p)},simulatorPayload);
  const simCard=page.locator('.mx-card').first(),simToggle=simCard.locator('[data-mx-sim-toggle]');
  assert.equal(await simCard.locator('.mx-sim-svg').count(),0,'The SVG is not mounted before opening');
  assert.equal(await simToggle.getAttribute('aria-expanded'),'false');
  await simToggle.click();
  assert.equal(await simCard.locator('.mx-sim-svg').count(),1,'Opening mounts one lightweight SVG');
  assert.equal(await simCard.locator('[data-mx-sim-view="result"]').getAttribute('aria-selected'),'true','The simulator follows the official GG FT selection');
  assert.equal(await simCard.locator('[data-kpi="line"]').innerText(),'GG FT');
  assert.match(await simCard.locator('[data-kpi="lambda"]').innerText(),/FT 3,01/);
  await simCard.locator('[data-mx-sim-view="curve"]').click();
  assert.equal(await simCard.locator('.mx-sim-node[data-mx-sim-market]').count(),3,'Only present FT lines are clickable; missing lines stay as placeholders');
  await simCard.locator('[data-mx-sim-horizon="pt"]').click();
  assert.equal(await simCard.locator('[data-mx-sim-horizon="pt"]').getAttribute('aria-pressed'),'true');
  await simCard.locator('.mx-sim-node').evaluateAll((nodes,id)=>nodes.find(node=>node.getAttribute('data-market-id')===id)?.dispatchEvent(new MouseEvent('click',{bubbles:true})),halftimeCurve.id);
  assert.equal(await simCard.locator('[data-kpi="line"]').innerText(),'Over 1,5 PT');
  assert.match(await simCard.locator('[data-kpi="lambda"]').innerText(),/PT 1,09/);
  assert.equal(await simCard.locator('.mx-prob').count(),0);
  assert.match(await simCard.locator('.ck-prob strong').innerText(),/48,0%/);
  await simCard.locator('[data-mx-sim-view="combo"]').click();
  assert.equal(await simCard.locator('.mx-sim-node[data-mx-sim-market]').count(),4,'Combo view exposes the four saved joint markets');
  await simCard.locator('.mx-sim-node').evaluateAll(nodes=>nodes.find(node=>(node.getAttribute('aria-label')||'').includes('GG PT + GG ST'))?.dispatchEvent(new MouseEvent('click',{bubbles:true})));
  assert.equal(await simCard.locator('[data-kpi="line"]').innerText(),'GG PT + GG ST');
  assert.match(await simCard.locator('[data-kpi="lambda"]').innerText(),/PT 1,09 · λ ST 1,92/);
  await simCard.locator('[data-mx-sim-view="result"]').click();
  assert.equal(await simCard.locator('.mx-sim-node[data-mx-sim-market]').count(),6);
  await simCard.locator('[data-mx-sim-slider]').evaluate(el=>{el.value='4';el.dispatchEvent(new Event('input',{bubbles:true}));});
  assert.equal(await simCard.locator('[data-kpi="line"]').innerText(),'GG PT');
  assert.match(await simCard.locator('[data-kpi="fair"]').innerText(),/%|—/);
  const alternative=simCard.locator('[data-v7-slot="most_probable"] [data-mx-triad-alternative]').filter({hasText:'Over 2,5 FT'});
  assert.equal(await alternative.count(),1,'The same-role alternative stays in the V7 price band');
  await alternative.click();
  const preview=simCard.locator('[data-v7-slot="most_probable"]');
  assert((await preview.innerText()).includes('Anteprima alternativa'));
  assert((await preview.innerText()).includes('Over 2,5 FT'));
  assert.equal(await preview.locator('.mx-level[data-tier="gold"],.mx-level[data-tier="platinum"]').count(),0,
   'An unqualified market never inherits Gold or Platinum');
  assert.match(await simCard.locator('.ck-prob strong').innerText(),/56,0%/);
  assert.equal(await simCard.locator('[data-mx-sim-view="curve"]').getAttribute('aria-selected'),'true');
  assert.equal(await simCard.locator('[data-mx-sim-horizon="ft"]').getAttribute('aria-pressed'),'true');
  assert.equal(await simCard.locator('[data-kpi="line"]').innerText(),'Over 2,5 FT');
  assert(await simCard.locator('.mx-alt-reset').isVisible());
  await simCard.locator('.mx-alt-reset').click();
  assert.doesNotMatch(await preview.innerText(),/Anteprima alternativa/);
  assert.match(await simCard.locator('.ck-prob strong').innerText(),/58,0%/);
  assert.equal(await simCard.locator('[data-v7-slot="recommended_alternative"] .mx-level').innerText(),'★ PLATINUM');
  assert.equal(await simCard.locator('[data-v7-slot="high_odds_shot"] .mx-level').innerText(),'● GOLD');
  assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'Simulator fits 1280px');
  await page.screenshot({path:'test-artifacts/gold-simulator-desktop.png'});
  await page.setViewportSize({width:390,height:844});
  assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'Simulator fits 390px');
  assert(await simCard.evaluate(el=>el.scrollWidth<=el.clientWidth),'Simulator card has no mobile overflow');
  await page.screenshot({path:'test-artifacts/gold-simulator-mobile.png'});
  assert.deepEqual(page.__consoleErrors,[],'Simulator interaction emits no console errors');
  assert.equal(await page.evaluate(()=>JSON.stringify(currentPayload)),simulatorSource,'Manual exploration never mutates the V7 payload');
  await simCard.locator('[data-mx-sim-toggle]').click();
  assert.equal(await simCard.locator('.mx-sim-svg').count(),0,'Closing unmounts the SVG again');
    for(const width of [1280,390,360]){
   await page.setViewportSize({width,height:900});
   for(const [delta,tone,color] of [[2,'green','rgb(16, 185, 129)'],[6,'amber','rgb(245, 158, 11)'],[8,'red','rgb(239, 68, 68)']]){
    const sample=structuredClone(activePayload),m=sample.matches[0].multimarket.matrix;
    for(const choice of Object.values(m.v7.triad)){
     m.rows.find(r=>r.id===choice.source_market_id).selected_market_fair_pct=100*choice.probability-delta;
    }
    await page.evaluate(p=>{currentPayload=p;renderMatchResearch(p)},sample);
    const badges=page.locator('.mx-card .mx-market-gap[data-tone="'+tone+'"]');
    assert.equal(await badges.count(),3);
    assert.deepEqual(await badges.evaluateAll(nodes=>nodes.map(el=>getComputedStyle(el,'::before').backgroundColor)),Array(3).fill(color));
   }
   const extreme=structuredClone(activePayload),m=extreme.matches[0].multimarket.matrix;
   const shot=m.v7.triad.high_odds_shot,source=m.rows.find(r=>r.id===shot.source_market_id);
   shot.odd=source.odd=m.v7.markets[shot.market_id].odd=8;
   source.selected_market_fair_pct=100*shot.probability-2;
   await page.evaluate(p=>{currentPayload=p;renderMatchResearch(p)},extreme);
   assert.equal(await page.locator('.mx-card [data-v7-slot=high_odds_shot] .mx-market-gap').getAttribute('data-tone'),'amber');
   const below=structuredClone(activePayload),matrixBelow=below.matches[0].multimarket.matrix;
   const lead=matrixBelow.v7.triad.most_probable,leadRow=matrixBelow.rows.find(r=>r.id===lead.source_market_id);
   const leadRecord=matrixBelow.v7.markets[lead.market_id];
   lead.odd=leadRow.odd=leadRecord.odd=2;
   lead.probability=leadRecord.calibrated=.49;
   leadRow.selected_margin_pct=7;
   leadRow.selected_market_fair_pct=50/1.07;
   await page.evaluate(p=>{currentPayload=p;renderMatchResearch(p)},below);
   const belowPrice=page.locator('.mx-card [data-v7-slot="most_probable"]');
   assert.equal(await belowPrice.locator('.mx-market-gap').getAttribute('data-tone'),'amber');
   assert.equal(await belowPrice.locator('.mx-price-gap').innerText(),'vs Pareggio -1,0 pp · soglia 50,0%');
   assert.equal(await belowPrice.locator('[data-margin-friction]').innerText(),'Aggio 7,0% · oltre 6,5%');
   await page.evaluate(p=>{currentPayload=p;renderMatchResearch(p)},activePayload);
   const card=page.locator('.mx-card');
   assert.equal(await card.locator('header .mx-level').innerText(),'★ PLATINUM');
   const quotes=card.locator('header h3 + .mx-compact-quotes');
   assert.equal(await card.locator('.mx-compact-quotes').count(),1);
   const titleBox=await card.locator('header h3').boundingBox(),quotesBox=await quotes.boundingBox(),triadBox=await card.locator('.mx-triad-compact').boundingBox();
   assert(quotesBox.y>=titleBox.y+titleBox.height-1 && quotesBox.y+quotesBox.height<=triadBox.y,'quotes directly after match title at '+width);
   assert.deepEqual(await quotes.locator('[data-movement]').allTextContents(),['↓ -12,0%','→ 0,0%','↑ +10,0%']);
   assert(await quotes.evaluate(el=>{
    const cells=[...el.querySelectorAll(':scope > section')];
    return cells.length===3&&cells.every(cell=>cell.offsetTop===cells[0].offsetTop&&cell.scrollWidth<=cell.clientWidth);
   }),'1X2 fits on one row at '+width);
   assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'V7 card fits '+width);
   assert.equal(await card.locator('.ck-dial').count(),3);
   assert.equal(await card.locator('.ck-prob meter').getAttribute('value'),'0.58');
   assert.deepEqual(await card.locator('.mx-market-gap').allTextContents(),['vs Mercato +4,6 pp','vs Mercato -4,0 pp','vs Mercato —']);
   assert.deepEqual(await page.locator('.mx-card .mx-market-gap').first().evaluate(el=>{const s=getComputedStyle(el);return [s.fontSize,s.fontWeight,s.padding,s.borderTopWidth]}),['13px','700','3px 8px','1px']);
   const slot=card.locator('[data-v7-slot="most_probable"]');
   if(width<=640){
    const probability=slot.locator('.ck-stats > span').first(),badge=slot.locator('.mx-market-gap');
    assert.equal(await probability.evaluate(el=>getComputedStyle(el).fontSize),'14px');
    const a=await probability.boundingBox(),b=await badge.boundingBox();
    assert(b.x>=a.x+a.width+5||b.y>=a.y+a.height,'P and badge separated at '+width);
   }
   assert.match(await slot.innerText(),/Profilo storico: BLU · controllo economico separato/);
   assert.match(await slot.innerText(),/EV al prezzo mostrato \+10,2%/);
   await slot.locator('.ck-slot-detail summary').first().click();
   assert.match(await slot.locator('.ck-slot-detail').innerText(),/EV al prezzo mostrato \+10,2%/);
   await slot.locator('.ck-slot-detail summary').first().click();
   if(width>=1000){
    assert.equal(await card.locator('..').evaluate(grid=>getComputedStyle(grid).gridTemplateColumns.split(' ').length),1);

   }
   await card.screenshot({path:`test-artifacts/matrix-v7-card-${width}.png`});
   assert.equal(await card.locator('[data-v7-slot=most_probable] .mx-triad-market > b').innerText(),'GG FT');
   assert((await card.innerText()).includes('58,0%'));
   assert.equal(await card.locator('[data-v7-slot]').count(),3);
   const decisionOrigins=card.locator('[data-v7-slot] .mx-decision-origin');
   assert.equal(await decisionOrigins.count(),3,'Every selected slot shows its decision path');
   assert.deepEqual(await decisionOrigins.allTextContents(),['🔍 Studio','📈 Prevalenza Mercato','⚡ Convergenza A+B']);
   assert(await card.locator('.mx-triad-compact').evaluate(el=>el.scrollWidth<=el.clientWidth),'Decision badges fit the compact triad at '+width);
   assert(await decisionOrigins.evaluateAll(nodes=>nodes.every(el=>el.scrollWidth<=el.clientWidth)),'Decision badge text fits its pill at '+width);
   assert.equal(await card.locator('[data-v7-slot] .mx-origin-badge').count(),0);
   assert((await card.innerText()).includes('[2° TEMPO]'));
   await card.locator('[data-mx-open]').click();
   const modal=page.locator('dialog');
   const headline=modal.locator('[data-v7-slot="most_probable"]');
   assert((await headline.innerText()).includes('GG FT'));
   assert((await headline.innerText()).includes('58,0%'));
   assert.equal(await modal.locator('[data-v7-slot] .mx-decision-origin').count(),3);
   assert(await modal.evaluate(el=>el.scrollWidth<=el.clientWidth),'Decision badges do not overflow the detail sheet at '+width);
   assert(await card.locator('.mx-sim-shell').count(),'Cartesian simulator remains available with decision badges');
   assert(!(await headline.innerText()).includes('Fair bookmaker'),'Technical prices stay in the expandable detail');
   assert.deepEqual(await modal.locator('[data-v7-slot]').count(),3);
   assert.equal(await modal.locator('[data-v7-slot] .mx-origin-badge').count(),3);
   if(width===1280){
    await page.keyboard.press('Tab');
    const trigger=headline.locator('.mx-origin-badge');
    assert(await trigger.evaluate(el=>el===document.activeElement));
    assert.match(await page.getByRole('tooltip').innerText(),/Quota equa 1,72/);
    await page.keyboard.press('Escape');
    await page.getByRole('tooltip').waitFor({state:'hidden'});
    assert(await modal.isVisible(),'Escape closes the origin tooltip first');
   }
   assert(!(await modal.locator('.mx-cockpit').isVisible()));
   assert(await modal.evaluate(el=>el.scrollWidth<=el.clientWidth),'V7 sheet fits '+width);
   await modal.locator('[data-v7-details] summary').click();
   assert(await modal.getByText('Poisson originale').isVisible());
   assert(await modal.getByText('P fair',{exact:false}).first().isVisible());
   await modal.locator('[data-v7-advanced] > summary').click();
   await modal.locator('[data-mx-section="ht"]').click();
   assert(await modal.locator('.mx-cockpit').isVisible());
   assert.equal(await modal.locator('[data-mx-section="ht"]').getAttribute('aria-pressed'),'true');
   await modal.locator('[data-mx-section="combo"]').click();
   assert.equal(await modal.locator('.mx-market-row').count(),4);
   await page.screenshot({path:`test-artifacts/matrix-v7-selection-${width}.png`});
   await page.locator('[data-mx-close]').click();
  }
  const mobile=await matrixPage(browser,activePayload,{viewport:{width:390,height:844},hasTouch:true,isMobile:true});
  try{
   const card=mobile.locator('.mx-card');
   assert.equal(await card.locator('.mx-origin-badge').count(),0);
   await card.locator('[data-mx-open]').tap();
   const modal=mobile.locator('dialog'),trigger=modal.locator('[data-v7-slot="most_probable"] .mx-origin-badge');
   const tooltip=mobile.getByRole('tooltip');
   await trigger.tap();
   assert.match(await tooltip.innerText(),/Prob\. V7 58,0%/);
   assert.equal(await trigger.getAttribute('aria-expanded'),'true');
   assert.equal(await mobile.locator('dialog').count(),1);
   await trigger.tap();
   await tooltip.waitFor({state:'hidden'});
   await trigger.tap();
   await modal.locator('h2').tap();
   await tooltip.waitFor({state:'hidden'});
   await modal.locator('[data-v7-advanced] > summary').tap();
   const combo=matrix.rows.find(r=>r.spec.kind==='halves_total');
   await modal.locator('[data-mx-instrument]').selectOption(combo.id);
   const instrument=modal.locator('.mx-cockpit-pick .mx-origin-badge');
   assert.equal(await instrument.innerText(),'Incrocio 1°T+2°T');
   await instrument.tap();
   assert.match(await tooltip.innerText(),/Probabilità congiunta dalle distribuzioni del 1° e 2° tempo/);assert.doesNotMatch(await tooltip.innerText(),/λ/);
   assert(await tooltip.evaluate(el=>{const r=el.getBoundingClientRect();return r.left>=0&&r.right<=innerWidth&&r.top>=0&&r.bottom<=innerHeight;}));
   await modal.getByText('MERCATO IN OSSERVAZIONE',{exact:true}).tap();
   await tooltip.waitFor({state:'hidden'});
  }finally{await mobile.close();}
  const withdrawnPayload=structuredClone(activePayload), fm=withdrawnPayload.matches[0].multimarket.matrix;
  const slot=fm.v7.triad.high_odds_shot;
  const removed=fm.rows.find(r=>r.id===slot.source_market_id);
  fm.v7.triad_commitments={high_odds_shot:{...slot,market_id:JSON.stringify(removed.spec),label:'GG PT',
   captured_at:fm.v7.captured_at,probability_pct:21,selected_market_fair_pct:20,selected_margin_pct:4,
   rates:fm.v7.rates,choice_explanation:{policy_id:'fixture',certification:{pattern_sample_n:9}}}};
  fm.rows=fm.rows.filter(r=>r!==removed);
  for(const width of [390,1280]){
   const check=await matrixPage(browser,withdrawnPayload,{viewport:{width,height:844},isMobile:width===390});
   try{
    const row=check.locator('.mx-card [data-v7-slot="high_odds_shot"]');
    for(const text of ['Quota da aggiornare','Quota congelata','GOLD','GG PT','5,50','21,0%','vs Mercato +1,0 pp','Aggio 4,0%','Pattern in raccolta']){
     assert((await row.innerText()).includes(text),text);
    }
    await row.locator('.ck-slot-detail summary').click();
    assert(await row.locator('.ck-slot-detail[open]').isVisible());
   }finally{await check.close();}
  }
  const unavailable=structuredClone(activePayload);
  const prematch=unavailable.matches[0], savedV7=prematch.multimarket.matrix.v7;
  for(const role of Object.keys(savedV7.triad)){
   savedV7.triad[role]={tier:'NO_BET',market_id:null,playable:false,
    quote_state:'no_offer',no_bet_reason:'Nessuna quota in fascia'};
  }
  savedV7.sha256='a'.repeat(64);
  const reserve={forecast_sha256:savedV7.sha256,kickoff:prematch.fixture.kickoff,label:'Over 1,5 PT',odd:2.05,
   bookmaker:'Operatore <b>di prova</b>',updated_at:savedV7.captured_at,model_probability:.48,market_probability:.47,
   break_even:1/2.05,prudent_edge_pp:-1.6,support:'same_contract',fair_move_pp:1.2,price_supported:false,historical_n:12};
  unavailable._gold_triad_reserves={protocol:'gold-triad-reserves-v1',date:unavailable.date,as_of:savedV7.captured_at,
   fixtures:{[prematch.fixture.fixture_id]:{recommended_alternative:reserve}}};
  for(const width of [390,1280]){
   const noOfferPage=await matrixPage(browser,unavailable,{viewport:{width,height:844}});
   try{
    const slots=noOfferPage.locator('.mx-card [data-v7-slot][data-level="NO_BET"]');
    assert.equal(await slots.count(),3);
    for(const slot of await slots.all()){
     assert(await slot.getByText('⊘ NO BET',{exact:true}).isVisible());
     assert.equal(await slot.locator('.mx-candidate-audit').count(),1);
     assert.match(await slot.locator('.mx-candidate-audit').innerText(),/candidate slot/);
     assert.match(await slot.innerText(),/Nessuna quota in fascia/);
     assert.doesNotMatch(await slot.innerText(),/Quota da aggiornare|In attesa di una singola/);
    }
    const shown=slots.locator('[data-studio-reserve]');
    assert.equal(await shown.count(),1);
    assert(await shown.getByText('Riserva Studio · sperimentale').isVisible());
    assert.match(await shown.innerText(),/Operatore <b>di prova<\/b>/);
    assert.match(await shown.innerText(),/Stima V7 sotto o al pareggio/);
    assert(await noOfferPage.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
    await noOfferPage.evaluate(fid=>{
     const saved=currentPayload._gold_triad_reserves.fixtures[fid].recommended_alternative;
     saved.forecast_sha256='b'.repeat(64);
     renderMatchResearch(currentPayload);
    },prematch.fixture.fixture_id);
    assert.equal(await shown.count(),0,'A stale forecast reference cannot populate the refreshed day');
   }finally{await noOfferPage.close();}
  }
  const historyPayload=structuredClone(activePayload),historyMatch=historyPayload.matches[0];
  const kickoff=new Date(now-2*3600000).toISOString();
  const captured=new Date(now-2.5*3600000).toISOString();
  const previous=new Date(now-3*3600000).toISOString();
  Object.assign(historyMatch.fixture,{kickoff,status_short:'2H'});
  const historyMatrix=historyMatch.multimarket.matrix;
  Object.assign(historyMatrix.v7,{kickoff,captured_at:captured});
  for(const row of historyMatrix.rows){
   if(row.probability_model===model)Object.assign(row,{provider_updated_at:captured,quote_observed_at:captured});
  }
  historyMatch._gold_triad_history={most_probable:[{
   market_id:JSON.stringify({kind:'total',period:'ft',side:'over',line:2.5}),
   label:'Over 2,5 FT',captured_at:previous,odd:1.53,
  }]};
  const historyPage=await matrixPage(browser,historyPayload,{viewport:{width:390,height:844},hasTouch:true,isMobile:true});
  try{
   const card=historyPage.locator('.mx-card'),slot=card.locator('[data-v7-slot="most_probable"]');
   const history=slot.locator('.mx-triad-history'),entry=history.locator('.mx-triad-version');
   assert.equal(await card.locator('.mx-triad-history').count(),1);
   assert.equal(await slot.locator('time').first().getAttribute('datetime'),captured);
   assert(!(await entry.isVisible()));
   await history.getByText('Vedi precedente').tap();
   assert(await entry.isVisible());
   assert.equal(await entry.locator('time').getAttribute('datetime'),previous);
   assert.match(await entry.innerText(),/Over 2,5 FT\s+Quota 1,53\s+Esito in attesa/);
   assert.equal(await historyPage.locator('dialog').count(),0);
   await historyPage.evaluate(()=>{
    ArabLive.accept({schema_version:1,enabled:true,fixtures:{'751':{fixture_id:'751',status:'FT',
     goals:{home:3,away:0},halftime:{home:2,away:0},observed_at:new Date().toISOString()}}});
    window.dispatchEvent(new Event('arabsniper-live-update'));
   });
   assert(await entry.isVisible(),'The score refresh keeps the open slot history');
   assert.match(await entry.locator('.mx-triad-won').innerText(),/VINTA/);
   assert.match(await slot.locator('.mx-triad-heading .mx-triad-lost').innerText(),/PERSA/);
   await card.locator('[data-mx-open]').tap();
   const modal=historyPage.locator('dialog');
   const modalHistory=modal.locator('[data-v7-slot="most_probable"] .mx-triad-history');
   await modalHistory.getByText('Vedi precedente').tap();
   assert(await modalHistory.locator('.mx-triad-won').isVisible());
   assert(await modal.evaluate(el=>el.scrollWidth<=el.clientWidth),'Expanded history fits on mobile');
   await modal.locator('[data-mx-close]').tap();
   await historyPage.setViewportSize({width:360,height:800});
   await historyPage.evaluate(()=>{
    ArabLive.accept({schema_version:1,enabled:true,fixtures:{'751':{fixture_id:'751',status:'AET',
     elapsed:120,goals:{home:2,away:3},fulltime:{home:2,away:2},halftime:{home:0,away:1},
     observed_at:new Date(Date.now()+1000).toISOString()}}});
    window.dispatchEvent(new Event('arabsniper-live-update'));
   });
   const scoreboard=card.locator('.cx-score');
   assert.equal(await scoreboard.locator('strong').innerText(),'2–3');
   assert(await scoreboard.getByText('90′ · 2–2',{exact:true}).isVisible());
   assert(await scoreboard.locator('strong').evaluate(el=>
    getComputedStyle(el).whiteSpace==='nowrap'&&el.getClientRects().length===1));
   assert.match(await slot.locator('.mx-triad-heading .mx-triad-won').innerText(),/VINTA/);
   assert(await card.evaluate(el=>el.scrollWidth<=el.clientWidth),'The mobile scoreboard fits the card');
  }finally{await historyPage.close();}
  console.log('PASS compact Gold browser: matrix, live overlays, calendar, origin badges, and per-slot history');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});

