// Real browser, entirely synthetic OTP, entitlement and Stripe responses.
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const web=path.join(__dirname,'../web');
const origin='https://gold-test.example', target='/gold-dashboard-live.html';
const now=Date.parse('2026-11-11T16:00:00Z')/1000, sessionEnd=now+86400;
const plans=[['pass3d','Gold 3 giorni',500,450],['pass14d','Gold 14 giorni',1500,1350],['pass1m','Gold mensile',2900,2610]];
module.exports=async function checkGoldAccess(browser) {
 const context=await browser.newContext({timezoneId:'America/Los_Angeles',viewport:{width:1280,height:920}});
 try {
  const page=await context.newPage();await page.clock.install({time:now*1000});
  let hours=72,promo=false,renewals=[],privateReads=0,authenticated=true,serverTime=now,report=null,shadowReport=null,reserveReport=null;
  function session() {return {email:'cliente.con.indirizzo.molto.lungo@example.test',authenticated:true,active:hours>0,
   expires_at:now+hours*3600,server_time:serverTime,session_expires_at:sessionEnd,
   renewal:{enabled:true,promo_eligible:promo,plans:plans.map(([key,label,amount,discount])=>({key,label,amount,payable_amount:promo?discount:amount}))}};}
  await page.route('**/*',async route=>{
   const request=route.request(),u=new URL(request.url());
   if(u.origin==='https://checkout.stripe.com')return route.fulfill({body:'Checkout di prova',contentType:'text/plain'});
   if(u.origin!==origin)return route.abort();
   if(u.pathname==='/api/auth/session')return route.fulfill(authenticated?{json:session()}:{status:401,json:{active:false}});
   if(u.pathname==='/api/auth/request-code')return route.fulfill({json:{ok:true,challenge:'a'.repeat(64)}});
   if(u.pathname==='/api/auth/verify-code'){authenticated=true;return route.fulfill({json:session()});}
   if(u.pathname==='/api/auth/renew'){
    renewals.push(request.postDataJSON());return route.fulfill({json:{url:'https://checkout.stripe.com/c/pay/cs_simulated'}});
   }
   if(u.pathname.startsWith('/api/gold-data/')){
    privateReads++;
    if(!authenticated||hours<=0)return route.fulfill({status:authenticated?403:401,json:{error:'Gold riservata'}});
    const board={matches:[],date:'2026-11-11',_gold_shortlist:report};
    if(u.pathname.endsWith('arab_quote_model_research.json'))return route.fulfill({json:{
     _gold_browser_days:{'arab_quote_day1.json':board},_gold_shadow:shadowReport,
     _gold_triad_reserves_by_day:{'2026-11-11':reserveReport},
    }});
    return route.fulfill({json:board});
   }
   const file=path.join(web,u.pathname),ext=path.extname(file);
   if(['.html','.js','.css'].includes(ext)&&fs.existsSync(file))return route.fulfill({path:file,contentType:{'.html':'text/html','.js':'application/javascript','.css':'text/css'}[ext]});
   return route.fulfill({status:404,body:''});
  });
  const panel=page.locator('#goldAccess'),state=page.locator('#goldAccessState'),workspace=page.locator('.gold-workspace');
  const visit=async(h,p=false,suffix='')=>{hours=h;promo=p;await page.goto(origin+target+suffix);await panel.waitFor({state:'visible'});};
  await visit(72);assert.equal(await state.textContent(),'ATTIVO');assert.equal(await panel.getAttribute('data-tone'),'green');
  assert.equal(await page.locator('#goldAccessExpiry').textContent(),'14/11/2026 17:00');
  const deskPanel=await panel.boundingBox(),deskBrand=await page.locator('.brand').boundingBox();assert(deskPanel.x>deskBrand.x+deskBrand.width,'Desktop panel at the top right');
  await visit(36,true);assert.equal(await state.textContent(),'IN SCADENZA');assert.equal(await panel.getAttribute('data-tone'),'yellow');
  assert.equal(await page.locator('#goldAccessExpiry').textContent(),'13/11/2026 05:00');
  assert(await page.locator('#goldAccessPromo').isVisible());
  const prior=await page.locator('#goldAccessRemaining').textContent();await page.clock.fastForward(61000);
  assert.notEqual(await page.locator('#goldAccessRemaining').textContent(),prior,'Countdown updates with no reload');
  assert.equal(page.url(),origin+target);
  const shortlist=page.locator('#goldShortlist');
  const shadow=page.locator('#goldShadow');
  const reserves=page.locator('#goldReserves');
  assert.equal(await shortlist.isVisible(),false,'A missing report must not resemble an empty report');
  assert.equal(await shadow.isVisible(),false);
  assert.equal(await reserves.isVisible(),false);
  report={protocol:'v7-weekend-shortlist-v1',status:'experimental',date:'2026-11-11',as_of:'2026-11-11T16:00:00Z',
   historical_fixtures:63,proposals:[],empty_reason:'Campione di prova insufficiente',
   exclusions:[{reason:'Campione storico insufficiente',count:3}]};
  reserveReport={protocol:'gold-triad-reserves-v1',date:'2026-11-11',as_of:'2026-11-11T16:00:00Z',
   sha256:'a'.repeat(64),selected:0,fixtures:{}};
  await page.evaluate(()=>manualRefresh());
  assert.match(await reserves.innerText(),/Nessuna riserva coerente/);
  await shortlist.waitFor({state:'visible'});
  await page.locator('#goldShortlistTitle').click();
  assert(await shortlist.getByText('Nessuna scelta qualificata').isVisible());
  assert.match(await shortlist.innerText(),/63 gare storiche confrontabili/);
  await shortlist.getByText('Motivi delle esclusioni').click();
  assert(await shortlist.getByText('Campione storico insufficiente · 3').isVisible());
  report={...report,as_of:'2026-11-11T16:01:00Z',proposals:[{
   match:'Casa <script> – Trasferta',league:'Campionato di prova',label:'Over 1,5 PT',odd:2.1,
   kickoff:'2026-11-11T19:00:00Z',quote:{bookmaker:'Operatore di prova',provider_updated_at:'2026-11-11T15:56:00Z'},
   model_probability:.6,market_probability:.45,break_even:1/2.1,prudent_edge_pp:4.7,
   historical_evidence:{band:'1.8-2.49',n:47,wins:31,hit_rate_lower_95:.53},
   field_evidence:{form:{home:{for_ft:{xg_mean:1.55}},away:{}}},
   movement:{status:'verified',fair_change_pp:1.2,margin_change_pp:.3,comparable_books:2,reversal:true,
    from:{at:'2026-11-11T13:56:00Z'},to:{at:'2026-11-11T15:56:00Z'}},
   badges:['Dati incompleti'],risks:['Il movimento ha cambiato direzione'],reason:'Scenario prudente verificato',
  }]};
  await page.evaluate(()=>manualRefresh());
  assert.match(await shortlist.innerText(),/1 scelta/);
  assert.match(await shortlist.innerText(),/17:01/);
  assert.match(await shortlist.innerText(),/Casa <script> – Trasferta/);
  assert.match(await shortlist.innerText(),/xG trasferta n.d./);
  const interval={fixture_id:{interval:null},date:{interval:null}};
  const metrics={brier:.16,log_loss:.48,calibration_bins:[{lower:.6,upper:.7,probability:.6,hit_rate:1,n:1}]};
  shadowReport={protocol:'gold-shortlist-shadow-v1',as_of:'2026-11-11T16:01:00Z',window_days:28,
    proposals:2,fixtures:2,observations:4,pending:{n:1,fixtures:1,reasons:{'Esito ufficiale in attesa':1}},
    closed:{n:1,fixtures:1,won:1,lost:0,refunded:0,half_wins:0,half_losses:0},
    hit_rate:{n:1,value:1,interval:[.21,1]},roi:{n:1,value:1.1,intervals:interval},
    clv:{n:0,value:null,intervals:interval},matched:{n:1,fixtures:1,evidence:'insufficient',
     models:{campo:metrics,fair:metrics,v7:metrics,experimental:metrics}},excluded_matched:{n:0},
    missing_quotes:1,stale_quotes:0,incomparable:2,exclusions:{'Campione insufficiente':1}};
  await page.evaluate(()=>manualRefresh());
  await shadow.getByText('Shadow — risultati osservati').click();
  assert.match(await shadow.innerText(),/2 proposte · 2 partite uniche/);
  assert.match(await shadow.innerText(),/ROI virtuale 110%/);
  await shadow.getByText('Confronto abbinato sulle proposte').click();
  assert(await shadow.getByText('Variante sperimentale').isVisible());
  fs.mkdirSync('test-artifacts',{recursive:true});
  await page.screenshot({path:'test-artifacts/gold-access-desktop.png',fullPage:true});
  for(const width of [390,360]){
   await page.setViewportSize({width,height:844});
   await visit(6,true);assert.equal(await panel.getAttribute('data-tone'),'red');assert.equal(await state.textContent(),'IN SCADENZA');
   await page.locator('#goldRenewalSummary').click();
   assert.match(await page.locator('#goldRenewalPlan option').nth(1).textContent(),/13,50/);
   await page.locator('#goldRenewalDiscount').uncheck();assert.match(await page.locator('#goldRenewalPlan option').nth(1).textContent(),/15,00/);
   await page.locator('#goldRenewalDiscount').check();
   const p=await panel.boundingBox(),w=await workspace.boundingBox();assert(p.width<=width&&p.y+p.height<=w.y,'Panel fits without covering the matches');
   assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'No horizontal overflow at '+width);
   if(!(await shortlist.evaluate(e=>e.open)))await page.locator('#goldShortlistTitle').click();
   assert(await shortlist.getByText('Vantaggio prudente 4,7 punti').isVisible());
   if(!(await shadow.evaluate(e=>e.open)))await shadow.getByText('Shadow — risultati osservati').click();
   assert(await shadow.getByText('Pendenti',{exact:true}).isVisible());
   assert(await reserves.isVisible());
   await page.screenshot({path:'test-artifacts/gold-access-mobile-'+width+'.png',fullPage:true});
  }
  await page.locator('#goldRenewalPlan').selectOption('pass14d');
  await Promise.all([page.waitForURL('https://checkout.stripe.com/**'),page.locator('#goldRenewalPay').click()]);
  assert.deepEqual(renewals,[{plan:'pass14d',use_promo:true}]);
  const count=privateReads;await visit(-1,false,'?renewal=success');
  assert.equal(await state.textContent(),'SCADUTO');assert.equal(await panel.getAttribute('data-tone'),'expired');
  assert.equal(await workspace.isVisible(),false);assert.equal(privateReads,count,'Return from Stripe cannot read private matches');
  assert.equal(await shortlist.isVisible(),false,'Expired access hides shortlist data');
  assert.equal(await shadow.isVisible(),false,'Expired access hides shadow data');
  assert.equal(await reserves.isVisible(),false,'Expired access hides reserve data');
  assert.match(await page.locator('#goldAccessMessage').textContent(),/Rientro da Stripe/);
  await page.locator('#goldRenewalSummary').click();
  assert(await page.locator('#goldRenewalPay').isVisible());
  authenticated=false;await page.goto(origin+target);
  await page.locator('#loginEmail').fill('cliente@example.test');await page.locator('#loginButton').click();
  await page.locator('#loginCode').fill('123456');await page.locator('#loginButton').click();
  await panel.waitFor({state:'visible'});assert.equal(await state.textContent(),'SCADUTO');assert.equal(privateReads,count);
  // A visible active panel also locks the sports workspace at the exact boundary.
  await visit(1/3600,false);await workspace.waitFor({state:'visible'});
  hours=0;serverTime=now+2;await page.clock.runFor(2500);
  await workspace.waitFor({state:'hidden'});assert.equal(await state.textContent(),'SCADUTO');
  console.log('Gold access browser: Rome expiry, countdown, 3 states, Stripe redirect, expired OTP, desktop and two mobile widths passed.');
 } finally {await context.close();}
};
if(require.main===module){
 const {chromium}=require('playwright');
 (async()=>{const browser=await chromium.launch({headless:true,executablePath:process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH});try{await module.exports(browser);}finally{await browser.close();}})().catch(err=>{console.error(err);process.exitCode=1;});
}
