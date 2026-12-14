const assert=require('node:assert/strict');
const path=require('node:path');
const {chromium}=require('playwright');
const roles=['most_probable','recommended_alternative','high_odds_shot'];
function fixture(n){
  const specs=[{kind:'total',period:'ft',side:'over',line:2.5},{kind:'btts',period:'ft',side:'yes'},{kind:'total',period:'ht',side:'over',line:1.5}];
  const choices=specs.map((spec,i)=>({market_id:JSON.stringify(spec),spec,label:['Over 2,5 FT','GG FT','Over 1,5 PT'][i],
    odd:1.82+i*.02,probability:.62-i*.03,ev:[.03,0,-.02][i],fair:.52,tier:'BLU',
    decision_origin:['PREVALENZA_MERCATO','CONVERGENZA_AB','PREVALENZA_CAMPO'][i],motivation:'Lettura '+(i+1),
    quote:{confirmation:'confirmed',quote_verified_at:'2026-12-15T12:00:00Z'}}));
  return {v7:{ranked_policy:'V7_TRIAD_RANKED_20261214',fixture_id:'751',captured_at:'2026-12-15T12:00:00Z',
    kickoff:'2026-12-15T16:00:00Z',statistics:{home_ft:1.8,away_ft:1.1,home_ht:.8,away_ht:.5},
    triad:Object.fromEntries(roles.map(r=>[r,n?{...choices[0],alternatives:choices.slice(1,n)}:{tier:'NO_BET',no_bet_reason:'Quota non confermata'}]))}};
}
async function run(){
 const browser=await chromium.launch({executablePath:process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH||process.env.CHROMIUM_PATH});
 try{
  for(const width of [390,1280]){
   const page=await browser.newPage({viewport:{width,height:820},hasTouch:true,reducedMotion:'reduce'});
   await page.clock.setFixedTime(new Date('2026-12-15T12:05:00Z'));
   await page.setContent('<main id="gold"></main>');
   await page.addStyleTag({path:path.resolve('web/lateral-matrix.css')});
   for(const asset of ['competition-scope.js','gold-explorer-qualification.js','lateral-matrix.js'])
    await page.addScriptTag({path:path.resolve('web',asset)});
   for(const count of [0,1,2,3]){
    await page.evaluate(v=>{document.querySelector('#gold').innerHTML=window.ArabMatrix.triadPanel(v,false,{fixture:{fixture_id:'751',status_short:'NS'}});},fixture(count));
    const slots=page.locator('.mx-ranked-board > li'), slot=slots.first();
    assert.equal(await slots.count(),3);
    if(!count){assert.match(await slot.innerText(),/NO BET.*Quota non confermata/s);continue;}
    const panes=slot.locator('[data-choice-pane]:visible'), next=slot.locator('[data-choice-step="1"]');
    assert.equal(await panes.count(),1);assert.equal(await next.count(),Number(count>1));
    assert.match(await panes.innerText(),/Over 2,5 FT/);
    if(count>1){
     const height=await slot.evaluate(el=>el.clientHeight);
     assert.match(await next.innerText(),/2ª scelta/);await next.click();
     assert.match(await panes.innerText(),/GG FT.*Convergenza.*λ casa.*EV neutro/s);
     assert.equal(await slot.evaluate(el=>el.clientHeight),height);
     assert.match(await slots.nth(1).locator('[data-choice-pane]:visible').innerText(),/Over 2,5 FT/);
     if(count===3){
      await slot.evaluate(el=>{for(const [name,x] of [['touchstart',220],['touchend',60]]){
       const event=new Event(name,{bubbles:true});Object.defineProperty(event,'changedTouches',{value:[{clientX:x,clientY:120}]});el.dispatchEvent(event);}});
      assert.match(await panes.innerText(),/Over 1,5 PT.*Campo.*Osservazione/s);
     }
     await next.focus();await page.keyboard.press('ArrowRight');assert.match(await panes.innerText(),/Over 2,5 FT/);
    }
    assert.doesNotMatch(await slot.innerText(),/propost[ae] precedent/i);
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
   }
   await page.close();
  }
  console.log('PASS Gold ranked board: 0/1/2/3, desktop 1280 and mobile 390, arrows, touch, keyboard and stable height');
 }finally{await browser.close();}
}
run().catch(e=>{console.error(e);process.exitCode=1;});