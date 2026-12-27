// diag count 4 test_gold_plans.mjs temporary
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<4;i++)console.log('::error title=diagcount::x');process.exit(1);});
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {readFileSync} from 'node:fs';
import worker,{SUBSCRIPTION_PLANS,PASS_PLANS} from '../workers/stripe-access/worker.mjs';
const BOT_PLANS=Object.fromEntries(Object.entries(PASS_PLANS).map(([k,v])=>[k.replace('_pass',''),v]));
import {telegramTrialRoute} from '../workers/stripe-access/telegram-trial.mjs';

const origin='https://arabsniperbet.com';
const now=Math.floor(Date.now()/1000), day=86400;
function dbWrap(db){return {prepare(sql){return {bind(...args){return {all:async()=>({results:db.prepare(sql).all(...args)}),run:async()=>db.prepare(sql).run(...args)}}}}};}

// Gold login: email -> Stripe check -> OTP code (10 min) -> 24h session.
function authFixture({subs=[],passes=[]}={}){
  const db=new DatabaseSync(':memory:');
  for(const f of ['schema.sql','auth-schema.sql','renewal-schema.sql'])
    db.exec(readFileSync(new URL('../workers/stripe-access/'+f,import.meta.url),'utf8'));
  for(const p of passes){
    db.prepare('INSERT INTO passes VALUES (?,?,?,?,?,?,0)').run('cs_'+p.plan,'user@example.com',p.plan,'pi_'+p.plan,now-day,now+3*day);
  }
  const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only',AUTH_ENABLED:'true',AUTH_ORIGIN:origin,
    OTP_SECRET:'a'.repeat(64),RESEND_API_KEY:'test',EMAIL_FROM:'Gold <login@example.com>',
    GOLD_RENEWAL_ENABLED:'true',GOLD_DATA:{get:async()=>({body:'{"matches":[]}'})},ACCESS_DB:dbWrap(db)};
  let mail=null,mailCount=0;
  globalThis.fetch=async(url,options={})=>{
    const u=new URL(url);
    if(u.hostname==='api.resend.com'){mail=JSON.parse(options.body);mailCount++;return Response.json({id:'mail'});}
    if(u.pathname==='/v1/customers')return Response.json({data:subs.length?[{id:'cus_one'}]:[],has_more:false});
    if(u.pathname==='/v1/subscriptions')return Response.json({data:subs,has_more:false});
    if(u.pathname.startsWith('/v1/invoices/'))return Response.json({status:'paid',amount_paid:1499});
    if(u.pathname.startsWith('/v1/payment_intents/'))return Response.json({status:'succeeded',latest_charge:{refunded:false,amount_refunded:0,disputed:false}});
    throw Error('Unexpected '+url);
  };
  const post=(path,body,t=now)=>worker.fetch(new Request(origin+path,{method:'POST',
    headers:{Origin:origin,'Content-Type':'application/json','CF-Connecting-IP':'192.0.2.1'},body:JSON.stringify(body)}),env);
  // worker uses real clock for auth; use current time in requests
  return {db,env,post,mail:()=>mail,mailCount:()=>mailCount};
}
function subFor(plan,status='active'){
  return {status,cancel_at_period_end:false,latest_invoice:'in_paid',
    items:{data:[{price:{id:SUBSCRIPTION_PLANS[plan].price},current_period_end:now+30*day}]}};
}
test('Gold OTP: weekly/monthly/annual subscribers and old pass holders get a code and a 24h session',async()=>{
  for(const plan of ['weekly','monthly','annual']){
    const f=authFixture({subs:[subFor(plan)]});
    const r=await f.post('/api/auth/request-code',{email:'user@example.com'});
    assert.equal(r.status,200,plan);assert.equal(f.mailCount(),1);
    const code=f.mail().text.match(/\d{6}/)[0];
    assert.match(f.mail().text,/Scade tra 10 minuti/);
    const v=await f.post('/api/auth/verify-code',{email:'user@example.com',challenge:(await r.json()).challenge,code});
    assert.equal(v.status,200,plan);
    const data=await v.json();assert.equal(data.active,true);assert.equal(data.plan,plan);
    assert.ok(data.session_expires_at>now+86000&&data.session_expires_at<=now+86400+5,'session is 24h, code is 10min');
  }
  const f=authFixture({passes:[{plan:'pass14d'}]});
  const r=await f.post('/api/auth/request-code',{email:'user@example.com'});
  assert.equal(r.status,200,'old pass');
  const v=await f.post('/api/auth/verify-code',{email:'user@example.com',challenge:(await r.json()).challenge,code:f.mail().text.match(/\d{6}/)[0]});
  assert.equal(v.status,200);assert.equal((await v.json()).plan,'pass14d');
});
test('Gold OTP: email without Stripe access gets no code and no email',async()=>{
  const f=authFixture({subs:[]});
  const r=await f.post('/api/auth/request-code',{email:'nobody@example.com'});
  assert.equal(r.status,403);assert.equal(f.mailCount(),0);
  assert.equal(f.db.prepare('SELECT COUNT(*) n FROM gold_codes').get().n,0);
  assert.match((await r.json()).error,/ArabSniperBot/);
});
test('Gold OTP: wrong and expired codes never open a session',async()=>{
  const f=authFixture({subs:[subFor('monthly')]});
  const r=await f.post('/api/auth/request-code',{email:'user@example.com'});
  const challenge=(await r.json()).challenge,code=f.mail().text.match(/\d{6}/)[0];
  const bad=code==='000000'?'000001':'000000';
  assert.equal((await f.post('/api/auth/verify-code',{email:'user@example.com',challenge,code:bad})).status,400);
  f.db.prepare('UPDATE gold_codes SET expires_at=?').run(now-1);
  assert.equal((await f.post('/api/auth/verify-code',{email:'user@example.com',challenge,code})).status,400);
  assert.equal(f.db.prepare('SELECT COUNT(*) n FROM gold_sessions').get().n,0);
});

// Bot: piani/acquisto/gestione/reset with verified email.
function botFixture({accessValue={active:false},subs=[],priceIds=null,sessions={}}={}){
  const db=new DatabaseSync(':memory:');
  db.exec(readFileSync(new URL('../workers/stripe-access/telegram-trial-schema.sql',import.meta.url),'utf8'));
  db.exec(readFileSync(new URL('../workers/stripe-access/telegram-campaign-schema.sql',import.meta.url),'utf8'));
  db.exec(readFileSync(new URL('../workers/stripe-access/schema.sql',import.meta.url),'utf8'));
  const env={TELEGRAM_TRIAL_ENABLED:'true',TELEGRAM_PLANS_ENABLED:'true',TELEGRAM_RESET_2027_ENABLED:'true',
    TELEGRAM_BOT_TOKEN:'bot-test',TELEGRAM_WEBHOOK_SECRET:'webhook-secret',TELEGRAM_TRIAL_HMAC_SECRET:'h'.repeat(32),
    STRIPE_SECRET_KEY:'sk_test',RESEND_API_KEY:'resend-test',EMAIL_FROM:'noreply@example.org',ACCESS_DB:dbWrap(db)};
  const outs=[],calls=[],customers=subs.length?[{id:'cus_one',email:'person@example.com'}]:[];
  const checkoutSessions=new Map(Object.entries(sessions));let checkoutCount=0;
  globalThis.fetch=async(url,options={})=>{
    const u=new URL(url),fields=options.body instanceof URLSearchParams?options.body:null;
    calls.push({path:u.pathname,method:options.method,fields});
    if(u.hostname==='api.resend.com'){outs.push({type:'email',code:JSON.parse(options.body).text.match(/\d{6}/)[0]});return Response.json({id:'mail'});}
    if(u.hostname==='api.telegram.org'){outs.push({type:'telegram',message:JSON.parse(options.body).text});return Response.json({ok:true});}
    if(u.pathname==='/v1/customers'&&options.method==='POST'){customers.push({id:'cus_new',email:fields.get('email')});return Response.json(customers.at(-1));}
    if(u.pathname==='/v1/customers')return Response.json({data:customers,has_more:false});
    if(u.pathname==='/v1/subscriptions'&&options.method==='GET')return Response.json({data:subs,has_more:false});
    if(u.pathname==='/v1/subscriptions'&&options.method==='POST'){
      return Response.json({id:'sub_trial',status:'trialing',trial_end:Number(fields.get('trial_end')),cancel_at:Number(fields.get('cancel_at'))});
    }
    if(u.pathname==='/v1/checkout/sessions'&&options.method==='POST'){
      const id='cs_bot'+(++checkoutCount);
      checkoutSessions.set(id,{id,status:'open',payment_status:'unpaid',url:'https://checkout.stripe.com/c/pay/'+id});
      return Response.json(checkoutSessions.get(id));
    }
    const sessionMatch=u.pathname.match(/^\/v1\/checkout\/sessions\/([^/]+)(\/expire)?$/);
    if(sessionMatch&&checkoutSessions.has(sessionMatch[1])){
      const session=checkoutSessions.get(sessionMatch[1]);
      if(sessionMatch[2])session.status='expired';
      return Response.json(session);
    }
    if(u.pathname==='/v1/billing_portal/sessions')return Response.json({url:'https://billing.stripe.com/p/session/test'});
    throw Error('Unexpected '+url);
  };
  const at=Date.parse('2027-01-15T12:00:00+01:00')/1000;
  const send=(chat,msg,t=at)=>telegramTrialRoute(new Request(origin+'/api/telegram-webhook',{method:'POST',
    headers:{'X-Telegram-Bot-Api-Secret-Token':'webhook-secret'},
    body:JSON.stringify({message:{chat:{type:'private',id:chat},from:{id:chat},text:msg}})}),
    env,async(_e,_email,t)=>typeof accessValue==='function'?accessValue(t):accessValue,SUBSCRIPTION_PLANS.monthly.price,t,{plans:BOT_PLANS,priceIds:priceIds||Object.values(SUBSCRIPTION_PLANS).map(p=>p.price)});
  const code=()=>outs.filter(x=>x.type==='email').at(-1)?.code;
  const last=()=>outs.filter(x=>x.type==='telegram').at(-1)?.message||'';
  return {db,env,outs,calls,send,code,last,at,checkoutSessions};
}
test('Bot /piani lists one-time passes and /mensile creates a payment checkout for the verified email',async()=>{
  const b=botFixture();
  await b.send(42,'/piani');assert.match(b.last(),/6,99 € · 7 giorni/);assert.match(b.last(),/14,99 € · 30 giorni/);assert.match(b.last(),/119 € · 365 giorni/);
  assert.match(b.last(),/nessun rinnovo automatico/);assert.match(b.last(),/maggiori campionati/);assert.match(b.last(),/bookmaker/);
  await b.send(42,'/mensile');assert.match(b.last(),/Pagamento unico, nessun rinnovo/);
  await b.send(42,'person@example.com');await b.send(42,b.code());
  const checkout=b.calls.find(c=>c.path==='/v1/checkout/sessions');
  assert(checkout);assert.equal(checkout.fields.get('mode'),'payment');
  assert.equal(checkout.fields.get('line_items[0][price]'),PASS_PLANS.monthly_pass.price);
  assert.equal(checkout.fields.get('metadata[kind]'),'gold_pass');
  assert.equal(checkout.fields.get('metadata[email]'),'person@example.com');
  assert.equal(checkout.fields.get('subscription_data[metadata][plan]'),null,'no subscription is created');
  assert.match(b.last(),/checkout\.stripe\.com/);assert.match(b.last(),/nessuna disdetta/);assert.match(b.last(),/codice email/);
});
test('Bot pass stacks on an active pass/trial instead of blocking the purchase',async()=>{
  for(const accessValue of [
    {active:true,source:'stripe_pass',plan:'weekly_pass',expires_at:now+day},
    {active:true,source:'stripe_subscription',plan:'monthly',subscription_status:'trialing',is_trial:true,expires_at:now+day}]){
    const b=botFixture({accessValue,subs:accessValue.is_trial?[{status:'trialing',cancel_at:now+day,items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price}}]}}]:[]});
    await b.send(42,'/annuale');await b.send(42,'person@example.com');await b.send(42,b.code());
    assert.equal(checkoutPosts(b),1,'stacking checkout created');
    assert.match(b.last(),/si aggiungeranno a quella scadenza/);
  }
});
test('Bot blocks a pass overlapping a legacy renewing subscription, allows it after cancellation is scheduled',async()=>{
  const legacy=cancel=>({status:'active',cancel_at_period_end:cancel,items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price}}]}});
  const blocked=botFixture({subs:[legacy(false)]});
  await blocked.send(42,'/mensile');await blocked.send(42,'person@example.com');await blocked.send(42,blocked.code());
  assert.equal(checkoutPosts(blocked),0);assert.match(blocked.last(),/doppio addebito/);assert.match(blocked.last(),/\/gestisci/);
  const allowed=botFixture({accessValue:{active:true,source:'stripe_subscription',plan:'monthly',cancel_at_period_end:true,expires_at:now+day},subs:[legacy(true)]});
  await allowed.send(42,'/mensile');await allowed.send(42,'person@example.com');await allowed.send(42,allowed.code());
  assert.equal(checkoutPosts(allowed),1,'pass stacks after the paid period');
});
test('Bot /gestisci and /stato for a pass: expiry, no renewal, no portal',async()=>{
  const b=botFixture({accessValue:{active:true,source:'stripe_pass',plan:'monthly_pass',plan_label:'Gold 30 giorni',expires_at:now+day}});
  await b.send(42,'/gestisci');await b.send(42,'person@example.com');await b.send(42,b.code());
  assert.match(b.last(),/Nessun vecchio abbonamento/);assert.match(b.last(),/nessuna disdetta/);
  assert.equal(b.calls.filter(c=>c.path==='/v1/billing_portal/sessions').length,0);
  const c=botFixture({accessValue:{active:true,source:'stripe_pass',plan:'monthly_pass',plan_label:'Gold 30 giorni',expires_at:now+day}});
  await c.send(42,'/stato');await c.send(42,'person@example.com');await c.send(42,c.code());
  assert.match(c.last(),/Scadenza:/);assert.match(c.last(),/Nessun rinnovo automatico/);
});
test('Bot /gestisci returns the Stripe portal for the verified email',async()=>{
  const b=botFixture({subs:[{status:'active',items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price}}]}}]});
  await b.send(42,'/gestisci');await b.send(42,'person@example.com');await b.send(42,b.code());
  assert.match(b.last(),/billing\.stripe\.com/);
});
test('Trial reset until 31/01/2027: returning users claim once, ledger is separate',async()=>{
  const b=botFixture();
  b.db.prepare('INSERT INTO telegram_trial_claims VALUES (?,?,?,?,?,?)')
    .run('person@example.com','42',b.at-700000,b.at-95200,'granted','sub_old');
  await b.send(42,'/prova');assert.match(b.last(),/31\/01\/2027/);
  await b.send(42,'person@example.com');await b.send(42,b.code());
  const claim=b.db.prepare('SELECT * FROM telegram_campaign_claims').get();
  assert.equal(claim.campaign,'gold-reset-2027-01');assert.equal(claim.status,'granted');
  assert.equal(claim.expires_at,b.at+7*day);
  const sub=b.calls.find(c=>c.path==='/v1/subscriptions'&&c.method==='POST');
  assert.equal(sub.fields.get('items[0][price]'),SUBSCRIPTION_PLANS.monthly.price,'trial on new monthly');
  assert.equal(sub.fields.get('cancel_at'),sub.fields.get('trial_end'));
  await b.send(42,'person@example.com');
  assert.match(b.last(),/già usato la prova/);
  // After the window the reset no longer grants.
  const late=botFixture();
  const after=Date.parse('2027-02-01T00:00:01+01:00')/1000;
  await late.send(42,'/prova',after);assert.doesNotMatch(late.last(),/anche se hai già provato/);
});
test('Trial reset does not consume the claim for a paid auto-renewing subscriber',async()=>{
  const b=botFixture({accessValue:{active:true,source:'stripe_subscription',plan:'monthly',subscription_status:'active',is_trial:false,expires_at:now+day}});
  await b.send(42,'/prova');await b.send(42,'person@example.com');await b.send(42,b.code());
  assert.equal(b.db.prepare('SELECT COUNT(*) n FROM telegram_campaign_claims').get().n,0);
  assert.match(b.last(),/resta disponibile/);
});

function seedCheckout(b,{plan='monthly',checkoutId='cs_old',expiresAt,status='open'}){
  b.db.prepare('INSERT INTO telegram_bot_checkouts(email,telegram_id,plan,checkout_id,checkout_url,expires_at,status,created_at) VALUES (?,?,?,?,?,?,?,?)')
    .run('person@example.com','42',plan,checkoutId,'https://checkout.stripe.com/c/pay/'+checkoutId,expiresAt,status,expiresAt-3600);
}
const checkoutPosts=b=>b.calls.filter(c=>c.path==='/v1/checkout/sessions'&&c.method==='POST').length;

test('Bot purchase recovers after an expired checkout and after a plan switch',async()=>{
  const expired=botFixture({sessions:{cs_old:{id:'cs_old',status:'open',payment_status:'unpaid',url:'https://checkout.stripe.com/c/pay/cs_old'}}});
  seedCheckout(expired,{expiresAt:expired.at-10});
  await expired.send(42,'/mensile');await expired.send(42,'person@example.com');await expired.send(42,expired.code());
  assert.equal(checkoutPosts(expired),1,'new checkout after expiry');
  assert.match(expired.last(),/checkout\.stripe\.com/);
  assert.equal(expired.db.prepare('SELECT status FROM telegram_bot_checkouts').get().status,'open');

  const switched=botFixture({sessions:{cs_old:{id:'cs_old',status:'open',payment_status:'unpaid',url:'https://checkout.stripe.com/c/pay/cs_old'}}});
  seedCheckout(switched,{plan:'weekly',expiresAt:switched.at+3600});
  await switched.send(42,'/mensile');await switched.send(42,'person@example.com');await switched.send(42,switched.code());
  assert.equal(switched.checkoutSessions.get('cs_old').status,'expired','old plan link expired first');
  assert.equal(checkoutPosts(switched),1);
  assert.equal(switched.db.prepare('SELECT plan FROM telegram_bot_checkouts').get().plan,'monthly');
});

test('Bot verifies a completed pass payment before a new checkout, then allows intentional stacking',async()=>{
  const paidPass={id:'cs_old',mode:'payment',status:'complete',payment_status:'paid',metadata:{kind:'gold_pass',plan:'monthly'},url:'https://checkout.stripe.com/c/pay/cs_old'};
  const uncredited=botFixture({sessions:{cs_old:paidPass}});
  seedCheckout(uncredited,{expiresAt:uncredited.at-7200});
  await uncredited.send(42,'/mensile');await uncredited.send(42,'person@example.com');await uncredited.send(42,uncredited.code());
  assert.equal(checkoutPosts(uncredited),0,'paid but not credited: no second payable link');
  assert.match(uncredited.last(),/in verifica/);

  const credited=botFixture({sessions:{cs_old:paidPass}});
  seedCheckout(credited,{expiresAt:credited.at-7200});
  credited.db.prepare('INSERT INTO passes VALUES (?,?,?,?,?,?,0)').run('cs_old','person@example.com','monthly_pass','pi_old',credited.at,credited.at+30*day);
  await credited.send(42,'/mensile');await credited.send(42,'person@example.com');await credited.send(42,credited.code());
  assert.equal(checkoutPosts(credited),1,'credited payment resolves the pending row');

  const oldSub=botFixture({sessions:{cs_old:{id:'cs_old',mode:'subscription',status:'complete',payment_status:'paid',url:'https://checkout.stripe.com/c/pay/cs_old'}}});
  seedCheckout(oldSub,{expiresAt:oldSub.at-7200});
  await oldSub.send(42,'/mensile');await oldSub.send(42,'person@example.com');await oldSub.send(42,oldSub.code());
  assert.equal(checkoutPosts(oldSub),1,'an old subscription checkout never blocks a pass forever');
});
test('Bot manage and double-purchase block also cover old/legacy monthly prices',async()=>{
  const priceIds=[...Object.values(SUBSCRIPTION_PLANS).map(p=>p.price),'price_old_monthly'];
  const legacySub=status=>({status,cancel_at_period_end:false,items:{data:[{price:{id:'price_old_monthly'}}]}});
  const manage=botFixture({subs:[legacySub('active')],priceIds});
  await manage.send(42,'/gestisci');await manage.send(42,'person@example.com');await manage.send(42,manage.code());
  assert.match(manage.last(),/billing\.stripe\.com/,'old monthly subscriber reaches the portal');

  const blocked=botFixture({subs:[legacySub('past_due')],priceIds});
  await blocked.send(42,'/mensile');await blocked.send(42,'person@example.com');await blocked.send(42,blocked.code());
  assert.equal(checkoutPosts(blocked),0,'past_due old monthly blocks an overlapping pass');
  assert.match(blocked.last(),/vecchio abbonamento/);
});

test('Trial reset is not consumed when a pass masks a paid renewing subscription',async()=>{
  const b=botFixture({
    accessValue:{active:true,source:'stripe_pass',plan:'pass14d',expires_at:now+day},
    subs:[{status:'active',cancel_at_period_end:false,items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price}}]}}]});
  await b.send(42,'/prova');await b.send(42,'person@example.com');await b.send(42,b.code());
  assert.equal(b.db.prepare('SELECT COUNT(*) n FROM telegram_campaign_claims').get().n,0);
  assert.match(b.last(),/resta disponibile/);
});

test('Trial reset stacks after a paid subscription with cancellation already scheduled',async()=>{
  const b=botFixture({
    accessValue:t=>t<b.at+day?{active:true,source:'stripe_subscription',plan:'monthly',subscription_status:'active',is_trial:false,cancel_at_period_end:true,expires_at:b.at+day}:{active:false},
    subs:[{status:'active',cancel_at_period_end:true,items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price}}]}}]});
  await b.send(42,'/prova');await b.send(42,'person@example.com');await b.send(42,b.code());
  const claim=b.db.prepare('SELECT * FROM telegram_campaign_claims').get();
  assert.equal(claim.status,'granted');
  assert.equal(claim.expires_at,b.at+day+7*day,'free week starts at paid period end');
});

test('A reserved reset claim whose Stripe write never landed grants a full week on retry',async()=>{
  const b=botFixture();
  b.db.prepare('INSERT INTO telegram_campaign_claims(campaign,email,telegram_id,requested_at,base_expires_at,expires_at,status) VALUES (?,?,?,?,?,?,?)')
    .run('gold-reset-2027-01','person@example.com','42',b.at-8*day,b.at-8*day,b.at-day,'reserved');
  await b.send(42,'/prova');await b.send(42,'person@example.com');await b.send(42,b.code());
  const claim=b.db.prepare('SELECT * FROM telegram_campaign_claims').get();
  assert.equal(claim.status,'granted');
  assert.equal(claim.expires_at,b.at+7*day,'full week from the successful retry');
});

test('Bot intent expires and a code for a changed operation does not execute',async()=>{
  const stale=botFixture();
  await stale.send(42,'/mensile');
  await stale.send(42,'person@example.com',stale.at+1801);
  assert.match(stale.last(),/Sessione scaduta/);
  assert.equal(stale.outs.filter(x=>x.type==='email').length,0);

  const changed=botFixture();
  await changed.send(42,'/mensile');await changed.send(42,'person@example.com');
  const code=changed.code();
  await changed.send(42,'/gestisci');await changed.send(42,code);
  assert.match(changed.last(),/cambiato operazione/);
  assert.equal(checkoutPosts(changed),0);
  assert.equal(changed.calls.filter(c=>c.path==='/v1/billing_portal/sessions').length,0);
});
