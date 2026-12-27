// diag count 8 test_stripe_access.mjs temporary
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<8;i++)console.log('::error title=diagcount::x');process.exit(1);});
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {readFileSync} from 'node:fs';
import worker,{PLANS,SUBSCRIPTION_PLANS,PASS_PLANS,fulfill,access,verifySignature} from '../workers/stripe-access/worker.mjs';
const clock=Math.floor(Date.now()/1000);
function database(){const db=new DatabaseSync(':memory:');db.exec(readFileSync(new URL('../workers/stripe-access/schema.sql',import.meta.url),'utf8'));return {prepare(sql){return {bind(...args){return {run:async()=>db.prepare(sql).run(...args),all:async()=>({results:db.prepare(sql).all(...args)})}}}},db};}
function mock(routes){globalThis.fetch=async(url,opts)=>{const u=new URL(url);const value=routes[u.pathname];assert(value,'Unexpected request '+url);return Response.json(typeof value==='function'?value(u,opts):value);};}
function setup(plan='pass3d'){
 const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only',ACCESS_DB:database()};
 const event={type:'checkout.session.completed',created:clock,livemode:true,data:{object:{id:'cs_example',payment_status:'paid'}}};
 const session={id:'cs_example',mode:'payment',status:'complete',payment_status:'paid',livemode:true,created:clock-10,currency:'eur',amount_total:PLANS[plan].amount,customer_details:{email:'User@Example.com'},payment_intent:'pi_example',line_items:{has_more:false,data:[{quantity:1,price:{id:PLANS[plan].price}}]}};
 const routes={'/v1/checkout/sessions/cs_example':session,'/v1/payment_intents/pi_example':{status:'succeeded',latest_charge:{refunded:false,amount_refunded:0,disputed:false}},'/v1/customers':{data:[],has_more:false}};mock(routes);return {env,event,session,routes};
}
test('Daily/weekly pass, duplicate delivery, exact expiry',async()=>{
 for(const plan of ['pass3d','pass14d']){const {env,event}=setup(plan);await fulfill(env,event);await fulfill(env,{...event,created:clock+60});let row=env.ACCESS_DB.db.prepare('SELECT * FROM passes').get();assert.equal(row.expires_at,clock+PLANS[plan].seconds);assert.equal((await access(env,'user@example.com',clock+10)).active,true);assert.equal((await access(env,'user@example.com',row.expires_at)).active,false);}
});
test('Wrong price, unpaid, wrong total, unrelated product never grants',async()=>{
 for(const change of [s=>s.payment_status='unpaid',s=>s.amount_total=1,s=>s.line_items.data[0].price.id='price_other',s=>s.line_items.data[0].quantity=2]){const {env,event,session}=setup();change(session);await fulfill(env,event);assert.equal(env.ACCESS_DB.db.prepare('SELECT COUNT(*) n FROM passes').get().n,0);}
});
test('Delayed payment waits for success event',async()=>{const {env,event}=setup();event.data.object.payment_status='unpaid';await fulfill(env,event);assert.equal(env.ACCESS_DB.db.prepare('SELECT COUNT(*) n FROM passes').get().n,0);await fulfill(env,{...event,type:'checkout.session.async_payment_succeeded',created:clock+100});assert.equal(env.ACCESS_DB.db.prepare('SELECT starts_at FROM passes').get().starts_at,clock+100);});
test('Refunds revoke and late success cannot regrant',async()=>{const {env,event,routes}=setup();await fulfill(env,event);await fulfill(env,{type:'charge.refunded',data:{object:{payment_intent:'pi_example'}}});await fulfill(env,event);assert.equal((await access(env,'user@example.com',clock+1)).active,false);});
test('Refund before first fulfillment still revoked',async()=>{const {env,event,routes}=setup();routes['/v1/payment_intents/pi_example'].latest_charge.refunded=true;await fulfill(env,event);assert.equal((await access(env,'user@example.com',clock+1)).active,false);});
test('Signature valid, tamper, expiry, multiple v1 values',async()=>{const raw='{"hello":true}',secret='whsec_test';const key=await crypto.subtle.importKey('raw',new TextEncoder().encode(secret),{name:'HMAC',hash:'SHA-256'},false,['sign']);const sig=Buffer.from(await crypto.subtle.sign('HMAC',key,new TextEncoder().encode(clock+'.'+raw))).toString('hex');const h=`t=${clock},v1=${'0'.repeat(64)},v1=${sig}`;assert(await verifySignature(raw,h,secret,clock));assert(!await verifySignature(raw+'x',h,secret,clock));assert(!await verifySignature(raw,h,secret,clock+301));});
test('Monthly examines all same-email customers and allowlists prices',async()=>{const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only'};const sub={status:'active',items:{data:[{price:{id:'price_1UTM5yH763HaPm5Uo2hm0Ped'},current_period_end:clock+500}]},latest_invoice:'in_paid'};const routes={'/v1/customers':{data:[{id:'cus_one'},{id:'cus_two'}],has_more:false},'/v1/subscriptions':u=>({data:u.searchParams.get('customer')==='cus_two'?[sub]:[],has_more:false}),'/v1/invoices/in_paid':{status:'paid'}};mock(routes);assert.equal((await access(env,'user@example.com',clock)).active,true);sub.items.data[0].price.id='price_unrelated';assert.equal((await access(env,'user@example.com',clock)).active,false);sub.items.data[0].price.id='price_1UTM5yH763HaPm5Uo2hm0Ped';routes['/v1/invoices/in_paid'].status='open';assert.equal((await access(env,'user@example.com',clock)).active,true,'paid period still running');assert.equal((await access(env,'user@example.com',clock+501)).active,false);});
test('Preserves VIP, no predictable token and no checkout before setup',async()=>{const env={STRIPE_MODE:'live'};assert.equal((await access(env,'bruno.pirolo@gmail.com')).active,true);assert.equal((await access(env,'bruno.pirolo@gmail.com')).session,undefined);const r=await worker.fetch(new Request('https://worker/api/create-checkout-session',{method:'POST',headers:{Origin:'https://arabsniperbet.com','Content-Type':'application/json'},body:'{"plan":"daily"}'}),env);assert.equal(r.status,410);assert.match((await r.json()).error,/bot Telegram/);});
test('Homepage checkout is closed: purchases only in the bot with verified email',async()=>{
 const {env}=setup();Object.assign(env,{CHECKOUT_ENABLED:'true',STRIPE_WEBHOOK_SECRET:'whsec_test'});
 const request=origin=>new Request('https://worker/api/create-checkout-session',{method:'POST',headers:{Origin:origin,'Content-Type':'application/json'},body:JSON.stringify({plan:'monthly'})});
 const r=await worker.fetch(request('https://arabsniperbet.com'),env);
 assert.equal(r.status,410);assert.match((await r.json()).bot,/ArabSniperBot/);
});
test('Paid time stacks after a Telegram trial and concurrent purchases grant each pass once',async()=>{
 const {env,event,session,routes}=setup('pass3d');
 const until=clock+3600;
 routes['/v1/customers']={data:[{id:'cus_trial'}],has_more:false};
 routes['/v1/subscriptions']={data:[{status:'trialing',trial_end:until,items:{data:[{price:'price_1UTM5yH763HaPm5Uo2hm0Ped'}]}}],has_more:false};
 const other={...session,id:'cs_other',payment_intent:'pi_other'};
 routes['/v1/checkout/sessions/cs_other']=other;
 routes['/v1/payment_intents/pi_other']=routes['/v1/payment_intents/pi_example'];
 const next={...event,data:{object:{id:'cs_other',payment_status:'paid'}}};
 await Promise.all([fulfill(env,event),fulfill(env,next),fulfill(env,next)]);
 const rows=env.ACCESS_DB.db.prepare('SELECT starts_at,expires_at FROM passes ORDER BY starts_at').all();
 assert.deepEqual(rows.map(r=>[r.starts_at,r.expires_at]),[[until,until+3*86400],[until+3*86400,until+6*86400]]);
 assert.equal((await access(env,'user@example.com',until-1)).source,'stripe_subscription');
 assert.equal((await access(env,'user@example.com',until)).source,'stripe_pass');
});
test('Calendar month clamps January 31 to February 28',async()=>{
 const {env,event,session}=setup('pass1m');
 event.created=Date.parse('2027-01-31T11:30:00Z')/1000;
 session.created=event.created-5;
 await fulfill(env,event);
 const row=env.ACCESS_DB.db.prepare('SELECT expires_at FROM passes').get();
 assert.equal(new Date(row.expires_at*1000).toISOString(),'2027-02-28T11:30:00.000Z');
});
test('New recurring plans and legacy monthly grant access with the real plan label',async()=>{
 for(const [plan,offer] of Object.entries(SUBSCRIPTION_PLANS)){
  const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only'};
  const sub={status:'active',cancel_at_period_end:false,items:{data:[{price:{id:offer.price},current_period_end:clock+5000}]},latest_invoice:'in_paid'};
  mock({'/v1/customers':{data:[{id:'cus_one'}],has_more:false},'/v1/subscriptions':{data:[sub],has_more:false},'/v1/invoices/in_paid':{status:'paid',amount_paid:offer.amount}});
  const value=await access(env,'user@example.com',clock);
  assert.equal(value.active,true,plan);assert.equal(value.plan,plan);assert.equal(value.next_renewal_at,clock+5000);
 }
 const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only'};
 const legacy={status:'active',cancel_at_period_end:true,items:{data:[{price:{id:'price_1T6ri6H763HaPm5UiG9xQY5F'},current_period_end:clock+5000}]},latest_invoice:'in_paid'};
 mock({'/v1/customers':{data:[{id:'cus_one'}],has_more:false},'/v1/subscriptions':{data:[legacy],has_more:false},'/v1/invoices/in_paid':{status:'paid',amount_paid:1990}});
 const value=await access(env,'user@example.com',clock);
 assert.equal(value.active,true);assert.equal(value.plan,'monthly');assert.equal(value.next_renewal_at,null);
 legacy.status='incomplete';assert.equal((await access(env,'user@example.com',clock)).active,false);
 legacy.status='past_due';legacy.cancel_at_period_end=false;
 assert.equal((await access(env,'user@example.com',clock)).active,true,'paid period not ended');
 assert.equal((await access(env,'user@example.com',clock+5001)).active,false,'failed renewal does not extend access');
});
test('Refunded subscription invoice does not grant access',async()=>{
 const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only'};
 const sub={status:'active',items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price},current_period_end:clock+5000}]},latest_invoice:'in_paid'};
 mock({'/v1/customers':{data:[{id:'cus_one'}],has_more:false},'/v1/subscriptions':{data:[sub],has_more:false},
  '/v1/invoices/in_paid':{status:'paid',amount_paid:1499,payments:{data:[{status:'paid',amount_paid:1499,payment:{type:'payment_intent',payment_intent:'pi_refunded'}}]}},
  '/v1/payment_intents/pi_refunded':{status:'succeeded',latest_charge:{refunded:true,amount_refunded:1499,disputed:false}}});
 assert.equal((await access(env,'user@example.com',clock)).active,false);
});
test('Unpaid renewal invoice for the running period does not grant access (past_due roll-over)',async()=>{
 const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only'};
 const sub={status:'past_due',cancel_at_period_end:false,latest_invoice:'in_renewal',
  items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price},current_period_start:clock-100,current_period_end:clock+5000}]}};
 const invoice={status:'open',amount_due:1499,billing_reason:'subscription_cycle',
  lines:{data:[{period:{start:clock-100,end:clock+5000}}]}};
 mock({'/v1/customers':{data:[{id:'cus_one'}],has_more:false},'/v1/subscriptions':{data:[sub],has_more:false},'/v1/invoices/in_renewal':invoice});
 assert.equal((await access(env,'user@example.com',clock)).active,false,'failed renewal period is not free');
 sub.status='active';
 assert.equal((await access(env,'user@example.com',clock)).active,false,'unpaid current cycle invoice');
 invoice.billing_reason='subscription_update';
 assert.equal((await access(env,'user@example.com',clock)).active,true,'proration invoice does not cut a paid period');
 invoice.billing_reason='subscription_cycle';invoice.lines.data[0].period.start=clock+5000;
 assert.equal((await access(env,'user@example.com',clock)).active,true,'future renewal invoice does not cut the paid period');
});
test('Webhook invalidates Gold cache for the Stripe customer email and for disputes',async()=>{
 const accessDb=database(),db=accessDb.db;
 db.exec(readFileSync(new URL('../workers/stripe-access/renewal-schema.sql',import.meta.url),'utf8'));
 const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only',GOLD_RENEWAL_ENABLED:'true',ACCESS_DB:accessDb};
 const seed=email=>db.prepare('INSERT INTO gold_access_cache VALUES (?,?,?)').run(email,'{"active":false}',clock+300);
 seed('user@example.com');seed('other@example.com');
 const session={id:'cs_sub',livemode:true,mode:'subscription',status:'complete',payment_status:'paid',
  customer:'cus_one',customer_details:{email:'other@example.com'},
  line_items:{has_more:false,data:[{quantity:1,price:{id:SUBSCRIPTION_PLANS.monthly.price}}]}};
 mock({'/v1/checkout/sessions/cs_sub':session,'/v1/customers/cus_one':{id:'cus_one',email:'user@example.com'},
  '/v1/charges/ch_one':{id:'ch_one',payment_intent:'pi_sub',customer:'cus_one'}});
 await fulfill(env,{type:'checkout.session.completed',created:clock,data:{object:{id:'cs_sub',payment_status:'paid'}}});
 assert.equal(db.prepare('SELECT COUNT(*) n FROM gold_access_cache').get().n,0,'both checkout and customer emails invalidated');
 seed('user@example.com');
 await fulfill(env,{type:'charge.dispute.created',created:clock,data:{object:{charge:'ch_one'}}});
 assert.equal(db.prepare('SELECT COUNT(*) n FROM gold_access_cache').get().n,0,'dispute invalidates via charge customer');
});

test('One-time bot pass: verified email, stacking after pass+trial, idempotent webhook',async()=>{
 const accessDb=database(),db=accessDb.db;
 db.exec(readFileSync(new URL('../workers/stripe-access/telegram-trial-schema.sql',import.meta.url),'utf8'));
 const env={STRIPE_MODE:'live',STRIPE_SECRET_KEY:'test-only',ACCESS_DB:accessDb};
 const trialEnd=clock+2*86400, passEnd=trialEnd+3*86400;
 // Existing contiguous time: trial until trialEnd, old pass until passEnd.
 db.prepare('INSERT INTO passes VALUES (?,?,?,?,?,?,0)').run('cs_old','user@example.com','pass3d','pi_old',trialEnd,passEnd);
 db.prepare("INSERT INTO telegram_bot_checkouts(email,telegram_id,plan,checkout_id,checkout_url,expires_at,status,created_at) VALUES ('user@example.com','42','weekly','cs_pass','https://checkout.stripe.com/x',?,'open',?)").run(clock+3600,clock);
 const session={id:'cs_pass',mode:'payment',status:'complete',payment_status:'paid',livemode:true,created:clock-10,
  currency:'eur',amount_total:PASS_PLANS.weekly_pass.amount,customer:'cus_one',
  customer_details:{email:'typed-elsewhere@example.com'},payment_intent:'pi_pass',
  metadata:{kind:'gold_pass',plan:'weekly',email:'user@example.com',source:'telegram_bot'},
  line_items:{has_more:false,data:[{quantity:1,price:{id:PASS_PLANS.weekly_pass.price}}]}};
 mock({'/v1/checkout/sessions/cs_pass':session,
  '/v1/payment_intents/pi_pass':{status:'succeeded',latest_charge:{refunded:false,amount_refunded:0,disputed:false}},
  '/v1/payment_intents/pi_old':{status:'succeeded',latest_charge:{refunded:false,amount_refunded:0,disputed:false}},
  '/v1/customers':{data:[{id:'cus_one',email:'user@example.com'}],has_more:false},
  '/v1/subscriptions':{data:[{status:'trialing',trial_end:trialEnd,cancel_at:trialEnd,latest_invoice:null,
    items:{data:[{price:{id:SUBSCRIPTION_PLANS.monthly.price},current_period_end:trialEnd}]}}],has_more:false}});
 const event={type:'checkout.session.completed',created:clock,livemode:true,data:{object:{id:'cs_pass',payment_status:'paid'}}};
 await fulfill(env,event);await fulfill(env,{...event,created:clock+120});
 const rows=db.prepare("SELECT * FROM passes WHERE plan='weekly_pass'").all();
 assert.equal(rows.length,1,'duplicate webhook grants once');
 assert.equal(rows[0].email,'user@example.com','OTP-verified email wins over Checkout typing');
 assert.equal(rows[0].starts_at,passEnd,'7 days stack after trial + existing pass');
 assert.equal(rows[0].expires_at,passEnd+7*86400);
 assert.equal(db.prepare('SELECT COUNT(*) n FROM telegram_bot_checkouts').get().n,0,'pending checkout resolved');
 const value=await access(env,'user@example.com',passEnd+10);
 assert.equal(value.active,true);assert.equal(value.plan,'weekly_pass');assert.equal(value.plan_label,'Gold 7 giorni');
 // Wrong amount for a pass price never grants.
 session.id='cs_bad';session.amount_total=100;session.payment_intent='pi_pass';
 mock({'/v1/checkout/sessions/cs_bad':session});
 await fulfill(env,{type:'checkout.session.completed',created:clock,livemode:true,data:{object:{id:'cs_bad',payment_status:'paid'}}});
 assert.equal(db.prepare("SELECT COUNT(*) n FROM passes WHERE checkout_id='cs_bad'").get().n,0);
});
