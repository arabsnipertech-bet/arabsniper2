/* Telegram DM -> verified email -> no-card, non-renewing Stripe 7-day Gold trial.
   Disabled unless explicitly enabled on the production Cloudflare Worker.
   Never activate trials from channel messages, unverified emails, or arbitrary web requests. */
const DAYS7=7*86400;
const CAMPAIGN='gold-engine-2026-11';
const CAMPAIGN_END=Date.parse('2026-11-19T00:00:00+01:00')/1000;
const campaignOn=(env,now)=>now<CAMPAIGN_END&&(env.TELEGRAM_TRIAL_CAMPAIGN??CAMPAIGN)===CAMPAIGN;
// One-time trial reset: everyone may claim 7 free days once, including people
// who already used a trial/campaign, until 31/01/2027 included (Europe/Rome).
const RESET_CAMPAIGN='gold-reset-2027-01';
const RESET_END=Date.parse('2027-02-01T00:00:00+01:00')/1000;
const resetOn=(env,now)=>now<RESET_END&&env.TELEGRAM_RESET_2027_ENABLED==='true';
const trialMode=(env,now)=>resetOn(env,now)?'reset':campaignOn(env,now)?'campaign':'standard';
const PLAN_LABELS={weekly:'Gold 7 giorni · 6,99 €',monthly:'Gold 30 giorni · 14,99 €',annual:'Gold 365 giorni · 119 €'};
const PLAN_DAYS={weekly:7,monthly:30,annual:365};
const PROMO='Segnali per ogni partita dei maggiori campionati analizzabili: statistica e matematica a confronto con i valori dei bookmaker, per intercettare le migliori occasioni. Gold ti propone le selezioni, poi scegli tu come metterle insieme.';
const EMAIL=/^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const lower=s=>String(s||'').trim().toLowerCase();
const enc=new TextEncoder();
const nowSeconds=()=>Math.floor(Date.now()/1000);
async function mac(secret,value) {
  const key=await crypto.subtle.importKey('raw',enc.encode(secret),{name:'HMAC',hash:'SHA-256'},false,['sign']);
  return Array.from(new Uint8Array(await crypto.subtle.sign('HMAC',key,enc.encode(value))),b=>b.toString(16).padStart(2,'0')).join('');
}
function otp() {
  let x;do{x=crypto.getRandomValues(new Uint32Array(1))[0]}while(x>=4294000000);
  return String(x%1000000).padStart(6,'0');
}
async function first(env,sql,...values){
  return (await env.ACCESS_DB.prepare(sql).bind(...values).all()).results?.[0]||null;
}
async function clearAccessCache(env,email) {
  const hasCache=await first(env,"SELECT name FROM sqlite_schema WHERE type='table' AND name='gold_access_cache'");
  if(hasCache)await env.ACCESS_DB.prepare('DELETE FROM gold_access_cache WHERE email=?').bind(email).run();
}
async function api(env,path,values,method='GET',idempotency) {
  const headers={'Authorization':'Bearer '+env.STRIPE_SECRET_KEY,'Stripe-Version':'2026-08-26.dahlia'};
  let url='https://api.stripe.com/v1'+path,body;
  if(method==='GET')url+='?'+new URLSearchParams(values||{});
  else {headers['Content-Type']='application/x-www-form-urlencoded';body=new URLSearchParams(values||{});}
  if(idempotency)headers['Idempotency-Key']=idempotency;
  const response=await fetch(url,{method,headers,body,signal:AbortSignal.timeout(12000)});
  if(!response.ok)throw Error('stripe_request_failed');
  return response.json();
}
async function sendTelegram(env,chat,text) {
  const r=await fetch('https://api.telegram.org/bot'+env.TELEGRAM_BOT_TOKEN+'/sendMessage',{
    method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({chat_id:chat,text,disable_web_page_preview:true}),
    signal:AbortSignal.timeout(10000)});
  if(!r.ok)throw Error('telegram_send_failed');
}
async function sendEmail(env,email,code,purpose='prova') {
  const r=await fetch('https://api.resend.com/emails',{
    method:'POST',headers:{Authorization:'Bearer '+env.RESEND_API_KEY,'Content-Type':'application/json'},
    body:JSON.stringify({from:env.EMAIL_FROM,to:[email],
      subject:purpose==='prova'?'ArabSniperBet Gold · conferma i tuoi 7 giorni gratuiti':'ArabSniperBet Gold · conferma la tua email',
      text:'Il tuo codice ArabSniperBet Gold è: '+code+
           '\nScade tra 10 minuti. Non condividerlo.'+(purpose==='prova'?' Non è richiesto alcun pagamento né un rinnovo automatico della prova.':'')}),
    signal:AbortSignal.timeout(10000)});
  if(!r.ok)throw Error('resend_unavailable');
}
async function otpLimit(env,key,max,expiresAt) {
  const row=await first(env,
    'INSERT INTO telegram_trial_limits(key,hits,expires_at) VALUES (?,1,?) '+
    'ON CONFLICT(key) DO UPDATE SET hits=hits+1 RETURNING hits',key,expiresAt);
  return row&&row.hits<=max;
}
async function pages(env,path,params={}) {
  const rows=[];let after;
  for(let i=0;i<20;i++) {
    const page=await api(env,path,{...params,limit:'100',...(after?{starting_after:after}:{})});
    if(!Array.isArray(page.data))throw Error('invalid_stripe_page');
    rows.push(...page.data);
    if(!page.has_more)return rows;
    if(!page.data.length)throw Error('invalid_stripe_page');
    after=page.data.at(-1).id;
  }
  throw Error('stripe_page_limit');
}
async function campaignGrant(env,access,email,tgid,now,monthlyPrice,campaign=CAMPAIGN) {
  let claim=await first(env,'SELECT * FROM telegram_campaign_claims WHERE campaign=? AND (email=? OR telegram_id=?) LIMIT 1',campaign,email,tgid);
  if(claim&&(claim.email!==email||claim.telegram_id!==tgid))return {type:'already_claimed'};
  if(claim?.status==='granted')return {type:'granted',expires_at:claim.expires_at};
  if(!claim) {
    // Follow contiguous entitlements, including a pass followed by a longer trial.
    let horizon=now,complete=false;
    for(let i=0;i<100;i++) {
      const current=await access(env,email,horizon);
      if(!current.active){complete=true;break;}
      if(current.source==='vip'&&!current.expires_at)return {type:'unlimited'};
      if(!Number.isSafeInteger(current.expires_at)||current.expires_at<=horizon)throw Error('invalid_entitlement');
      horizon=current.expires_at;
    }
    if(!complete)throw Error('entitlement_chain_limit');
    // A first standard trial may already have reserved this identity at the cutover.
    if(campaign===CAMPAIGN) {
      await env.ACCESS_DB.prepare(
        'INSERT OR IGNORE INTO telegram_campaign_claims (campaign,email,telegram_id,requested_at,base_expires_at,expires_at,status) ' +
        'SELECT ?,?,?,?,?,?,? WHERE NOT EXISTS (' +
        'SELECT 1 FROM telegram_trial_claims WHERE started_at>=? AND (email=? OR telegram_id=?))'
      ).bind(campaign,email,tgid,now,horizon,horizon+DAYS7,'reserved',CAMPAIGN_END,email,tgid).run();
    } else {
      await env.ACCESS_DB.prepare(
        'INSERT OR IGNORE INTO telegram_campaign_claims (campaign,email,telegram_id,requested_at,base_expires_at,expires_at,status) VALUES (?,?,?,?,?,?,?)'
      ).bind(campaign,email,tgid,now,horizon,horizon+DAYS7,'reserved').run();
    }
    claim=await first(env,'SELECT * FROM telegram_campaign_claims WHERE campaign=? AND email=? AND telegram_id=?',campaign,email,tgid);
    if(!claim)return {type:'already_claimed'};
  }
  if(claim.status==='granted')return {type:'granted',expires_at:claim.expires_at};
  if(claim.status!=='reserved')throw Error('campaign_reservation_expired');
  const key=(await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,campaign+':'+email+':'+tgid)).slice(0,32);
  const customers=(await pages(env,'/customers',{email})).filter(c=>lower(c.email)===email);
  const subscriptions=[];
  for(const c of customers)for(const s of await pages(env,'/subscriptions',{customer:c.id,status:'all'}))subscriptions.push({...s,_customer:c.id});
  // Recover successful remote writes even after Stripe's idempotency retention window.
  let subscription=subscriptions.find(s=>s.metadata?.gold_trial_campaign===campaign&&s.metadata?.gold_trial_claim===key);
  if(!subscription) {
    // No Stripe write landed for this reservation (for example a transient
    // failure): re-anchor it to the current contiguous horizon instead of
    // burning the one-time claim or granting a shortened week on retry.
    let horizon=now,complete=false;
    for(let i=0;i<100;i++) {
      const current=await access(env,email,horizon);
      if(!current.active){complete=true;break;}
      if(current.source==='vip'&&!current.expires_at)return {type:'unlimited'};
      if(!Number.isSafeInteger(current.expires_at)||current.expires_at<=horizon)throw Error('invalid_entitlement');
      horizon=current.expires_at;
    }
    if(!complete)throw Error('entitlement_chain_limit');
    if(horizon+DAYS7!==claim.expires_at) {
      await env.ACCESS_DB.prepare(
        'UPDATE telegram_campaign_claims SET requested_at=?,base_expires_at=?,expires_at=?,action=NULL,customer_id=NULL,subscription_id=NULL '+
        'WHERE campaign=? AND email=? AND telegram_id=? AND status=\'reserved\' AND expires_at=?'
      ).bind(now,horizon,horizon+DAYS7,campaign,email,tgid,claim.expires_at).run();
      claim=await first(env,'SELECT * FROM telegram_campaign_claims WHERE campaign=? AND email=? AND telegram_id=?',campaign,email,tgid);
      if(!claim)throw Error('campaign_reservation_expired');
      if(claim.status==='granted')return {type:'granted',expires_at:claim.expires_at};
    }
  }
  if(claim.expires_at<=now)throw Error('campaign_reservation_expired');
  if(!claim.action&&!subscription) {
    const trial=subscriptions.filter(s=>s.status==='trialing'&&s.trial_end>now&&s.items?.data?.some(i=>(typeof i.price==='string'?i.price:i.price?.id)===monthlyPrice))
      .sort((a,b)=>b.trial_end-a.trial_end)[0];
    let customer=trial?trial._customer:customers[0]?.id;
    if(!customer)customer=(await api(env,'/customers',{email,'metadata[trial_source]':'telegram_arabsniper'},'POST','as-campaign-customer-'+campaign+'-'+key)).id;
    if(!customer)throw Error('customer_not_created');
    await env.ACCESS_DB.prepare('UPDATE telegram_campaign_claims SET action=?,customer_id=?,subscription_id=? WHERE campaign=? AND email=? AND telegram_id=? AND action IS NULL AND status=\'reserved\'')
      .bind(trial?'extend':'create',customer,trial?.id||null,campaign,email,tgid).run();
    claim=await first(env,'SELECT * FROM telegram_campaign_claims WHERE campaign=? AND email=? AND telegram_id=?',campaign,email,tgid);
  }
  if(!subscription) {
    const params={trial_end:String(claim.expires_at),cancel_at:String(claim.expires_at),
      'trial_settings[end_behavior][missing_payment_method]':'cancel',
      'metadata[gold_trial_campaign]':campaign,'metadata[gold_trial_claim]':key};
    if(claim.action==='extend') {
      const target=await api(env,'/subscriptions/'+encodeURIComponent(claim.subscription_id));
      if(target.status!=='trialing'||target.trial_end>claim.expires_at)throw Error('trial_changed_during_campaign');
      params.proration_behavior='none';
      subscription=await api(env,'/subscriptions/'+encodeURIComponent(claim.subscription_id),params,'POST','as-campaign-extend-'+campaign+'-'+key+'-'+claim.expires_at);
    } else if(claim.action==='create') {
      params.customer=claim.customer_id;params['items[0][price]']=monthlyPrice;
      params['metadata[trial_source]']='telegram_arabsniper';
      subscription=await api(env,'/subscriptions',params,'POST','as-campaign-create-'+campaign+'-'+key+'-'+claim.expires_at);
    } else throw Error('invalid_campaign_action');
  }
  if(subscription.status!=='trialing'||Number(subscription.trial_end)!==claim.expires_at||Number(subscription.cancel_at)!==claim.expires_at) {
    // Never leave an unexpectedly renewable subscription created by this promotion.
    if(claim.action==='create'&&subscription.id)await api(env,'/subscriptions/'+encodeURIComponent(subscription.id),{},'DELETE','as-campaign-unsafe-cancel-'+campaign+'-'+key+'-'+claim.expires_at);
    throw Error('campaign_safety_not_confirmed');
  }
  await env.ACCESS_DB.prepare('UPDATE telegram_campaign_claims SET status=\'granted\',subscription_id=?,granted_at=? WHERE campaign=? AND email=? AND telegram_id=? AND status=\'reserved\'')
    .bind(subscription.id,now,campaign,email,tgid).run();
  await clearAccessCache(env,email);
  return {type:'granted',expires_at:claim.expires_at};
}
// Campaign grant history is a permanent eligibility ledger; never purge on expiry.
// The current campaign keeps its existing retry/idempotency handling.
async function freePromotionUsed(env,email,tgid,mode) {
  if(mode==='reset')return false; // reset is for everyone, once, in its own ledger
  const excludedCampaign=mode==='campaign'?CAMPAIGN:'';
  return !!await first(env,
    "SELECT campaign FROM telegram_campaign_claims WHERE status='granted' AND (email=? OR telegram_id=?) AND (?='' OR campaign<>?) LIMIT 1",
    email,tgid,excludedCampaign,excludedCampaign);
}
const FREE_USED='Hai già usufruito della promozione gratuita Gold. Non sono disponibili ulteriori prove gratuite. Scrivi /piani per i pass Gold: pagamento unico, nessun rinnovo automatico.';
async function tryGrant(env,access,email,tgid,now,monthlyPrice,mode,context={}) {
  if(await freePromotionUsed(env,email,tgid,mode))return {type:'free_promotion_used'};
  if(mode==='reset') {
    const current=await access(env,email,now);
    // A paid auto-renewing subscription would overlap the free week: do not
    // consume the reset claim; it stays available until 31/01/2027. A
    // cancellation already scheduled lets the week stack after the period.
    const renewing=await paidRenewingSubscription(env,email,contextPriceIds(context,monthlyPrice));
    if(renewing)return {type:'paid_active',expires_at:current.expires_at};
    if(current.active&&current.source==='stripe_subscription'&&!current.is_trial&&
       current.subscription_status!=='trialing'&&!current.cancel_at_period_end)
      return {type:'paid_active',expires_at:current.expires_at};
    return campaignGrant(env,access,email,tgid,now,monthlyPrice,RESET_CAMPAIGN);
  }
  if(mode==='campaign')return campaignGrant(env,access,email,tgid,now,monthlyPrice);
  if(now>=CAMPAIGN_END) {
    // A verified claim reserved before closing can still finish a failed attempt.
    const pending=await first(env,
      "SELECT 1 FROM telegram_campaign_claims WHERE campaign=? AND email=? AND telegram_id=? AND status='reserved' AND expires_at>?",
      CAMPAIGN,email,tgid,now);
    if(pending)return campaignGrant(env,access,email,tgid,now,monthlyPrice);
  }
  // Never issue extra free weeks to accounts that already have an entitlement.
  if((await access(env,email,now)).active)return {type:'already_active'};
  const expiry=now+DAYS7;
  await env.ACCESS_DB.prepare(
    'INSERT OR IGNORE INTO telegram_trial_claims (email,telegram_id,started_at,expires_at,status) ' +
    "SELECT ?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM telegram_campaign_claims WHERE (email=? OR telegram_id=?) " +
    "AND (status='granted' OR (campaign=? AND expires_at>?)))"
  ).bind(email,tgid,now,expiry,'reserved',email,tgid,CAMPAIGN,now).run();
  const claim=await first(env,'SELECT * FROM telegram_trial_claims WHERE email=? AND telegram_id=?',email,tgid);
  if(!claim)return {type:'already_claimed'};
  if(claim.status==='granted')return {type:'already_claimed'};
  if(claim.status!=='reserved')throw Error('invalid_trial_state');
  // Stable claim start and idempotency prevent retrying the webhook from extending the trial.
  const claimKey=await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,'trial:'+email+':'+tgid);
  const list=await api(env,'/customers',{email,limit:'20'});
  const customer=(list.data||[]).find(c=>lower(c.email)===email);
  let customerId=customer?.id;
  if(!customerId) {
    const created=await api(env,'/customers',{email,'metadata[trial_source]':'telegram_arabsniper'},'POST','as-tg-cust-'+claimKey.slice(0,32));
    customerId=created.id;
  }
  if(!customerId)throw Error('customer_not_created');
  const params={
    customer:customerId,
    'items[0][price]':monthlyPrice,
    trial_end:String(claim.expires_at),
    cancel_at:String(claim.expires_at),
    'trial_settings[end_behavior][missing_payment_method]':'cancel',
    'metadata[trial_source]':'telegram_arabsniper',
    'metadata[telegram_user_hash]':claimKey.slice(0,32)
  };
  const subscription=await api(env,'/subscriptions',params,'POST','as-tg-trial-'+claimKey.slice(0,32));
  if(subscription.status!=='trialing'||Number(subscription.trial_end)!==Number(claim.expires_at)||
     Number(subscription.cancel_at)!==Number(claim.expires_at)) {
    // Stripe returned an unexpected billing state: cancel immediately, never leave an
    // uncapped paid renewal behind. Failed cancellation needs operator intervention.
    if(subscription.id) {
      try {await api(env,'/subscriptions/'+encodeURIComponent(subscription.id),{},'DELETE',
        'as-tg-unsafe-cancel-'+claimKey.slice(0,32));}
      catch {throw Error('unsafe_subscription_manual_cancellation_required');}
    }
    throw Error('trial_safety_not_confirmed');
  }
  await env.ACCESS_DB.prepare(
    "UPDATE telegram_trial_claims SET status='granted',subscription_id=? WHERE email=? AND telegram_id=? AND status='reserved'"
  ).bind(subscription.id,email,tgid).run();
  await clearAccessCache(env,email);
  return {type:'granted',expires_at:claim.expires_at};
}

const fmtDate=ts=>ts?new Date(ts*1000).toLocaleString('it-IT',{timeZone:'Europe/Rome'}):'—';
async function setIntent(env,tgid,purpose,plan,now){
  try{await env.ACCESS_DB.prepare('INSERT INTO telegram_bot_intents(telegram_id,purpose,plan,created_at) VALUES (?,?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET purpose=excluded.purpose,plan=excluded.plan,created_at=excluded.created_at').bind(tgid,purpose,plan||null,now).run();}catch{}
}
async function getIntent(env,tgid){
  try{return await first(env,'SELECT * FROM telegram_bot_intents WHERE telegram_id=?',tgid);}catch{return null;}
}
async function clearIntent(env,tgid){
  try{await env.ACCESS_DB.prepare('DELETE FROM telegram_bot_intents WHERE telegram_id=?').bind(tgid).run();}catch{}
}
function plansText(env,now){
  return '⭐ ArabSniperBet Gold · pass una tantum, nessun rinnovo automatico\n\n'+PROMO+'\n\n'+
   '• /settimanale — 6,99 € · 7 giorni\n• /mensile — 14,99 € · 30 giorni\n• /annuale — 119 € · 365 giorni\n\n'+
   'Pagamento unico: alla scadenza non viene addebitato nulla e non c’è nessuna disdetta da fare. Se hai già un accesso attivo, i giorni si aggiungono alla tua scadenza.\n'+
   (resetOn(env,now)?'🎁 /prova — 7 giorni gratis per tutti, anche se hai già provato, una sola volta fino al 31/01/2027. Nessuna carta.\n':'🎁 /prova — 7 giorni gratis, una sola prova per email o account Telegram. Nessuna carta.\n')+
   '\n/stato — scadenza del tuo accesso\n/gestisci — solo per vecchi abbonamenti con rinnovo\n\n'+
   'Acquisto e prova sono qui nel bot con email verificata. Per entrare in Gold usa la stessa email sul sito: riceverai un codice email.';
}
async function botEmailCode(env,tgid,email,purpose,plan,now){
  const previous=await first(env,'SELECT sent_at FROM telegram_bot_codes WHERE telegram_id=?',tgid);
  if(previous&&previous.sent_at>now-120){await sendTelegram(env,tgid,'Attendi almeno due minuti prima di richiedere un altro codice.');return;}
  const hour=Math.floor(now/3600),day=Math.floor(now/86400);
  const emailHash=(await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,'limit-email:'+email)).slice(0,24);
  if(!await otpLimit(env,'chat:'+tgid+':'+hour,5,(hour+1)*3600)||
     !await otpLimit(env,'email:'+emailHash+':'+day,3,(day+1)*86400)||
     !await otpLimit(env,'global:'+hour,200,(hour+1)*3600)) {
    await sendTelegram(env,tgid,'Limite di richieste raggiunto. Riprova più tardi o contatta il supporto.');return;
  }
  const code=otp();
  const digest=await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,'bot:'+purpose+':'+(plan||'')+':'+tgid+':'+email+':'+code);
  await env.ACCESS_DB.prepare(
    'INSERT INTO telegram_bot_codes (telegram_id,email,digest,purpose,plan,expires_at,sent_at,attempts) VALUES (?,?,?,?,?,?,?,0) '+
    'ON CONFLICT(telegram_id) DO UPDATE SET email=excluded.email,digest=excluded.digest,purpose=excluded.purpose,plan=excluded.plan,expires_at=excluded.expires_at,sent_at=excluded.sent_at,attempts=0'
  ).bind(tgid,email,digest,purpose,plan||null,now+600,now).run();
  try{await sendEmail(env,email,code,purpose);}
  catch(e){await env.ACCESS_DB.prepare('DELETE FROM telegram_bot_codes WHERE telegram_id=? AND digest=?').bind(tgid,digest).run();throw e;}
  await sendTelegram(env,tgid,'📩 Codice inviato alla tua email. Scrivi qui le 6 cifre ricevute entro 10 minuti. Non inoltrarle ad altri.');
}
async function stripeCustomers(env,email){
  return (await pages(env,'/customers',{email})).filter(c=>lower(c.email)===email);
}
function contextPriceIds(context,monthlyPrice){
  // Worker passes every allowlisted price (new plans + old/legacy monthly);
  // the fallback keeps direct callers/tests on the new plans only.
  if(context?.priceIds?.length)return new Set(context.priceIds.filter(Boolean));
  return new Set([...Object.values(context?.plans||{}).map(p=>p.price),monthlyPrice||context?.monthlyPrice].filter(Boolean));
}
async function blockingSubscription(env,email,priceIds){
  for(const c of await stripeCustomers(env,email)) {
    for(const sub of await pages(env,'/subscriptions',{customer:c.id,status:'all'})) {
      if(['active','trialing','past_due','incomplete','unpaid','paused'].includes(sub.status)&&
         sub.items?.data?.some(i=>priceIds.has(typeof i.price==='string'?i.price:i.price?.id)))
        return {customer:c,subscription:sub};
    }
  }
  return null;
}
async function paidRenewingSubscription(env,email,priceIds){
  // Direct Stripe check: a pass or a stacked trial must not mask a paid
  // auto-renewing subscription when deciding the free reset.
  for(const c of await stripeCustomers(env,email)) {
    for(const sub of await pages(env,'/subscriptions',{customer:c.id,status:'all'})) {
      if(!sub.items?.data?.some(i=>priceIds.has(typeof i.price==='string'?i.price:i.price?.id)))continue;
      if(['past_due','unpaid','incomplete'].includes(sub.status))return sub;
      if(sub.status==='active'&&!sub.cancel_at_period_end&&!sub.cancel_at)return sub;
    }
  }
  return null;
}
async function purchaseBlockingSubscription(env,email,priceIds){
  // A one-time pass stacks after a pass, a trial or a legacy subscription
  // already set to end. It must never overlap a legacy subscription that
  // will renew (or whose payment is unresolved): that would double-charge.
  for(const c of await stripeCustomers(env,email)) {
    for(const sub of await pages(env,'/subscriptions',{customer:c.id,status:'all'})) {
      if(!sub.items?.data?.some(i=>priceIds.has(typeof i.price==='string'?i.price:i.price?.id)))continue;
      if(['past_due','incomplete','unpaid','paused'].includes(sub.status))return sub;
      if(sub.status==='active'&&!sub.cancel_at_period_end&&!sub.cancel_at)return sub;
      if(sub.status==='trialing'&&!sub.cancel_at)return sub;
    }
  }
  return null;
}
async function manageableSubscription(env,email,priceIds){
  // Only a legacy paid subscription has anything to manage/cancel. A pass or
  // the free trial simply expires: no portal, no cancellation.
  for(const c of await stripeCustomers(env,email)) {
    for(const sub of await pages(env,'/subscriptions',{customer:c.id,status:'all'})) {
      if(['active','past_due','incomplete','unpaid','paused'].includes(sub.status)&&
         sub.items?.data?.some(i=>priceIds.has(typeof i.price==='string'?i.price:i.price?.id)))
        return {customer:c,subscription:sub};
    }
  }
  return null;
}
async function botPurchase(env,access,email,tgid,plan,now,context){
  const offer=context?.plans?.[plan];
  if(!offer?.price){await sendTelegram(env,tgid,'Piani in preparazione. Riprova più tardi o contatta il supporto.');return;}
  const current=await access(env,email,now);
  if(current.active&&!current.expires_at){
    await sendTelegram(env,tgid,'Il tuo accesso Gold è già senza scadenza: non serve acquistare un pass. Entra in Gold con questa email sul sito e il codice email.');
    return;
  }
  const priceIds=contextPriceIds(context,context.monthlyPrice);
  if(await purchaseBlockingSubscription(env,email,priceIds)){
    await sendTelegram(env,tgid,'Risulta un vecchio abbonamento Gold con rinnovo automatico (o un pagamento da verificare) per questa email. Non creo un pass che si sovrapponga, così eviti un doppio addebito.\nScrivi /gestisci per gestirlo o disdirlo: dopo la disdetta potrai acquistare il pass e i giorni si aggiungeranno alla scadenza già pagata.');
    return;
  }
  const stackNote=current.active&&current.expires_at
    ?'Hai già un accesso attivo fino al '+fmtDate(current.expires_at)+' (ora italiana): i '+PLAN_DAYS[plan]+' giorni si aggiungeranno a quella scadenza.'
    :'I '+PLAN_DAYS[plan]+' giorni partono dal pagamento.';
  // One pending checkout per email. A previous attempt is always resolved
  // against Stripe before a new payable link exists, and a finished attempt
  // (expired or completed long ago) never blocks a later purchase forever.
  const pendingRow=()=>first(env,"SELECT * FROM telegram_bot_checkouts WHERE email=? AND status IN ('creating','open')",email);
  const sendLink=url=>sendTelegram(env,tgid,'💳 Completa qui il pagamento sicuro Stripe per '+PLAN_LABELS[plan]+':\n'+url+
    '\n\nPagamento unico, nessun rinnovo automatico e nessuna disdetta. '+stackNote+' Dopo il pagamento entra in Gold con questa email: '+email+' (codice email dal sito).');
  let pending=await pendingRow();
  for(let round=0;round<4&&pending;round++){
    if(pending.status==='open'&&pending.checkout_id){
      const path='/checkout/sessions/'+encodeURIComponent(pending.checkout_id);
      let session=await api(env,path);
      if(session.status==='open'&&session.payment_status==='unpaid'&&pending.plan===plan&&pending.expires_at>now){
        await sendLink(pending.checkout_url);return;
      }
      if(session.status==='open'&&session.payment_status==='unpaid')
        session=await api(env,path+'/expire',{},'POST');
      if(session.status==='expired'&&session.payment_status==='unpaid'){
        await env.ACCESS_DB.prepare('DELETE FROM telegram_bot_checkouts WHERE email=? AND checkout_id=?').bind(email,pending.checkout_id).run();
        pending=await pendingRow();continue;
      }
      if(session.status==='complete'){
        // Verify the completed payment before any new payable link exists.
        if(session.mode==='payment'&&session.metadata?.kind==='gold_pass'){
          let credited=null;
          try{credited=await first(env,'SELECT checkout_id FROM passes WHERE checkout_id=?',pending.checkout_id);}catch{}
          if(!credited){
            await sendTelegram(env,tgid,'Pagamento precedente completato e in verifica: non creo un secondo pagamento. Attendi qualche minuto e scrivi /stato; se la scadenza non si aggiorna, contatta il supporto.');return;
          }
        }
        // Credited (or an old subscription checkout): resolved. A new purchase
        // from here is an intentional stacking of more days.
        await env.ACCESS_DB.prepare('DELETE FROM telegram_bot_checkouts WHERE email=? AND checkout_id=?').bind(email,pending.checkout_id).run();
        pending=await pendingRow();continue;
      }
      await sendTelegram(env,tgid,'Pagamento precedente in verifica. Attendi qualche minuto e scrivi /stato.');return;
    }
    // 'creating': no payable link is known yet for this attempt.
    if(pending.expires_at<=now){
      // Any session created for it has expired by now; take the slot over.
      await env.ACCESS_DB.prepare("DELETE FROM telegram_bot_checkouts WHERE email=? AND status='creating' AND created_at=?").bind(email,pending.created_at).run();
      pending=await pendingRow();continue;
    }
    if(pending.plan!==plan){
      await sendTelegram(env,tgid,'Un altro pagamento è in preparazione per questa email. Riprova tra qualche minuto.');return;
    }
    break; // same plan: reuse this attempt and its idempotency token
  }
  if(pending&&pending.status==='open'&&pending.checkout_id){await sendTelegram(env,tgid,'Un altro pagamento è in preparazione per questa email. Riprova tra qualche minuto.');return;}
  if(!pending){
    // checkout_url holds the attempt token while 'creating' (unique
    // idempotency key per attempt), then the real Stripe URL once open.
    await env.ACCESS_DB.prepare("INSERT OR IGNORE INTO telegram_bot_checkouts(email,telegram_id,plan,checkout_url,expires_at,status,created_at) VALUES (?,?,?,?,?,'creating',?)")
      .bind(email,tgid,plan,crypto.randomUUID(),now+3600,now).run();
    pending=await pendingRow();
    if(!pending||pending.plan!==plan){await sendTelegram(env,tgid,'Un altro pagamento è in preparazione per questa email. Riprova tra qualche minuto.');return;}
    if(pending.status==='open'&&pending.checkout_id){await sendLink(pending.checkout_url);return;}
  }
  if(now-pending.created_at>=23*3600){await sendTelegram(env,tgid,'Pagamento da verificare con il supporto.');return;}
  const customers=await stripeCustomers(env,email);
  let customerId=customers[0]?.id;
  if(!customerId){
    const key=(await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,'bot-customer:'+email)).slice(0,32);
    customerId=(await api(env,'/customers',{email,'metadata[source]':'telegram_arabsniper'},'POST','as-bot-cust-'+key)).id;
  }
  const params={mode:'payment',customer:customerId,'line_items[0][price]':offer.price,'line_items[0][quantity]':'1',
    success_url:'https://arabsniperbet.com/?success=true#piani',cancel_url:'https://arabsniperbet.com/?canceled=true#piani',
    client_reference_id:'tg_'+pending.telegram_id,'metadata[plan]':plan,'metadata[kind]':'gold_pass',
    'metadata[email]':email,'metadata[source]':'telegram_bot',
    'payment_intent_data[metadata][plan]':plan,'payment_intent_data[metadata][kind]':'gold_pass',
    'payment_intent_data[metadata][email]':email,'payment_intent_data[metadata][source]':'telegram_bot',
    'adaptive_pricing[enabled]':'false',
    expires_at:String(pending.expires_at),integration_identifier:'arabsniper_bot_qtvrnzkp'};
  const attemptToken=pending.checkout_url&&!String(pending.checkout_url).startsWith('https://')?pending.checkout_url:email+'-'+pending.created_at;
  const session=await api(env,'/checkout/sessions',params,'POST','as-bot-checkout-'+attemptToken);
  if(session.status!=='open'||!String(session.url).startsWith('https://checkout.stripe.com/'))throw Error('invalid_checkout');
  await env.ACCESS_DB.prepare("UPDATE telegram_bot_checkouts SET checkout_id=?,checkout_url=?,status='open' WHERE email=? AND status='creating'")
    .bind(session.id,session.url,email).run();
  await sendTelegram(env,tgid,'💳 Completa qui il pagamento sicuro Stripe per '+PLAN_LABELS[plan]+':\n'+session.url+
    '\n\nPagamento unico, nessun rinnovo automatico e nessuna disdetta. '+stackNote+' Il link scade tra circa un’ora.\nDopo il pagamento entra in Gold con questa email: '+email+' (il sito ti invierà un codice email).');
}
async function botManage(env,access,email,tgid,now,context){
  const priceIds=contextPriceIds(context,context?.monthlyPrice);
  const found=await manageableSubscription(env,email,priceIds);
  if(!found){
    const current=await access(env,email,now);
    await sendTelegram(env,tgid,'Nessun vecchio abbonamento con rinnovo da gestire per questa email.\n'+
      (current.active
        ?'Il tuo accesso Gold'+(current.expires_at?' scade il '+fmtDate(current.expires_at)+' (ora italiana)':' è senza scadenza')+': nessun rinnovo automatico e nessuna disdetta da fare.'
        :'Scrivi /piani per i pass Gold (pagamento unico, nessun rinnovo) o /prova per i 7 giorni gratis.'));
    return;
  }
  const portal=await api(env,'/billing_portal/sessions',{customer:found.customer.id,return_url:'https://arabsniperbet.com/gold-dashboard-live.html'},'POST');
  if(!String(portal.url).startsWith('https://billing.stripe.com/'))throw Error('invalid_portal');
  await sendTelegram(env,tgid,'⚙️ Questo è un vecchio abbonamento Gold con rinnovo automatico. Gestiscilo o disdicilo qui:\n'+portal.url+
    '\n\nSe disdici, l’accesso resta attivo fino a fine periodo già pagato; poi potrai usare i pass una tantum di /piani, senza rinnovo.');
}
async function botStatus(env,access,email,tgid,now){
  const current=await access(env,email,now);
  if(!current.active){
    await sendTelegram(env,tgid,'Nessun accesso Gold attivo per '+email+'.\nScrivi /piani per i pass Gold (pagamento unico, nessun rinnovo automatico) o /prova per i 7 giorni gratis.');
    return;
  }
  const renewing=current.next_renewal_at&&current.source==='stripe_subscription'&&!current.is_trial;
  await sendTelegram(env,tgid,'✅ Accesso Gold attivo per '+email+
    (current.plan_label?'\nAccesso: '+current.plan_label:'')+
    (current.expires_at?'\n'+(renewing?'Vecchio abbonamento, prossimo rinnovo: '+fmtDate(current.next_renewal_at):'Scadenza: '+fmtDate(current.expires_at))+' (ora italiana)':'')+
    (renewing?'\nPer gestirlo o disdirlo scrivi /gestisci.':'\nNessun rinnovo automatico e nessuna disdetta da fare.')+
    '\nEntra in Gold dal sito con questa email e il codice email.');
}
async function processPrivateMessage(env,access,msg,monthlyPrice,now,context={}) {
  const chat=msg?.chat;
  if(chat?.type!=='private'||String(chat?.id)!==String(msg?.from?.id))return;
  const tgid=String(chat.id),text=String(msg.text||'').trim();
  if(!/^\d{1,18}$/.test(tgid)||text.length>254)return;
  const mode=trialMode(env,now);
  const command=text.match(/^\/(start|prova|piani|settimanale|mensile|annuale|gestisci|stato)(?:@\w+)?(?:\s+(\S+))?$/i);
  if(command) {
    const name=command[1].toLowerCase(),payload=(command[2]||'').toLowerCase();
    const planByCommand={settimanale:'weekly',mensile:'monthly',annuale:'annual'};
    const planByPayload={piani_weekly:'weekly',piani_monthly:'monthly',piani_annual:'annual',weekly:'weekly',monthly:'monthly',annual:'annual'};
    if(name==='piani'||(name==='start'&&(payload==='piani'))){
      await clearIntent(env,tgid);await sendTelegram(env,tgid,plansText(env,now));return;
    }
    const plan=planByCommand[name]||(name==='start'?planByPayload[payload]:null);
    if(plan){
      if(env.TELEGRAM_PLANS_ENABLED!=='true'){await sendTelegram(env,tgid,'Piani in preparazione. Scrivi /prova per i 7 giorni gratis.');return;}
      await setIntent(env,tgid,'acquisto',plan,now);
      await sendTelegram(env,tgid,'⭐ '+PLAN_LABELS[plan]+'\nPagamento unico, nessun rinnovo automatico. Se hai già un accesso attivo, i giorni si aggiungono alla scadenza.\n\n'+PROMO+'\n\nInviami qui in privato l’email che userai per entrare in Gold. Riceverai un codice per confermarla, poi il link di pagamento Stripe.');
      return;
    }
    if(name==='gestisci'||name==='stato'){
      await setIntent(env,tgid,name,null,now);
      await sendTelegram(env,tgid,(name==='gestisci'?'⚙️ Gestione accesso Gold (disdetta solo per vecchi abbonamenti con rinnovo).':'⭐ Stato accesso Gold.')+
        '\nInviami qui in privato la tua email Gold. Riceverai un codice per confermarla.');
      return;
    }
    // /start without plan payload and /prova: free trial flow.
    await setIntent(env,tgid,'prova',null,now);
    await sendTelegram(env,tgid,'🎁 ArabSniperBet Gold · 7 giorni gratis!\n\n' +
      'Inviami qui in privato la tua email. Riceverai un codice per confermarla.\n' +
      (mode==='reset'?'Fino al 31/01/2027 incluso la prova è per tutti, anche se hai già provato Gold: una sola attivazione in questa promozione. Se hai un pass o una prova attiva, i giorni si aggiungono alla scadenza.\n':
       mode==='campaign'?'Fino al 18 novembre incluso puoi richiedere altri 7 giorni anche se hai già provato Gold. Una sola attivazione. Se hai un accesso attivo, i giorni si aggiungono alla scadenza. La promozione conta come prova già utilizzata.\n':
       'Una sola prova per email o account Telegram.\n') +
      'Nessuna carta, nessun addebito e nessun rinnovo automatico della prova.\n' +
      'Dopo l’attivazione entra in Gold dal sito con la stessa email: riceverai un codice email.\n' +
      'Piani a pagamento: /piani');
    return;
  }
  if(EMAIL.test(text)&&text.length<=254) {
    const email=lower(text);
    const intent=await getIntent(env,tgid);
    if(intent&&intent.purpose!=='prova'&&now-intent.created_at>1800){
      await clearIntent(env,tgid);
      await sendTelegram(env,tgid,'Sessione scaduta. Scrivi di nuovo il comando (/piani, /prova, /gestisci o /stato) e poi la tua email.');return;
    }
    if(intent&&intent.purpose!=='prova'){
      await botEmailCode(env,tgid,email,intent.purpose,intent.plan,now);return;
    }
    if(await freePromotionUsed(env,email,tgid,mode)){await sendTelegram(env,tgid,FREE_USED);return;}
    const existing=mode==='reset'
      ?await first(env,'SELECT * FROM telegram_campaign_claims WHERE campaign=? AND (email=? OR telegram_id=?) LIMIT 1',RESET_CAMPAIGN,email,tgid)
      :mode==='campaign'
      ?await first(env,'SELECT * FROM telegram_campaign_claims WHERE campaign=? AND (email=? OR telegram_id=?) LIMIT 1',CAMPAIGN,email,tgid)
      :await first(env,'SELECT status FROM telegram_trial_claims WHERE email=? OR telegram_id=? LIMIT 1',email,tgid);
    if(existing&&(mode==='standard'||existing.status==='granted'||existing.email!==email||existing.telegram_id!==tgid)){
      await sendTelegram(env,tgid,mode==='reset'?'Questa email o questo account Telegram ha già usato la prova gratuita di questa promozione (una sola volta fino al 31/01/2027). Scrivi /piani per i piani.':
        mode==='campaign'?'Questa email o questo account Telegram ha già richiesto i 7 giorni di questa campagna.':
        'Questa email o questo account Telegram ha già richiesto la prova gratuita. Scrivi /piani per i piani.');
      return;
    }
    const previous=await first(env,'SELECT sent_at FROM telegram_trial_codes WHERE telegram_id=?',tgid);
    if(previous&&previous.sent_at>now-120){
      await sendTelegram(env,tgid,'Attendi almeno due minuti prima di richiedere un altro codice.');
      return;
    }
    const hour=Math.floor(now/3600),day=Math.floor(now/86400);
    const emailHash=(await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,'limit-email:'+email)).slice(0,24);
    if(!await otpLimit(env,'chat:'+tgid+':'+hour,5,(hour+1)*3600)||
       !await otpLimit(env,'email:'+emailHash+':'+day,3,(day+1)*86400)||
       !await otpLimit(env,'global:'+hour,200,(hour+1)*3600)) {
      await sendTelegram(env,tgid,'Limite di richieste raggiunto. Riprova più tardi o contatta il supporto.');
      return;
    }
    const code=otp();
    const digest=await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,(mode==='reset'?RESET_CAMPAIGN+':':mode==='campaign'?CAMPAIGN+':':'')+tgid+':'+email+':'+code);
    await env.ACCESS_DB.prepare(
      'INSERT INTO telegram_trial_codes (telegram_id,email,digest,expires_at,sent_at,attempts) VALUES (?,?,?,?,?,0) '+
      'ON CONFLICT(telegram_id) DO UPDATE SET email=excluded.email,digest=excluded.digest,expires_at=excluded.expires_at,sent_at=excluded.sent_at,attempts=0'
    ).bind(tgid,email,digest,now+600,now).run();
    try {await sendEmail(env,email,code)}
    catch(e) {
      await env.ACCESS_DB.prepare('DELETE FROM telegram_trial_codes WHERE telegram_id=? AND digest=?').bind(tgid,digest).run();
      throw e;
    }
    await sendTelegram(env,tgid,'📩 Codice inviato alla tua email. Scrivi qui le 6 cifre ricevute entro 10 minuti. Non inoltrarle ad altri.');
    return;
  }
  if(/^\d{6}$/.test(text)) {
    const intent=await getIntent(env,tgid);
    if(intent&&intent.purpose!=='prova'&&now-intent.created_at>1800){
      await clearIntent(env,tgid);
      await sendTelegram(env,tgid,'Sessione scaduta. Scrivi di nuovo il comando (/piani, /prova, /gestisci o /stato) e poi la tua email.');return;
    }
    if(intent&&intent.purpose!=='prova'){
      const record=await first(env,'SELECT * FROM telegram_bot_codes WHERE telegram_id=?',tgid);
      if(record&&(record.purpose!==intent.purpose||(record.plan||null)!==(intent.plan||null))){
        await sendTelegram(env,tgid,'Hai cambiato operazione: scrivi di nuovo il comando e richiedi un nuovo codice con la tua email.');return;
      }
      if(!record||record.expires_at<=now||record.attempts>=5){
        await sendTelegram(env,tgid,'Codice assente o scaduto. Inviami nuovamente la tua email per richiederne uno.');return;
      }
      const digest=await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,'bot:'+record.purpose+':'+(record.plan||'')+':'+tgid+':'+record.email+':'+text);
      const result=await first(env,
        'UPDATE telegram_bot_codes SET attempts=attempts+1 WHERE telegram_id=? AND digest=? AND expires_at>? AND attempts<5 RETURNING email',
        tgid,digest,now);
      if(!result){
        await env.ACCESS_DB.prepare('UPDATE telegram_bot_codes SET attempts=attempts+1 WHERE telegram_id=? AND expires_at>?').bind(tgid,now).run();
        await sendTelegram(env,tgid,'Codice errato o scaduto. Verifica le 6 cifre ricevute.');return;
      }
      await env.ACCESS_DB.prepare('DELETE FROM telegram_bot_codes WHERE telegram_id=? AND digest=?').bind(tgid,digest).run();
      await clearIntent(env,tgid);
      try{
        if(record.purpose==='acquisto')await botPurchase(env,access,record.email,tgid,record.plan,now,{...context,monthlyPrice});
        else if(record.purpose==='gestisci')await botManage(env,access,record.email,tgid,now,{...context,monthlyPrice});
        else await botStatus(env,access,record.email,tgid,now);
      }catch{
        await sendTelegram(env,tgid,'Non riesco a completare l’operazione al momento. Riprova tra qualche minuto o contatta il supporto.');
      }
      return;
    }
    const record=await first(env,'SELECT * FROM telegram_trial_codes WHERE telegram_id=?',tgid);
    if(!record||record.expires_at<=now||record.attempts>=5){
      await sendTelegram(env,tgid,'Codice assente o scaduto. Inviami nuovamente la tua email per richiederne uno.');
      return;
    }
    // Codes issued before closing remain valid, with eligibility checked at activation.
    // A reset code sent by 31/01 keeps reset eligibility inside its 10 minutes.
    const sentMode=resetOn(env,record.sent_at)?'reset':campaignOn(env,record.sent_at)?'campaign':'standard';
    const digest=await mac(env.TELEGRAM_TRIAL_HMAC_SECRET,(sentMode==='reset'?RESET_CAMPAIGN+':':sentMode==='campaign'?CAMPAIGN+':':'')+tgid+':'+record.email+':'+text);
    const result=await first(env,
      'UPDATE telegram_trial_codes SET attempts=attempts+1 WHERE telegram_id=? AND digest=? AND expires_at>? AND attempts<5 RETURNING email',
      tgid,digest,now);
    if(!result) {
      await env.ACCESS_DB.prepare('UPDATE telegram_trial_codes SET attempts=attempts+1 WHERE telegram_id=? AND expires_at>?').bind(tgid,now).run();
      await sendTelegram(env,tgid,'Codice errato o scaduto. Verifica le 6 cifre ricevute.');
      return;
    }
    try {
      const grantMode=sentMode==='reset'?'reset':mode;
      const grant=await tryGrant(env,access,record.email,tgid,now,monthlyPrice,grantMode,{...context,monthlyPrice});
      if(grant.type==='granted') {
        await env.ACCESS_DB.prepare('DELETE FROM telegram_trial_codes WHERE telegram_id=? AND digest=?').bind(tgid,digest).run();
        await sendTelegram(env,tgid,
          '✅ Prova Gold attivata per 7 giorni!\n\n' +
          'Entra in Gold dal sito con questa email: '+record.email+'\nIl sito ti invierà un codice email per accedere.\n' +
          'Scadenza: '+fmtDate(grant.expires_at)+' (ora italiana)\n'+
          'https://arabsniperbet.com/gold-dashboard-live.html\n\n' +
          'Nessun addebito o rinnovo automatico della prova. Piani: /piani');
      } else if(grant.type==='free_promotion_used') {
        await sendTelegram(env,tgid,FREE_USED);
      } else if(grant.type==='unlimited') {
        await sendTelegram(env,tgid,'Il tuo accesso Gold è già senza scadenza: puoi entrare subito dal sito con la tua email e il codice email.');
      } else if(grant.type==='paid_active') {
        await sendTelegram(env,tgid,'Hai già un accesso Gold pagato attivo'+(grant.expires_at?' fino al '+fmtDate(grant.expires_at)+' (ora italiana)':'')+
          ': la prova gratuita di questa promozione resta disponibile una sola volta fino al 31/01/2027, senza consumarla ora.');
      } else {
        await sendTelegram(env,tgid,grant.type==='already_active'?
          'La tua email ha già un accesso Gold attivo. Entra dal sito con la tua email e il codice email.':
          'La prova di 7 giorni è già stata richiesta per questa email o account Telegram. Scrivi /piani per i piani.');
      }
    }catch {
      await sendTelegram(env,tgid,'Non riesco a completare la prova al momento. Riprova inserendo lo stesso codice prima della scadenza o contatta il supporto.');
    }
    return;
  }
  await sendTelegram(env,tgid,'Scrivi /piani per i pass Gold, /prova per i 7 giorni gratis, /stato per la scadenza o /gestisci per un vecchio abbonamento con rinnovo.');
}
export async function telegramTrialRoute(request,env,access,monthlyPrice,now=nowSeconds(),context={}) {
  if(new URL(request.url).pathname!=='/api/telegram-webhook')return null;
  if(request.method!=='POST')return new Response('Method not allowed',{status:405});
  if(env.TELEGRAM_TRIAL_ENABLED!=='true'||!env.ACCESS_DB||!env.TELEGRAM_BOT_TOKEN||
     !env.TELEGRAM_WEBHOOK_SECRET||!env.TELEGRAM_TRIAL_HMAC_SECRET||
     !env.STRIPE_SECRET_KEY||!env.RESEND_API_KEY||!env.EMAIL_FROM||!monthlyPrice)
    return new Response('Unavailable',{status:503});
  if(request.headers.get('X-Telegram-Bot-Api-Secret-Token')!==env.TELEGRAM_WEBHOOK_SECRET)
    return new Response('Forbidden',{status:403});
  const raw=await request.text();
  if(raw.length>16384)return new Response('Too large',{status:413});
  let update;try{update=JSON.parse(raw)}catch{return new Response('Invalid',{status:400})}
  // Never act on channel updates or on externally supplied email without a private chat.
  try {if(update.message)await processPrivateMessage(env,access,update.message,monthlyPrice,now,context)}
  catch {return new Response('Retry',{status:503})}
  return new Response('OK',{status:200});
}
