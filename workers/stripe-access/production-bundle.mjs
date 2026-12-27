// Production bundle: generated from worker.mjs and auth.mjs. Keep AUTH_ENABLED=false until cutover.
const {authRoute, cleanupAuth, sessionEmail} = (() => {
// Staged OTP authentication. Activate only after email delivery and private data cutover.
// Versioned digest rejects legacy seven-day tokens even if the cookie is renamed.
const COOKIE = '__Host-gold_session_24h';
const SESSION_SECONDS = 86400;
const encoder = new TextEncoder();
const hex = bytes => Array.from(new Uint8Array(bytes), b=>b.toString(16).padStart(2,'0')).join('');
const token = () => hex(crypto.getRandomValues(new Uint8Array(32)));
const hash = async value => hex(await crypto.subtle.digest('SHA-256',encoder.encode(value)));
async function mac(secret,value) {
 const key=await crypto.subtle.importKey('raw',encoder.encode(secret),{name:'HMAC',hash:'SHA-256'},false,['sign']);
 return hex(await crypto.subtle.sign('HMAC',key,encoder.encode(value)));
}
function generateCode() {
 let n; do { n=crypto.getRandomValues(new Uint32Array(1))[0]; } while(n>=4294000000);
 return String(n%1000000).padStart(6,'0');
}
function reply(body,status=200,extra={}) {
 return Response.json(body,{status,headers:{'Cache-Control':'no-store','X-Content-Type-Options':'nosniff',...extra}});
}
function cookie(value,seconds) {return `${COOKIE}=${value}; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=${seconds}`;}
async function first(env,sql,...args) {
 return (await env.ACCESS_DB.prepare(sql).bind(...args).all()).results?.[0];
}
async function limit(env,key,max,seconds,now) {
 const bucket=Math.floor(now/seconds);
 const row=await first(env,`INSERT INTO gold_limits(key,hits,expires_at) VALUES (?,1,?)
 ON CONFLICT(key) DO UPDATE SET hits=hits+1 RETURNING hits`,`${key}:${bucket}`,now+seconds);
 return row.hits<=max;
}
async function sessionRecord(request,env,now=Math.floor(Date.now()/1000)) {
 const t=request.headers.get('Cookie')?.split(';').map(s=>s.trim()).find(s=>s.startsWith(COOKIE+'='))?.slice(COOKIE.length+1);
 if(!t||!/^[a-f0-9]{64}$/.test(t))return null;
 const row=await first(env,'SELECT email,expires_at FROM gold_sessions WHERE digest=? AND expires_at>?',await hash(COOKIE+':'+t),now);
 return row||null;
}
async function sessionEmail(request,env,now=Math.floor(Date.now()/1000)) {
 return (await sessionRecord(request,env,now))?.email||null;
}
async function authRoute(request,env,access,now=Math.floor(Date.now()/1000),renewals=null) {
 const url=new URL(request.url),path=url.pathname;
 if(!path.startsWith('/api/auth/')&&!path.startsWith('/api/gold-data/'))return null;
 if(env.AUTH_ENABLED!=='true'||!env.ACCESS_DB||!env.OTP_SECRET||!env.RESEND_API_KEY||!env.EMAIL_FROM||!env.GOLD_DATA)
   return reply({error:'Accesso con codice in preparazione.'},503);
 // Same-origin only: cookies must belong to the website, never workers.dev.
 if(url.origin!==env.AUTH_ORIGIN)return reply({error:'Dominio non valido.'},403);
 if(request.method==='POST'&&request.headers.get('Origin')!==url.origin)return reply({error:'Origine non valida.'},403);
 try {
  if(path==='/api/auth/session'&&request.method==='GET') {
   const session=await sessionRecord(request,env,now);
   if(!session)return reply({active:false},401,{'Set-Cookie':cookie('',0)});
   const fresh=url.searchParams.get('refresh')==='1';
   if(fresh&&!await limit(env,'status:'+session.email,5,60,now))return reply({error:'Attendi un minuto prima di aggiornare ancora.'},429);
   const status=renewals?await renewals.status(session.email,now,fresh):{...await access(env,session.email,now),email:session.email,authenticated:true,server_time:now};
   return reply({...status,authentication:'email_otp',session_expires_at:session.expires_at});
  }
  if(path==='/api/auth/renew'&&request.method==='POST') {
   const email=await sessionEmail(request,env,now);
   if(!email)return reply({error:'Accedi con il codice email per rinnovare.'},401);
   if(!renewals)return reply({error:'Rinnovi in preparazione.'},503);
   const result=await renewals.checkout(request,email,now);
   const {status,...body}=result;return reply(body,status||200);
  }
  if(path==='/api/auth/logout'&&request.method==='POST') {
   const t=request.headers.get('Cookie')?.split(';').map(s=>s.trim()).find(s=>s.startsWith(COOKIE+'='))?.slice(COOKIE.length+1);
   if(t)await env.ACCESS_DB.prepare('DELETE FROM gold_sessions WHERE digest=?').bind(await hash(COOKIE+':'+t)).run();
   return reply({ok:true},200,{'Set-Cookie':cookie('',0)});
  }
  if(path.startsWith('/api/gold-data/')&&request.method==='GET') {
   const email=await sessionEmail(request,env,now);
   if(!email)return reply({error:'Accedi con il codice email.'},401);
   if(!(await access(env,email,now)).active)return reply({error:'Accesso Gold non attivo.'},403);
   const file=path.slice('/api/gold-data/'.length);
   if(!/^(arab_quote_day[1-5]\.json|arab_quote_prediction_audit\.json|arab_quote_model_research\.json|_audit_parts\/[a-f0-9]{64}\.json\.gz)$/.test(file))return reply({error:'File non disponibile.'},404);
   const object=await env.GOLD_DATA.get(file);
   if(!object)return reply({error:'Dati non disponibili.'},404);
   return new Response(object.body,{headers:{'Content-Type':file.endsWith('.gz')?'application/octet-stream':'application/json','Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff'}});
  }
  if(request.method!=='POST'||!['/api/auth/request-code','/api/auth/verify-code'].includes(path))return reply({error:'Percorso non disponibile.'},404);
  if(!request.headers.get('Content-Type')?.startsWith('application/json'))return reply({error:'Formato non valido.'},415);
  const raw=await request.text();if(raw.length>2048)return reply({error:'Richiesta troppo grande.'},413);
  let body;try{body=JSON.parse(raw);}catch{return reply({error:'Richiesta non valida.'},400);}
  const email=String(body.email||'').trim().toLowerCase();
  if(email.length>254||!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email))return reply({error:'Email non valida.'},400);
  const ip=request.headers.get('CF-Connecting-IP');if(!ip)return reply({error:'Connessione non valida.'},403);
  const ipKey=await mac(env.OTP_SECRET,'ip:'+ip),emailKey=await mac(env.OTP_SECRET,'email:'+email);
  if(!await limit(env,'requests:'+ipKey,60,600,now))return reply({error:'Troppi tentativi. Riprova tra qualche minuto.'},429);
  if(path==='/api/auth/request-code') {
   if(!await limit(env,'send-ip:'+ipKey,10,3600,now)||!await limit(env,'send-email:'+emailKey,5,3600,now)||!await limit(env,'send-global',100,3600,now))return reply({error:'Troppi invii. Riprova più tardi.'},429);
   // Gold login: email -> Stripe pass/subscription check for that email ->
   // OTP code only if access is active. No code for emails without access.
   const entitlement=await access(env,email,now);
   if(!entitlement?.active)return reply({error:'Nessun accesso Gold attivo per questa email. Apri @ArabSniperBot per piani o prova gratuita.',bot:'https://t.me/ArabSniperBot?start=piani'},403);
   const code=generateCode(),challenge=token();
   const digest=await mac(env.OTP_SECRET,`${email}:${challenge}:${code}`);
   const row=await first(env,`INSERT INTO gold_codes(email,challenge,digest,expires_at,attempts,sent_at,consumed) VALUES (?,?,?,?,0,?,0)
    ON CONFLICT(email) DO UPDATE SET challenge=excluded.challenge,digest=excluded.digest,expires_at=excluded.expires_at,attempts=0,sent_at=excluded.sent_at,consumed=0
    WHERE gold_codes.sent_at<=? RETURNING challenge`,email,challenge,digest,now+600,now,now-60);
   if(!row)return reply({error:'Attendi un minuto prima di richiedere un nuovo codice.'},429);
   const sent=await fetch('https://api.resend.com/emails',{method:'POST',headers:{Authorization:`Bearer ${env.RESEND_API_KEY}`,'Content-Type':'application/json'},body:JSON.stringify({from:env.EMAIL_FROM,to:[email],subject:'Il tuo codice di accesso Arab Sniper Gold',text:`Il tuo codice di accesso è ${code}.\n\nScade tra 10 minuti ed è utilizzabile una sola volta. Non condividerlo. Se non hai richiesto l’accesso, ignora questa email.`}),signal:AbortSignal.timeout(10000)});
   if(!sent.ok){await env.ACCESS_DB.prepare('DELETE FROM gold_codes WHERE email=? AND challenge=?').bind(email,challenge).run();return reply({error:'Invio email non riuscito. Riprova più tardi.'},503);}
   return reply({ok:true,challenge});
  }
  if(!/^\d{6}$/.test(String(body.code))||!/^[a-f0-9]{64}$/.test(String(body.challenge)))return reply({error:'Codice non valido.'},400);
  const digest=await mac(env.OTP_SECRET,`${email}:${body.challenge}:${body.code}`);
  // Atomic consume and attempt increment: concurrent requests cannot reuse a successful code.
  const row=await first(env,`UPDATE gold_codes SET attempts=attempts+1,consumed=CASE WHEN digest=? THEN 1 ELSE 0 END
   WHERE email=? AND challenge=? AND expires_at>? AND consumed=0 AND attempts<5 RETURNING consumed`,digest,email,body.challenge,now);
  if(!row?.consumed)return reply({error:'Codice errato, scaduto o già utilizzato.'},400);
  const status=renewals?await renewals.status(email,now,true):{...await access(env,email,now),email,authenticated:true,server_time:now};
  // Re-check Stripe entitlement at code verification too: an expired or
  // refunded access never gets a Gold session. Purchases live in the bot.
  if(!status.active)return reply({error:'Email verificata, ma accesso Gold non attivo. Apri @ArabSniperBot per piani o prova gratuita.',bot:'https://t.me/ArabSniperBot?start=piani'},403);
  const t=token();await env.ACCESS_DB.prepare('INSERT INTO gold_sessions(digest,email,expires_at) VALUES (?,?,?)').bind(await hash(COOKIE+':'+t),email,now+SESSION_SECONDS).run();
  return reply({...status,authentication:'email_otp',session_expires_at:now+SESSION_SECONDS},200,{'Set-Cookie':cookie(t,SESSION_SECONDS)});
 }catch{return reply({error:'Servizio accessi temporaneamente non disponibile.'},503);}
}
async function cleanupAuth(env,now=Math.floor(Date.now()/1000)) {
 for(const table of ['gold_codes','gold_sessions','gold_limits'])await env.ACCESS_DB.prepare(`DELETE FROM ${table} WHERE expires_at<=?`).bind(now).run();
}


return {authRoute,cleanupAuth,sessionEmail};
})();

const telegramTrialRoute = (() => {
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
async function telegramTrialRoute(request,env,access,monthlyPrice,now=nowSeconds(),context={}) {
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

return telegramTrialRoute;
})();

const goldTestLoginPage = (() => {
/** Minimal same-origin test-only Gold OTP harness; no secrets in HTML. */
async function goldTestLoginPage(request,env) {
  const diagUrl=new URL(request.url);
  if(diagUrl.pathname==='/api/test-stripe-diagnostic') {
    if(request.method!=='GET')return new Response('Method not allowed',{status:405});
    if(env.STRIPE_MODE!=='test'||diagUrl.origin!==env.AUTH_ORIGIN)
      return Response.json({error:'Not found'},{status:404});
    const call=async path=>{
      const r=await fetch('https://api.stripe.com/v1'+path,{headers:{Authorization:`Bearer ${env.STRIPE_SECRET_KEY}`,'Stripe-Version':'2026-08-26.dahlia'}});
      const data=await r.json().catch(()=>({}));
      return {status:r.status,data};
    };
    const account=await call('/account');
    const price=env.TEST_PRICE_MONTHLY?await call('/prices/'+encodeURIComponent(env.TEST_PRICE_MONTHLY)):{status:0,data:{}};
    const subId=diagUrl.searchParams.get('subscription');
    let sub=subId?await call('/subscriptions/'+encodeURIComponent(subId)):{status:0,data:{}};
    let touch_status=null;
    if(subId&&diagUrl.searchParams.get('touch')==='1'&&sub.status===200&&sub.data.livemode===false) {
      const body=new URLSearchParams({'metadata[collaudo_webhook]':String(Math.floor(Date.now()/1000))});
      const r=await fetch('https://api.stripe.com/v1/subscriptions/'+encodeURIComponent(subId),
        {method:'POST',headers:{Authorization:`Bearer ${env.STRIPE_SECRET_KEY}`,
          'Stripe-Version':'2026-08-26.dahlia','Content-Type':'application/x-www-form-urlencoded'},body});
      touch_status=r.status;
      sub={status:r.status,data:await r.json().catch(()=>({}))};
    }
    const hooks=await call('/webhook_endpoints?limit=20');
    const evts=await call('/events?type=customer.subscription.updated&limit=5');
    const custId=typeof sub.data.customer==='string'?sub.data.customer:sub.data.customer?.id;
    const cust=custId?await call('/customers/'+encodeURIComponent(custId)):{status:0,data:{}};
    return Response.json({stripe_mode:env.STRIPE_MODE,account_id:account.data.id||null,account_status:account.status,
      customer_id:custId||null,customer_status:cust.status,
      customer_email_domain:(cust.data.email||'').split('@')[1]||null,
      customer_email_is_test_user:(cust.data.email||'').toLowerCase()==='arabsnipertech@gmail.com',
      monthly_price_status:price.status,monthly_price_livemode:price.data.livemode??null,
      subscription_status_http:sub.status,subscription_status:sub.data.status||null,
      subscription_livemode:sub.data.livemode??null,
      subscription_cancel_at_period_end:sub.data.cancel_at_period_end??null,
      subscription_current_period_end:sub.data.current_period_end??
        sub.data.items?.data?.[0]?.current_period_end??null,
      touch_status,
      webhook_endpoints:(hooks.data.data||[]).map(h=>({id:h.id,status:h.status,url:h.url,livemode:h.livemode,events:h.enabled_events})),
      recent_subscription_updated_events:(evts.data.data||[]).map(e=>({id:e.id,created:e.created,pending_webhooks:e.pending_webhooks,livemode:e.livemode})),
      error_code:sub.data.error?.code||price.data.error?.code||account.data.error?.code||null},
      {headers:{'Cache-Control':'no-store'}});
  }
  const url=new URL(request.url);
  if(url.pathname!=='/test-login')return null;
  if(request.method!=='GET')return new Response('Method not allowed',{status:405});
  if(env.STRIPE_MODE!=='test'||url.origin!==env.AUTH_ORIGIN)
    return new Response('Not found',{status:404});
  const html=`<!doctype html><html lang="it"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ArabSniperBet · Test login Gold</title>
<style>
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,sans-serif;background:#0b1b2a;color:#fff;padding:30px 16px}
main{max-width:560px;margin:30px auto;padding:30px;background:#142d3a;border:1px solid #c59c3b;border-radius:16px}
h1{color:#f1c75d;font-size:26px;margin:0 0 12px}p{line-height:1.5;color:#d2dce3}
label{display:block;margin:18px 0 6px}input{width:100%;border-radius:8px;border:1px solid #acc2cc;background:white;color:#111;padding:13px;font-size:16px}
button{margin:14px 0;padding:13px 17px;border:0;border-radius:8px;background:#f1c75d;color:#142d3a;font-weight:750;cursor:pointer}
button:disabled{opacity:.6}#result{white-space:pre-wrap;overflow-wrap:anywhere;padding:16px;background:#081c23;border-radius:9px}
small{color:#b9c8d0}
</style></head><body><main><h1>ArabSniperBet · Collaudo Gold</h1>
<p>Area di test. Questo controllo usa lo stesso login con codice email e la stessa sessione dell'Area Gold, senza acquistare nulla.</p>
<label for="email">Email usata nella prova Telegram</label><input type="email" id="email" autocomplete="email" required>
<button id="request">Ricevi un nuovo codice</button>
<section id="verify" hidden><label for="code">Codice email (6 cifre)</label>
<input id="code" inputmode="numeric" pattern="[0-9]{6}" maxlength="6" autocomplete="one-time-code">
<button id="confirm">Verifica e controlla accesso</button></section>
<p id="result" role="status">Pronto. Richiedi un codice email.</p>
<small>Test su Stripe Sandbox. Non inoltrare né condividere il codice OTP. La prova gratuita scade automaticamente alla data configurata in Stripe.</small>
</main><script>
let challenge='';
const el=id=>document.getElementById(id),status=text=>{el('result').textContent=text;};
async function call(path,payload) {
 const response=await fetch(path,{method:'POST',credentials:'same-origin',
 headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
 const data=await response.json();
 if(!response.ok)throw Error(data.error||'Risposta non valida ('+response.status+')');
 return data;
}
el('request').onclick=async()=>{
 const email=el('email').value.trim().toLowerCase();
 if(!/^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$/.test(email)){status('Inserisci un indirizzo email valido.');return;}
 el('request').disabled=true;status('Richiesta codice in corso...');
 try {
   const data=await call('/api/auth/request-code',{email});
   if(!data.ok||!data.challenge)throw Error('Codice non richiesto');
   challenge=data.challenge;el('verify').hidden=false;
   status('Codice inviato. Inserisci le sei cifre ricevute nella tua casella email.');
 } catch(e){status('Errore: '+e.message);}
 finally{el('request').disabled=false;}
};
el('confirm').onclick=async()=>{
 const email=el('email').value.trim().toLowerCase();
 const code=el('code').value.trim();
 if(!/^[0-9]{6}$/.test(code)){status('Il codice deve avere 6 cifre.');return;}
 el('confirm').disabled=true;status('Verifica in corso...');
 try {
   const grant=await call('/api/auth/verify-code',{email,code,challenge});
   if(!grant.active){status('Email verificata, ma nessun accesso Gold attivo.');return;}
   const session=await fetch('/api/auth/session',{credentials:'same-origin'});
   const entitlement=await session.json();
   if(!session.ok||!entitlement.active)throw Error('Sessione non attiva');
   const exp=Number(entitlement.expires_at);
   const expiry=Number.isFinite(exp)&&exp>0?new Date(exp*1000).toLocaleString('it-IT'):'Non comunicata';
   status('✅ ACCESSO GOLD ATTIVO\\nFonte: '+entitlement.source+'\\nPiano: '+entitlement.plan+'\\nScadenza: '+expiry+'\\nSessione OTP verificata.');
 }catch(e){status('Errore: '+e.message);}
 finally{el('confirm').disabled=false;el('code').value='';}
};
</script></body></html>`;
  return new Response(html,{headers:{
    'Content-Type':'text/html; charset=utf-8',
    'Cache-Control':'no-store',
    'X-Content-Type-Options':'nosniff',
    'Content-Security-Policy':"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; form-action 'none'; frame-ancestors 'none'; base-uri 'none'",
    'Referrer-Policy':'no-referrer'
  }});
}

return goldTestLoginPage;
})();

const {renewalEnabled, cachedAccess, invalidateAccessCache, renewalStatus, renewalCheckout, renewalOrder, markRenewalPaid, closeFailedRenewal} = (() => {
// Session-bound renewals. No identity, price or entitlement is accepted from the client.
const renewalEnabled = env => env.GOLD_RENEWAL_ENABLED==='true';
async function first(env,sql,...args) {
 return (await env.ACCESS_DB.prepare(sql).bind(...args).all()).results?.[0]||null;
}
async function invalidateAccessCache(env,email) {
 if(renewalEnabled(env))await env.ACCESS_DB.prepare('DELETE FROM gold_access_cache WHERE email=?').bind(email).run();
}
async function cachedAccess(env,email,now,load,fresh=false) {
 if(!renewalEnabled(env))return load();
 if(!fresh) {
  const cached=await first(env,'SELECT payload FROM gold_access_cache WHERE email=? AND valid_until>?',email,now);
  if(cached)return JSON.parse(cached.payload);
 }
 const value=await load();
 // The expiry is an absolute upper bound; never cache access beyond it.
 const until=Math.min(now+300,value.active&&value.expires_at?value.expires_at:now+300);
 await env.ACCESS_DB.prepare('INSERT INTO gold_access_cache(email,payload,valid_until) VALUES (?,?,?) ON CONFLICT(email) DO UPDATE SET payload=excluded.payload,valid_until=excluded.valid_until')
  .bind(email,JSON.stringify(value),until).run();
 return value;
}
function promoConfigured(env) {return renewalEnabled(env)&&env.GOLD_PROMO_ENABLED==='true'&&!!env.GOLD_RENEWAL_COUPON_ID;}
function checkoutReady(env,catalog) {
 return renewalEnabled(env)&&env.CHECKOUT_ENABLED==='true'&&['live','test'].includes(env.STRIPE_MODE)&&!!env.STRIPE_WEBHOOK_SECRET&&!!env.STRIPE_SECRET_KEY&&Object.values(catalog).every(p=>p.price);
}
function adminAllowed(env,email) {
 try{return JSON.parse(env.GOLD_PROMO_ALLOW_EMAILS||'[]').some(e=>String(e).trim().toLowerCase()===email);}catch{return false;}
}
async function promoEligible(env,email,value,now) {
 const left=Number(value.expires_at)-now;
 if(!promoConfigured(env)||!value.active||left<=0||left>48*3600)return false;
 if(value.has_verified_payment===true||adminAllowed(env,email))return true;
 // Owner-authorized conversion offer: only this campaign's granted, verified
 // account, and only its actual current deadline. Other free grants stay excluded.
 const table=await first(env,"SELECT name FROM sqlite_schema WHERE type='table' AND name='telegram_campaign_claims'");
 if(!table)return false;
 return !!await first(env,"SELECT email FROM telegram_campaign_claims WHERE campaign=? AND email=? AND status='granted' AND expires_at=? AND subscription_id IS NOT NULL",
  'gold-engine-2026-11',email,value.expires_at);
}
async function renewalStatus(env,email,value,now,catalog) {
 const {has_verified_payment,...entitlement}=value;
 return {
  ...entitlement,email,authenticated:true,server_time:now,
  // Purchases/management live in the Telegram bot with a verified email.
  // Gold only shows the Stripe state for the OTP-authenticated email.
  renewal:{enabled:false,promo_eligible:false,promo_percent:0,checkout_lifetime_seconds:0,
   pending_checkout:null,bot:'https://t.me/ArabSniperBot?start=piani',
   plans:Object.entries(catalog).map(([key,p])=>({key,label:p.label||key,amount:p.amount,days:p.days||null,interval:null,renewal:false,payable_amount:p.amount}))}
 };
}
async function renewalCheckout(request,env,email,now,{access,catalog,stripe}) {
 return {error:'Acquisto pass Gold tramite bot Telegram: apri @ArabSniperBot e scrivi /piani. Pagamento unico, nessun rinnovo automatico.',status:410};
}
async function renewalOrder(env,session) {
 const orderId=session.metadata?.gold_renewal_id;
 if(!orderId)return null;
 const row=await first(env,'SELECT * FROM gold_renewals WHERE id=?',orderId);
 if(!row||session.client_reference_id!==row.id||(row.checkout_id&&row.checkout_id!==session.id)||session.created<row.created_at||session.expires_at!==row.expires_at)throw Error('invalid_renewal_order');
 return row;
}
async function markRenewalPaid(env,order,session,paidAt) {
 if(!order)return;
 await env.ACCESS_DB.prepare("UPDATE gold_renewals SET checkout_id=?,status='fulfilled',payment_intent=?,fulfilled_at=? WHERE id=? AND status!='fulfilled'")
  .bind(session.id,typeof session.payment_intent==='string'?session.payment_intent:session.payment_intent.id,paidAt,order.id).run();
}
async function closeFailedRenewal(env,session) {
 const order=await renewalOrder(env,session);
 if(order)await env.ACCESS_DB.prepare("UPDATE gold_renewals SET checkout_id=?,status='expired' WHERE id=? AND status IN ('creating','open')")
  .bind(session.id,order.id).run();
}


return {renewalEnabled,cachedAccess,invalidateAccessCache,renewalStatus,renewalCheckout,renewalOrder,markRenewalPaid,closeFailedRenewal};
})();

const explorerRoute = (() => {
// Archive-only routes: no fetch, collector, prediction engine or scheduler.
const FILTERS=new Set(['team','league','market','oddMin','oddMax','probMin','evMin','lowMin','ociMin','reliability','category','official','period','from','to','diversify']);
const json=(value,status=200)=>Response.json(value,{status,headers:{'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff'}});
const digest=s=>typeof s==='string'&&/^[a-f0-9]{64}$/.test(s);
const first=async(db,sql,...values)=>(await db.prepare(sql).bind(...values).all()).results?.[0];
function filters(value){
 if(!value||typeof value!=='object'||Array.isArray(value))throw Error('filters');
 for(const [k,v] of Object.entries(value))if(!FILTERS.has(k)||!['string','number','boolean'].includes(typeof v)||String(v).length>160||typeof v==='number'&&!Number.isFinite(v))throw Error('filters');
 return value;
}
async function body(request){
 if(!request.headers.get('Content-Type')?.startsWith('application/json'))throw Error('body');
 const reader=request.body?.getReader();if(!reader)throw Error('body');
 const chunks=[];let size=0;
 for(;;){const {done,value}=await reader.read();if(done)break;size+=value.length;if(size>8192){await reader.cancel();throw Error('body');}chunks.push(value);}
 const bytes=new Uint8Array(size);let offset=0;for(const c of chunks){bytes.set(c,offset);offset+=c.length;}
 return JSON.parse(new TextDecoder().decode(bytes));
}
async function archive(env,key){
 const item=await env.GOLD_DATA.get('explorer/'+key);if(!item)return null;
 if(key.startsWith('objects/')){
  const bytes=await item.arrayBuffer();const actual=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),b=>b.toString(16).padStart(2,'0')).join('');
  if(actual!==key.slice(8,-5))throw Error('checksum');
  return JSON.parse(new TextDecoder().decode(bytes));
 }
 return item.json();
}
async function explorerRoute(request,env,{sessionEmail,access},now=Math.floor(Date.now()/1000)){
 const u=new URL(request.url),path=u.pathname.replace(/^\/api\/auth\/explorer\//,'/api/explorer/');
 if(!path.startsWith('/api/explorer/'))return null;
 if(env.AUTH_ENABLED!=='true'||env.GOLD_EXPLORER_ENABLED!=='true'||!env.ACCESS_DB||!env.GOLD_DATA)return json({error:'Explorer in preparazione.'},503);
 if(u.origin!==env.AUTH_ORIGIN||request.method!=='GET'&&request.headers.get('Origin')!==u.origin)return json({error:'Origine non valida.'},403);
 try{
  const email=await sessionEmail(request,env,now);if(!email)return json({error:'Accedi dalla Gold con il codice email.'},401);
  if(!(await access(env,email,now)).active)return json({error:'Accesso Gold non attivo.'},403);
  const db=env.ACCESS_DB;
  if(request.method==='GET'){
   let file;const day=path.match(/^\/api\/explorer\/days\/(\d{4}-\d{2}-\d{2})$/),object=path.match(/^\/api\/explorer\/objects\/([a-f0-9]{64})$/);
   if(path==='/api/explorer/current')file='current.json';if(path==='/api/explorer/catalog')file='catalog.json';
   if(day)file='days/'+day[1]+'.json';if(object)file='objects/'+object[1]+'.json';
   if(file){const data=await archive(env,file);return data?json(data):json({error:'Archivio non ancora disponibile.'},404);}
   if(path==='/api/explorer/searches'){
    const items=(await db.prepare('SELECT id,name,filters,updated_at FROM explorer_searches WHERE email=? ORDER BY updated_at DESC,id').bind(email).all()).results||[];
    return json({items:items.map(r=>({...r,filters:JSON.parse(r.filters)}))});
   }
   if(path==='/api/explorer/favorites'){
    const offset=Number(u.searchParams.get('offset')||0);if(!Number.isSafeInteger(offset)||offset<0||offset>500)return json({error:'Pagina non valida.'},400);
    const saved=(await db.prepare('SELECT id,snapshot,saved_at FROM explorer_favorites WHERE email=? ORDER BY saved_at DESC,id LIMIT 21 OFFSET ?').bind(email,offset).all()).results||[];
    const items=saved.slice(0,20).map(r=>({...r,snapshot:JSON.parse(r.snapshot)}));
    const days=new Map(await Promise.all([...new Set(items.map(r=>r.snapshot.date))].map(async d=>[d,await archive(env,'days/'+d+'.json')])));
    return json({items:items.map(r=>({...r,result:days.get(r.snapshot.date)?.results?.[r.snapshot.fixture_id]||null,
      references:days.get(r.snapshot.date)?.market_references?.[r.id]||{}})),next:saved.length>20?offset+20:null});
   }
  }
  if(request.method==='POST'){
   const count=await first(db,'INSERT INTO gold_limits(key,hits,expires_at) VALUES (?,1,?) ON CONFLICT(key) DO UPDATE SET hits=hits+1 RETURNING hits','explorer:'+email+':'+Math.floor(now/60),now+60);
   if(count.hits>30)return json({error:'Attendi un minuto prima di salvare ancora.'},429);
   let input;try{input=await body(request);}catch{return json({error:'Richiesta non valida o troppo grande.'},400);}
   if(path==='/api/explorer/searches'){
    const name=typeof input.name==='string'?input.name.trim():'';if(!name||name.length>80)return json({error:'Nome richiesto, massimo 80 caratteri.'},400);
    let validated;try{validated=filters(input.filters);}catch{return json({error:'Filtri non validi.'},400);}
    const id=input.id||crypto.randomUUID();if(!/^[a-f0-9-]{36}$/.test(id))return json({error:'Identificativo non valido.'},400);
    await db.prepare(`INSERT INTO explorer_searches(email,id,name,filters,updated_at) SELECT ?,?,?,?,?
     WHERE (SELECT COUNT(*) FROM explorer_searches WHERE email=?)<50 OR EXISTS(SELECT 1 FROM explorer_searches WHERE email=? AND id=?)
     ON CONFLICT(email,id) DO UPDATE SET name=excluded.name,filters=excluded.filters,updated_at=excluded.updated_at`)
     .bind(email,id,name,JSON.stringify(validated),now,email,email,id).run();
    return await first(db,'SELECT id FROM explorer_searches WHERE email=? AND id=?',email,id)?json({id}):json({error:'Limite di 50 ricerche raggiunto.'},409);
   }
   if(path==='/api/explorer/favorites'){
    if(!digest(input.id)||!digest(input.object))return json({error:'Selezione non valida.'},400);
    const object=await archive(env,'objects/'+input.object+'.json'),row=object?.rows?.find(r=>r.id===input.id);
    if(!row)return json({error:'Selezione non disponibile. Aggiorna i dati.'},404);
    // Never accept probabilities, odds or account identity supplied by the client.
    await db.prepare(`INSERT INTO explorer_favorites(email,id,snapshot,saved_at) SELECT ?,?,?,?
     WHERE (SELECT COUNT(*) FROM explorer_favorites WHERE email=?)<500 ON CONFLICT(email,id) DO NOTHING`)
     .bind(email,row.id,JSON.stringify({...row,object:input.object}),now,email).run();
    return await first(db,'SELECT id FROM explorer_favorites WHERE email=? AND id=?',email,row.id)?json({id:row.id}):json({error:'Limite di 500 preferiti raggiunto.'},409);
   }
   if(path==='/api/explorer/delete'){
    const table={favorite:'explorer_favorites',search:'explorer_searches'}[input.type];
    if(!table||typeof input.id!=='string'||input.id.length>64)return json({error:'Richiesta non valida.'},400);
    await db.prepare(`DELETE FROM ${table} WHERE email=? AND id=?`).bind(email,input.id).run();return json({ok:true});
   }
  }
  return json({error:'Percorso non disponibile.'},404);
 }catch{return json({error:'Explorer temporaneamente non disponibile. Riprova.'},503);}
}

return explorerRoute;
})();





// OTP remains disabled until its staged deployment requirements are satisfied.
const API_VERSION = '2026-08-26.dahlia';
const ORIGINS = new Set(['https://arabsniperbet.com','https://www.arabsniperbet.com']);
const OLD_PLANS = {
  daily: {price:'price_1UTM5fH763HaPm5Ufge4HJC5', amount:500, seconds:86400},
  weekly:{price:'price_1UTM5mH763HaPm5UwzU6S0LG', amount:1500, seconds:604800},
  monthly:{price:'price_1UTM5yH763HaPm5Uo2hm0Ped', amount:2900}
};
export const PLANS = {
  pass3d: {price:'price_1UY2SPH763HaPm5UMlHO3hoT', amount:500, seconds:3*86400},
  pass14d:{price:'price_1UY2SQH763HaPm5UISmHmepS', amount:1500, seconds:14*86400},
  pass1m: {price:'price_1UY2SRH763HaPm5UM2R6CHwa', amount:2900}
};
// One-time Gold passes (live one-time prices created 27/12/2026): a single
// payment adds 7/30/365 days, with NO automatic renewal and nothing to cancel.
// Buying again stacks the days after the current expiry (pass, trial or a
// legacy subscription already set to end). The recurring prices below are
// legacy/trial only: existing subscriptions stay recognised until paid
// expiry and the free trial runs on the monthly one with cancel_at set, so
// it can never renew or charge.
export const PASS_PLANS = {
  weekly_pass: {price:'price_1UrDPnH763HaPm5U317ZZODm', amount:699, seconds:7*86400, days:7, label:'Gold 7 giorni'},
  monthly_pass:{price:'price_1UrDPsH763HaPm5UG7E2C5tC', amount:1499, seconds:30*86400, days:30, label:'Gold 30 giorni'},
  annual_pass: {price:'price_1UrDPuH763HaPm5UGiD1pQJr', amount:11900, seconds:365*86400, days:365, label:'Gold 365 giorni'}
};
export function passPlans(env) {
  if(env.STRIPE_MODE==='test') {
    return Object.fromEntries(Object.entries(PASS_PLANS).map(([k,v])=>[k,{...v,price:env['TEST_PRICE_'+k.toUpperCase()]}]));
  }
  return PASS_PLANS;
}
export const SUBSCRIPTION_PLANS = {
  weekly: {price:'price_1UrBnOH763HaPm5UiyM1RDKj', amount:699, interval:'week', label:'Gold settimanale'},
  monthly:{price:'price_1UrBnVH763HaPm5UbwbGFLtC', amount:1499, interval:'month', label:'Gold mensile'},
  annual: {price:'price_1UrBncH763HaPm5UPlH5MZzv', amount:11900, interval:'year', label:'Gold annuale'}
};
export function subscriptionPlans(env) {
  if(env.STRIPE_MODE==='test') {
    return Object.fromEntries(Object.entries(SUBSCRIPTION_PLANS).map(([k,v])=>[k,{...v,price:env['TEST_PRICE_'+k.toUpperCase()]}]));
  }
  return SUBSCRIPTION_PLANS;
}
function subscriptionPrice(env) {
  // Free trials use the new monthly price; old trials remain allowlisted below.
  return subscriptionPlans(env).monthly.price;
}
const LEGACY_MONTHLY = new Set(['price_1T8fx8H763HaPm5UVjZgaawF','price_1T6ri6H763HaPm5UiG9xQY5F']);
function subscriptionCatalog(env) {
  const catalog=new Map();
  for(const [plan,p] of Object.entries(subscriptionPlans(env))) if(p.price)catalog.set(p.price,plan);
  if(env.STRIPE_MODE==='live') {
    catalog.set(OLD_PLANS.monthly.price,'monthly');
    for(const price of LEGACY_MONTHLY)catalog.set(price,'monthly');
  } else if(env.TEST_PRICE_MONTHLY_OLD) catalog.set(env.TEST_PRICE_MONTHLY_OLD,'monthly');
  return catalog;
}
const VIPS = new Set(['bruno.pirolo@gmail.com']);
const normalize = s => String(s||'').trim().toLowerCase();
const id = o => typeof o === 'string' ? o : o?.id;
function plans(env, catalog=PLANS) {
  if (env.STRIPE_MODE === 'test') {
    return Object.fromEntries(Object.entries(catalog).map(([k,v])=>[k,{...v,price:env['TEST_PRICE_'+k.toUpperCase()]}]));
  }
  return catalog;
}
async function stripe(env, path, params, method='GET', key) {
  const headers = {'Authorization':`Bearer ${env.STRIPE_SECRET_KEY}`, 'Stripe-Version':API_VERSION};
  let url='https://api.stripe.com/v1'+path, body;
  if(params && method==='GET')url+='?'+new URLSearchParams(params);
  else if(params){headers['Content-Type']='application/x-www-form-urlencoded';body=new URLSearchParams(params);}
  if(key)headers['Idempotency-Key']=key;
  const res=await fetch(url,{method,headers,body,signal:AbortSignal.timeout(12000)});
  if(!res.ok){const data=await res.json().catch(()=>({}));console.error('stripe_error',{path:path.split('?')[0],status:res.status,code:data.error?.code||null,type:data.error?.type||null});throw new Error('stripe_unavailable');}
  return res.json();
}
async function all(env,path,params={}) {
  const rows=[];let after;
  for(let n=0;n<20;n++) {
    const page=await stripe(env,path,{...params,limit:'100',...(after?{starting_after:after}:{})});
    if(!Array.isArray(page.data))throw new Error('invalid_stripe_response');
    rows.push(...page.data);
    if(!page.has_more)return rows;
    if(!page.data.length)throw new Error('invalid_pagination');
    after=page.data.at(-1).id;
  }
  throw new Error('pagination_limit');
}
export async function verifySignature(raw, signature, secret, now=Date.now()/1000) {
  if(!secret||!signature)return false;
  const fields=signature.split(',').map(v=>v.trim().split('='));
  const timestamps=fields.filter(([k])=>k==='t');
  if(timestamps.length!==1||!/^\d+$/.test(timestamps[0][1]))return false;
  const t=timestamps[0][1];if(Math.abs(now-Number(t))>300)return false;
  const key=await crypto.subtle.importKey('raw',new TextEncoder().encode(secret),{name:'HMAC',hash:'SHA-256'},false,['verify']);
  for(const [scheme,value] of fields) {
    if(scheme!=='v1'||!/^([a-f0-9]{2}){32}$/i.test(value))continue;
    const bytes=Uint8Array.from(value.match(/../g),v=>parseInt(v,16));
    if(await crypto.subtle.verify('HMAC',key,bytes,new TextEncoder().encode(t+'.'+raw)))return true;
  }
  return false;
}
// Translate the calendar date in Italy, preserving local time across daylight-saving changes.
const romeOffset=new Intl.DateTimeFormat('en',{timeZone:'Europe/Rome',timeZoneName:'shortOffset'});
function offsetAt(ms) {
  const zone=romeOffset.formatToParts(ms).find(part=>part.type==='timeZoneName').value;
  return Number(zone.replace('GMT',''))*3600000;
}
function monthEnd(start) {
  const instant=start*1000;
  const local=new Date(instant+offsetAt(instant));
  const day=local.getUTCDate();
  local.setUTCDate(1);
  local.setUTCMonth(local.getUTCMonth()+2,0);
  local.setUTCDate(Math.min(day,local.getUTCDate()));
  const target=local.getTime();
  // Pick the earliest matching instant for an ambiguous hour and move forward across a gap.
  const early=target-offsetAt(target+86400000), late=target-offsetAt(target-86400000);
  const candidates=[early,late].sort((a,b)=>a-b);
  return (candidates.find(t=>t+offsetAt(t)===target) ?? candidates[1])/1000;
}
async function paymentCharge(env,paymentIntent) {
  const pi=await stripe(env,'/payment_intents/'+encodeURIComponent(paymentIntent),{'expand[]':'latest_charge'});
  let charge=pi.latest_charge;
  if(typeof charge==='string')charge=await stripe(env,'/charges/'+encodeURIComponent(charge));
  return {pi,charge};
}
const revokedCharge = c => c.refunded||c.amount_refunded>0||c.disputed;
async function verifiedPayment(env,paymentIntent) {
  if(!paymentIntent)return false;
  const {pi,charge}=await paymentCharge(env,paymentIntent);
  return pi.status==='succeeded'&&!!charge&&!revokedCharge(charge);
}
export async function fulfill(env,event) {
  const ref=event.data.object;
  if(['charge.refunded','charge.dispute.created'].includes(event.type)) {
    let pi=id(ref.payment_intent),chargeCustomer=id(ref.customer);
    if(ref.charge&&(!pi||!chargeCustomer)) {
      const charge=await stripe(env,'/charges/'+encodeURIComponent(id(ref.charge)));
      pi=pi||id(charge.payment_intent);chargeCustomer=chargeCustomer||id(charge.customer);
    }
    if(pi) {
      const affected=await env.ACCESS_DB.prepare('SELECT DISTINCT email FROM passes WHERE payment_intent=?').bind(pi).all();
      await env.ACCESS_DB.prepare('UPDATE passes SET revoked=1 WHERE payment_intent=?').bind(pi).run();
      for(const row of affected.results||[])await invalidateAccessCache(env,row.email);
    }
    // Subscription invoice refund/dispute: access is read live from Stripe, so
    // dropping the cached snapshot is enough to re-check the paid invoice.
    const customerId=chargeCustomer;
    if(customerId) {
      try {
        const customer=await stripe(env,'/customers/'+encodeURIComponent(customerId));
        if(customer.email)await invalidateAccessCache(env,normalize(customer.email));
      } catch {}
    }
    return;
  }
  if(['customer.subscription.created','customer.subscription.updated','customer.subscription.deleted',
      'invoice.paid','invoice.payment_failed'].includes(event.type)) {
    const customerId=id(ref.customer);
    if(customerId) {
      const customer=await stripe(env,'/customers/'+encodeURIComponent(customerId));
      if(customer.email)await invalidateAccessCache(env,normalize(customer.email));
    }
    return;
  }
  if(['checkout.session.expired','checkout.session.async_payment_failed'].includes(event.type)) {
    if(!ref.metadata?.gold_renewal_id)return;
    const session=await stripe(env,'/checkout/sessions/'+encodeURIComponent(ref.id));
    if(session.payment_status!=='unpaid')return;
    if(event.type==='checkout.session.expired'&&session.status!=='expired')return;
    if(event.type==='checkout.session.async_payment_failed') {
      const piId=id(session.payment_intent);
      if(session.status!=='complete'||!piId)return;
      const pi=await stripe(env,'/payment_intents/'+encodeURIComponent(piId));
      if(!['canceled','requires_payment_method'].includes(pi.status))return;
    }
    await closeFailedRenewal(env,session);
    return;
  }
  if(!['checkout.session.completed','checkout.session.async_payment_succeeded'].includes(event.type))return;
  const s=await stripe(env,'/checkout/sessions/'+encodeURIComponent(ref.id),{'expand[]':'line_items'});
  if(s.livemode !== (env.STRIPE_MODE==='live'))throw new Error('mode_mismatch');
  if(s.mode==='subscription') {
    if(s.status!=='complete')return;
    const rows=s.line_items?.data||[];
    if(rows.length!==1||s.line_items.has_more||rows[0].quantity!==1)return;
    if(!subscriptionCatalog(env).has(id(rows[0].price)))return;
    const emails=new Set([normalize(s.customer_details?.email||s.customer_email)]);
    // Gold login uses the Stripe customer email, which may differ from the
    // email typed in Checkout: invalidate that cache entry as well.
    if(id(s.customer)) {
      try{emails.add(normalize((await stripe(env,'/customers/'+encodeURIComponent(id(s.customer)))).email));}catch{}
    }
    for(const email of emails)if(email)await invalidateAccessCache(env,email);
    return;
  }
  if(event.type==='checkout.session.completed'&&ref.payment_status!=='paid')return;
  if(s.mode!=='payment'||s.payment_status!=='paid'||s.status!=='complete')return;
  if(s.livemode !== (env.STRIPE_MODE==='live'))throw new Error('mode_mismatch');
  const rows=s.line_items?.data||[];
  if(rows.length!==1||s.line_items.has_more||rows[0].quantity!==1)return;
  const priceId=id(rows[0].price);
  if(!priceId)return;
  const entry=Object.entries({...passPlans(env),...plans(env),...plans(env,OLD_PLANS)}).find(([,p])=>p.price===priceId);
  if(!entry)return;
  const [plan,p]=entry;
  const order=await renewalOrder(env,s);
  if(order&&(order.plan!==plan||order.status==='expired'))throw new Error('invalid_renewal_plan');
  const expected=order?order.amount:p.amount;
  if(order&&(s.currency!=='eur'||s.amount_total!==expected||expected!==(order.promo?Math.round(p.amount*.9):p.amount)||s.amount_subtotal!==p.amount||s.total_details?.amount_discount!==p.amount-expected))throw new Error('invalid_renewal_amount');
  if(!order&&(s.currency!=='eur'||s.amount_total!==p.amount))return;
  // Bot passes carry the OTP-verified email in metadata: Gold login must use
  // exactly that email, whatever is typed in Checkout.
  const botPass=Object.hasOwn(PASS_PLANS,plan)&&s.metadata?.source==='telegram_bot'&&s.metadata?.kind==='gold_pass';
  if(botPass&&s.metadata.plan!==plan.replace('_pass',''))return;
  const email=order?order.email:botPass?normalize(s.metadata.email):normalize(s.customer_details?.email);
  if(!email||!id(s.payment_intent))throw new Error('missing_customer');
  // Fetch authoritative charge state too: late/retried success must not restore refunded access.
  const {pi,charge}=await paymentCharge(env,id(s.payment_intent));
  if(pi.status!=='succeeded')return;
  if(!charge)throw new Error('charge_unavailable');
  const revoked=revokedCharge(charge)?1:0;
  const paidAt=Number(event.created);
  if(!Number.isFinite(paidAt)||paidAt<Number(s.created))throw new Error('invalid_payment_time');
  if(plan==='monthly')return;
  const isNew=Object.hasOwn(PLANS,plan)||Object.hasOwn(PASS_PLANS,plan);
  // Stack after the whole contiguous entitlement (pass + trial + legacy
  // subscription already ending), never inside time already paid for.
  const previous=Object.hasOwn(PASS_PLANS,plan) ? await accountAccess(env,email,paidAt)
    : isNew ? await subscriptionAccess(env,email,paidAt) : null;
  const earliest=Math.max(paidAt,previous?.active?(previous.expires_at||0):0);
  // Compare and insert in one statement: a concurrent purchase forces a fresh calculation.
  // Ignore an isolated future pass when the account is already expired (for example after
  // a refund). Preserve active and contiguous time, including a payment delivered out of order.
  const anchor=order?`WITH RECURSIVE coverage(t) AS (
      SELECT ?1 UNION SELECT p.expires_at FROM coverage JOIN passes p
      ON p.email=?2 AND p.revoked=0 AND p.expires_at>t AND (p.starts_at<=t OR (p.starts_at<=?3 AND p.expires_at>?3))
    ) SELECT MAX(t) AS t FROM coverage`:
    'SELECT MAX(?1,COALESCE(MAX(expires_at),0)) AS t FROM passes WHERE email=?2 AND revoked=0 AND ?3';
  const anchorArgs=[earliest,email,order?Math.max(paidAt,Math.floor(Date.now()/1000)):Number(isNew)];
  for(let attempt=0;attempt<8;attempt++) {
    const current=await env.ACCESS_DB.prepare(anchor).bind(...anchorArgs).all();
    const start=current.results[0].t;
    const end=plan==='pass1m' ? monthEnd(start) : start+p.seconds;
    const sql=`INSERT INTO passes(checkout_id,email,plan,payment_intent,starts_at,expires_at,revoked)
      SELECT ?4,?2,?5,?6,?7,?8,?9 WHERE (?7=(${anchor})) ON CONFLICT(checkout_id) DO NOTHING`;
    await env.ACCESS_DB.prepare(sql).bind(...anchorArgs,s.id,plan,id(s.payment_intent),start,end,revoked).run();
    const saved=await env.ACCESS_DB.prepare('SELECT checkout_id FROM passes WHERE checkout_id=?').bind(s.id).all();
    if(saved.results.length) {
      // Payment verified and credited: the pending bot checkout is resolved,
      // so a later intentional purchase (stacking more days) is not blocked.
      try{await env.ACCESS_DB.prepare('DELETE FROM telegram_bot_checkouts WHERE checkout_id=?').bind(s.id).run();}catch{}
      await markRenewalPaid(env,order,s,paidAt);
      await invalidateAccessCache(env,email);
      return;
    }
  }
  throw new Error('concurrent_pass_purchase');
}
export async function access(env,email,now=Math.floor(Date.now()/1000)) {
  // Keep the existing low-cost authorization path for every private data read.
  if(VIPS.has(email))return {active:true,source:'vip',authentication:'legacy_email_only'};
  if(env.ACCESS_DB) {
    const result=await env.ACCESS_DB.prepare('SELECT expires_at,plan,payment_intent FROM passes WHERE email=? AND revoked=0 AND starts_at<=? AND expires_at>? ORDER BY expires_at DESC').bind(email,now,now).all();
    for(const row of result.results||[]) {
      if(await verifiedPayment(env,row.payment_intent))return {active:true,source:'stripe_pass',plan:row.plan,plan_label:PASS_PLANS[row.plan]?.label||null,expires_at:row.expires_at,authentication:'legacy_email_only'};
    }
  }
  return subscriptionAccess(env,email,now);
}
async function accountAccess(env,email,now) {
  if(VIPS.has(email))return {active:true,source:'vip',expires_at:null,has_verified_payment:false,authentication:'legacy_email_only'};
  const sub=await subscriptionAccess(env,email,now,true);
  let result=sub, end=sub.active?sub.expires_at:now, history=sub.expires_at||0;
  let verified=sub.has_verified_payment===true;
  if(env.ACCESS_DB) {
    const rows=(await env.ACCESS_DB.prepare('SELECT starts_at,expires_at,plan,payment_intent FROM passes WHERE email=? AND revoked=0 ORDER BY starts_at').bind(email).all()).results||[];
    // Check relevant passes plus the most recent expired purchase for promotion history.
    const expired=rows.filter(r=>r.expires_at<=now).at(-1);
    for(const row of rows) {
      if(row.expires_at<=now&&row!==expired)continue;
      if(!await verifiedPayment(env,row.payment_intent))continue;
      verified=true;
      if(row.expires_at<=now)history=Math.max(history,row.expires_at);
      if(row.starts_at<=end&&row.expires_at>now) {
        if(row.starts_at<=now)result={active:true,source:'stripe_pass',plan:row.plan,plan_label:PASS_PLANS[row.plan]?.label||null};
        end=Math.max(end,row.expires_at);
      }
    }
  }
  return {...result,expires_at:result.active?end:(history||null),has_verified_payment:verified,authentication:'legacy_email_only'};
}
async function subscriptionAccess(env,email,now,summary=false) {
  let best=null,history=0,verified=false;
  const catalog=subscriptionCatalog(env);
  const customers=await all(env,'/customers',{email});
  for(const customer of customers) {
    const subs=await all(env,'/subscriptions',{customer:customer.id,status:'all'});
    for(const sub of subs) {
      const valid=(sub.items?.data||[]).filter(item=>catalog.has(id(item.price)));
      if(!valid.length)continue;
      const plan=catalog.get(id(valid[0].price));
      const periodEnd=Math.max(...valid.map(i=>i.current_period_end||sub.current_period_end||0));
      const expiry=sub.status==='trialing'?(sub.trial_end||periodEnd):periodEnd;
      const end=Math.min(expiry||0,sub.cancel_at||expiry||0,sub.ended_at||expiry||0);
      if(end<=now)history=Math.max(history,end);
      // Paid access runs to the end of the paid period: cancellation keeps it,
      // a failed renewal (past_due/incomplete) never extends it past period end.
      const active=['active','trialing','past_due'].includes(sub.status)&&end>now&&
        !(sub.status==='past_due'&&now>=periodEnd);
      let invoice;
      if(sub.latest_invoice&&(active||(summary&&!verified))) {
        invoice=await stripe(env,'/invoices/'+encodeURIComponent(id(sub.latest_invoice)),{'expand[]':'payments'});
        if(invoice.status==='paid'&&invoice.amount_paid>0) {
          const payments=invoice.payments?.data||[];
          if(payments.length) {
            for(const p of payments) {
              if(p.status==='paid'&&p.amount_paid>0&&p.payment?.type==='payment_intent'&&await verifiedPayment(env,id(p.payment.payment_intent))) {verified=true;break;}
            }
          } else verified=true;
        }
      }
      if(!active)continue;
      if(sub.status==='active'&&invoice&&invoice.status!=='paid'&&now>=periodEnd)continue;
      // A renewal/first invoice for the period already running and still
      // unpaid (past_due after a failed renewal rolls current_period_end to
      // the unpaid period) never grants that period. A future or proration
      // invoice during a paid period does not cut access.
      const periodStart=Math.min(...valid.map(i=>i.current_period_start||sub.current_period_start||Infinity));
      const invoicePeriodStart=invoice?.lines?.data?.[0]?.period?.start??invoice?.period_start??periodStart;
      if(['active','past_due'].includes(sub.status)&&invoice&&invoice.status!=='paid'&&invoice.amount_due>0&&
         ['subscription_cycle','subscription_create'].includes(invoice.billing_reason)&&now>=invoicePeriodStart)continue;
      if(['active','past_due'].includes(sub.status)&&invoice?.status==='paid'&&invoice.amount_paid>0&&!verified)continue;
      const candidate={active:true,source:'stripe_subscription',plan,
        plan_label:SUBSCRIPTION_PLANS[plan]?.label||'Gold mensile',
        subscription_status:sub.status,is_trial:sub.status==='trialing',
        cancel_at_period_end:!!sub.cancel_at_period_end,
        next_renewal_at:sub.cancel_at_period_end||sub.cancel_at?null:(periodEnd||null),
        expires_at:end,authentication:'legacy_email_only'};
      if(!best||end>best.expires_at)best=candidate;
    }
  }
  const entitlement=best||{active:false};
  return summary?{...entitlement,expires_at:entitlement.expires_at??(history||null),has_verified_payment:verified}:entitlement;
}
export default {
  async scheduled(event,env) { if(env.AUTH_ENABLED==='true')await cleanupAuth(env); },
  async fetch(request,env) {
    const explorer=await explorerRoute(request,env,{sessionEmail,
      access:(e,email,now)=>cachedAccess(e,email,now,()=>access(e,email,now))});
    if(explorer)return explorer;
    const testLogin=await goldTestLoginPage(request,env);
    if(testLogin)return testLogin;
    const trialResponse=await telegramTrialRoute(request,env,accountAccess,subscriptionPrice(env),Math.floor(Date.now()/1000),{plans:Object.fromEntries(Object.entries(passPlans(env)).map(([k,v])=>[k.replace('_pass',''),v])),priceIds:[...subscriptionCatalog(env).keys()],accountAccess});
    if(trialResponse)return trialResponse;
    const authResponse=await authRoute(request,env,access,Math.floor(Date.now()/1000),{
      status:async(email,now,fresh=false)=>renewalStatus(env,email,await cachedAccess(env,email,now,()=>renewalEnabled(env)?accountAccess(env,email,now):access(env,email,now),fresh),now,passPlans(env)),
      checkout:(req,email,now)=>renewalCheckout(req,env,email,now,{access:accountAccess,catalog:passPlans(env),stripe})
    });
    if(authResponse)return authResponse;
    const u=new URL(request.url),origin=request.headers.get('Origin');
    const headers={'Content-Type':'application/json','Cache-Control':'no-store','Vary':'Origin'};
    if(ORIGINS.has(origin))Object.assign(headers,{'Access-Control-Allow-Origin':origin,'Access-Control-Allow-Methods':'GET, POST, OPTIONS','Access-Control-Allow-Headers':'Content-Type'});
    const reply=(body,status=200)=>Response.json(body,{status,headers});
    if(request.method==='OPTIONS')return new Response(null,{status:ORIGINS.has(origin)?204:403,headers});
    if(!['live','test'].includes(env.STRIPE_MODE))return reply({error:'Configurare STRIPE_MODE.'},503);
    try {
      if(u.pathname==='/api/stripe-webhook'&&request.method==='POST') {
        if(!env.ACCESS_DB||!env.STRIPE_WEBHOOK_SECRET)return reply({error:'Webhook non configurato.'},503);
        const raw=await request.text();
        if(raw.length>1048576)return reply({error:'Payload troppo grande.'},413);
        if(!await verifySignature(raw,request.headers.get('Stripe-Signature'),env.STRIPE_WEBHOOK_SECRET))return reply({error:'Firma non valida.'},400);
        let event;try{event=JSON.parse(raw);}catch{return reply({error:'JSON non valido.'},400);}
        if(event.livemode!==(env.STRIPE_MODE==='live'))return reply({error:'Ambiente errato.'},400);
        await fulfill(env,event);return reply({received:true});
      }
      if(origin&&!ORIGINS.has(origin))return reply({error:'Origine non consentita.'},403);
      if(u.pathname==='/api/create-checkout-session'&&request.method==='POST') {
        // Purchases happen in the Telegram bot with a verified email, so the
        // Gold login email always matches the Stripe customer email.
        return reply({error:'Acquisto tramite bot Telegram: apri @ArabSniperBot e scrivi /piani.',bot:'https://t.me/ArabSniperBot?start=piani'},410);
      }
      if((u.pathname==='/'||u.pathname==='/api/check-access')&&request.method==='GET') {
        if(env.AUTH_ENABLED==='true')return reply({active:false,error:'Usa il codice email per accedere.'},401);
        const email=normalize(u.searchParams.get('email'));
        if(!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)||email.length>254)return reply({active:false});
        return reply(await access(env,email));
      }
      return reply({error:'Percorso non disponibile.'},404);
    }catch(e){console.error('worker_error',{path:u.pathname,message:String(e?.message||e)});return reply({active:false,error:'Servizio pagamenti temporaneamente non disponibile.'},503);}
  }
};
