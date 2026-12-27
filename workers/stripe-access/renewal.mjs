// Session-bound renewals. No identity, price or entitlement is accepted from the client.
export const renewalEnabled = env => env.GOLD_RENEWAL_ENABLED==='true';
async function first(env,sql,...args) {
 return (await env.ACCESS_DB.prepare(sql).bind(...args).all()).results?.[0]||null;
}
export async function invalidateAccessCache(env,email) {
 if(renewalEnabled(env))await env.ACCESS_DB.prepare('DELETE FROM gold_access_cache WHERE email=?').bind(email).run();
}
export async function cachedAccess(env,email,now,load,fresh=false) {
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
export async function renewalStatus(env,email,value,now,catalog) {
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
export async function renewalCheckout(request,env,email,now,{access,catalog,stripe}) {
 return {error:'Acquisto pass Gold tramite bot Telegram: apri @ArabSniperBot e scrivi /piani. Pagamento unico, nessun rinnovo automatico.',status:410};
}
export async function renewalOrder(env,session) {
 const orderId=session.metadata?.gold_renewal_id;
 if(!orderId)return null;
 const row=await first(env,'SELECT * FROM gold_renewals WHERE id=?',orderId);
 if(!row||session.client_reference_id!==row.id||(row.checkout_id&&row.checkout_id!==session.id)||session.created<row.created_at||session.expires_at!==row.expires_at)throw Error('invalid_renewal_order');
 return row;
}
export async function markRenewalPaid(env,order,session,paidAt) {
 if(!order)return;
 await env.ACCESS_DB.prepare("UPDATE gold_renewals SET checkout_id=?,status='fulfilled',payment_intent=?,fulfilled_at=? WHERE id=? AND status!='fulfilled'")
  .bind(session.id,typeof session.payment_intent==='string'?session.payment_intent:session.payment_intent.id,paidAt,order.id).run();
}
export async function closeFailedRenewal(env,session) {
 const order=await renewalOrder(env,session);
 if(order)await env.ACCESS_DB.prepare("UPDATE gold_renewals SET checkout_id=?,status='expired' WHERE id=? AND status IN ('creating','open')")
  .bind(session.id,order.id).run();
}

