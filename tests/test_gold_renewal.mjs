import {test} from 'node:test';
import assert from 'node:assert/strict';
import {renewalStatus,renewalCheckout} from '../workers/stripe-access/renewal.mjs';
import {SUBSCRIPTION_PLANS} from '../workers/stripe-access/worker.mjs';

test('Gold status shows recurring plans and bot management, never a site checkout',async()=>{
  const now=Math.floor(Date.now()/1000);
  const status=await renewalStatus({},'user@example.com',
    {active:true,source:'stripe_subscription',plan:'monthly',expires_at:now+86400,has_verified_payment:true},
    now,SUBSCRIPTION_PLANS);
  assert.equal(status.renewal.enabled,false);
  assert.equal(status.renewal.promo_eligible,false);
  assert.deepEqual(status.renewal.plans.map(p=>[p.key,p.amount,p.interval]),
    [['weekly',699,'week'],['monthly',1499,'month'],['annual',11900,'year']]);
  assert.match(status.renewal.bot,/ArabSniperBot/);
  const checkout=await renewalCheckout(new Request('https://arabsniperbet.com/api/auth/renew',{method:'POST'}),
    {},'user@example.com',now,{});
  assert.equal(checkout.status,410);
  assert.match(checkout.error,/bot Telegram/);
});
