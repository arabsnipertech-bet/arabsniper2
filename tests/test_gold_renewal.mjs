// diag count 5 test_gold_renewal.mjs temporary
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<5;i++)console.log('::error title=diagcount::x');process.exit(1);});
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {renewalStatus,renewalCheckout} from '../workers/stripe-access/renewal.mjs';
import {PASS_PLANS} from '../workers/stripe-access/worker.mjs';

test('Gold status shows one-time passes and bot management, never a site checkout',async()=>{
  const now=Math.floor(Date.now()/1000);
  const status=await renewalStatus({},'user@example.com',
    {active:true,source:'stripe_subscription',plan:'monthly',expires_at:now+86400,has_verified_payment:true},
    now,PASS_PLANS);
  assert.equal(status.renewal.enabled,false);
  assert.equal(status.renewal.promo_eligible,false);
  assert.deepEqual(status.renewal.plans.map(p=>[p.key,p.amount,p.days,p.renewal]),
    [['weekly_pass',699,7,false],['monthly_pass',1499,30,false],['annual_pass',11900,365,false]]);
  assert.match(status.renewal.bot,/ArabSniperBot/);
  const checkout=await renewalCheckout(new Request('https://arabsniperbet.com/api/auth/renew',{method:'POST'}),
    {},'user@example.com',now,{});
  assert.equal(checkout.status,410);
  assert.match(checkout.error,/bot Telegram/);assert.match(checkout.error,/nessun rinnovo/);
});
