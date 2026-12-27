# Gold · nuovi piani ricorrenti (27/12/2026) — PR, non ancora live

## Piani Stripe live già creati

| Piano | Prezzo | Price ID live |
|---|---:|---|
| Settimanale | 6,99 €/settimana | `price_1UrBnOH763HaPm5UiyM1RDKj` |
| Mensile | 14,99 €/mese | `price_1UrBnVH763HaPm5UbwbGFLtC` |
| Annuale | 119 €/anno | `price_1UrBncH763HaPm5UPlH5MZzv` |

Rinnovo automatico, cancellazione quando si vuole, accesso fino a fine periodo
pagato. Vecchi pass singoli e vecchi mensili 29/19/19,90 € restano riconosciuti
fino a scadenza; nessun cambio prezzo automatico per chi è già abbonato.

## Flussi

- **Bot Telegram** (`@ArabSniperBot`, chat privata): `/piani`, `/settimanale`,
  `/mensile`, `/annuale`, `/prova`, `/gestisci`, `/stato`. Email verificata con
  codice prima di checkout Stripe (mode subscription), portale gestione o stato.
  Se pass/prova/abbonamento sono già attivi, il bot blocca un secondo acquisto
  (niente doppio addebito). Un solo checkout pendente per email.
- **Prova gratuita**: 7 giorni, nessuna carta, `cancel_at=trial_end`, sul nuovo
  mensile. Reset una tantum fino al 31/01/2027 incluso (Europe/Rome) anche per
  chi ha già provato, ledger separato `gold-reset-2027-01` in
  `telegram_campaign_claims`; storico prove mai cancellato. Chi ha un
  abbonamento pagato con rinnovo attivo non consuma il reset.
- **Accesso Gold sul sito**: email inserita → controllo Stripe pass/abbonamento
  legato a quell'email → solo se attivo, codice OTP via email → sessione Gold.
  Il bot rimanda a questo accesso; non esiste accesso Gold solo Telegram.
  Homepage e Gold non creano più checkout: rimandano al bot.

## OTP email: dove nasce (verifica codice)

Non è un servizio esterno di login. Il codice nasce nel Worker:
`workers/stripe-access/auth.mjs`, funzione `authRoute`,
endpoint `POST /api/auth/request-code`:

1. controllo accesso Stripe per l'email (`access()` in `worker.mjs`:
   pass D1 verificati + abbonamenti allowlist nuovi/vecchi/legacy);
2. se attivo, genera codice 6 cifre (`generateCode`, CSPRNG), salva solo digest
   HMAC in D1 `gold_codes`, **scadenza codice 10 minuti** (`now+600`);
3. invia l'email tramite **Resend** (`https://api.resend.com/emails`): Resend è
   solo il servizio esterno di consegna email, non decide accesso né scadenza;
4. `POST /api/auth/verify-code` ricontrolla Stripe e crea sessione cookie
   HttpOnly **24 ore** (`SESSION_SECONDS=86400`, cookie `__Host-gold_session_24h`).

Quindi: codice 10 minuti, sessione 24 ore. Variabili/secret usati (solo nomi):
`AUTH_ENABLED`, `AUTH_ORIGIN`, `ACCESS_DB`, `GOLD_DATA`, `OTP_SECRET`,
`RESEND_API_KEY`, `EMAIL_FROM`. Stesso Resend usato dal bot per i suoi codici
(`telegram-trial.mjs`, `sendEmail`, 10 minuti).

## Da configurare prima del live (sandbox poi produzione)

1. D1 `ACCESS_DB`: eseguire `telegram-trial-schema.sql` aggiornato (tabelle
   additive `telegram_bot_intents`, `telegram_bot_codes`,
   `telegram_bot_checkouts`; nessuna cancellazione storico).
2. Stripe sandbox: creare prezzi ricorrenti test 699/1499/11900 e impostare
   `TEST_PRICE_WEEKLY`, `TEST_PRICE_MONTHLY`, `TEST_PRICE_ANNUAL`
   (+ `TEST_PRICE_MONTHLY_OLD` se si vuole provare il vecchio mensile).
   `TEST_PRICE_PASS3D/14D/1M` restano per i vecchi pass.
3. Stripe Customer Portal: attivare/configurare in dashboard (cancellazione,
   metodo pagamento) prima di `/gestisci`.
4. Webhook Stripe esistente: aggiungere eventi
   `customer.subscription.created/updated/deleted`, `invoice.paid`,
   `invoice.payment_failed` (oltre a checkout/refund/dispute già presenti).
   Servono a invalidare la cache stato Gold; l'accesso resta letto da Stripe.
5. Flag Worker: `TELEGRAM_PLANS_ENABLED=true` e
   `TELEGRAM_RESET_2027_ENABLED=true` solo dopo collaudo sandbox completo
   (acquisto, rinnovo, cancellazione, pagamento fallito, rimborso, prova reset,
   login Gold email+codice). Fino ad allora niente annuncio prezzi su Telegram.
6. Rigenerare bundle: `python3 workers/stripe-access/build_production.py`,
   poi deploy Worker + homepage/Gold insieme. Rollback: revert PR + flag a false;
   i prezzi Stripe creati restano innocui se non venduti.
