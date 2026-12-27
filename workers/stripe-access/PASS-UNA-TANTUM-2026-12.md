# Gold · pass una tantum, nessun rinnovo (27/12/2026)

Decisione Bruno: niente rinnovo automatico. I piani ricorrenti creati la
mattina del 27/12 non sono mai stati venduti (flag spenti, zero abbonamenti
nuovi) e vengono disattivati dopo la verifica del nuovo checkout live.

## Pass Stripe live (one-time)

| Pass | Prezzo | Giorni | Price ID live |
|---|---:|---:|---|
| Settimanale | 6,99 € | 7 | `price_1UrDPnH763HaPm5U317ZZODm` |
| Mensile | 14,99 € | 30 | `price_1UrDPsH763HaPm5UG7E2C5tC` |
| Annuale | 119 € | 365 | `price_1UrDPuH763HaPm5UGiD1pQJr` |

Pagamento unico (`mode=payment`): alla scadenza nessun addebito, nessuna
disdetta. Se un accesso è già attivo (pass, prova o vecchio abbonamento già
disdetto) i giorni si aggiungono alla scadenza esistente; un vecchio
abbonamento con rinnovo attivo blocca l'acquisto finché non viene disdetto
(`/gestisci`, solo legacy), per evitare doppi addebiti.

## Flussi

- **Bot** (`@ArabSniperBot`, chat privata): `/piani`, `/settimanale`,
  `/mensile`, `/annuale`, `/prova`, `/stato` (scadenza + nessun rinnovo),
  `/gestisci` (portale solo per vecchi abbonamenti con rinnovo; per pass e
  prova risponde che non c'è nulla da disdire). Email verificata con codice
  prima del checkout; l'email verificata viaggia nei metadata Stripe e il
  webhook accredita il pass D1 a quell'email, in modo idempotente
  (checkout_id chiave primaria, duplicati ignorati). Un solo checkout
  pendente per email: riuso dello stesso piano, scadenza del link se cambi
  piano, e nessun nuovo link finché un pagamento completato non risulta
  accreditato in D1.
- **Prova gratuita**: 7 giorni, nessuna carta, reset una tantum fino al
  31/01/2027 incluso (Europe/Rome) anche per chi ha già provato, ledger
  `gold-reset-2027-01`; non viene consumata se c'è un accesso pagato con
  rinnovo attivo (logica esistente). Tecnicamente resta una subscription
  Stripe con `cancel_at=trial_end` sul vecchio mensile: non può rinnovare
  né addebitare, e i testi dicono nessun rinnovo.
- **Accesso Gold sul sito**: email → controllo pass/abbonamento legato a
  quell'email → codice OTP email (10 minuti) → sessione 24 ore.
- **Promozione fine anno** (homepage e bot): segnali per ogni partita dei
  maggiori campionati analizzabili, statistica/matematica contro i valori
  dei bookmaker, migliori occasioni intercettate, proposte Gold e scelta
  dell'utente su come mettere insieme le selezioni.

## Configurazione

1. D1: `telegram-trial-schema.sql` (tabelle bot) +
   `migrate-gold-pass-una-tantum.sql` (allarga il CHECK `passes.plan` a
   `weekly_pass/monthly_pass/annual_pass`; additiva, prima del deploy).
2. Sandbox: prezzi test one-time 699/1499/11900 in
   `TEST_PRICE_WEEKLY_PASS`, `TEST_PRICE_MONTHLY_PASS`,
   `TEST_PRICE_ANNUAL_PASS` sul Worker staging (`stripe-checker-test`).
   `TEST_PRICE_MONTHLY` (ricorrente) resta per la prova gratuita.
3. Flag produzione: deploy con `TELEGRAM_PLANS_ENABLED` e
   `TELEGRAM_RESET_2027_ENABLED` spenti, smoke, poi accesi insieme.
4. Bundle: `python3 workers/stripe-access/build_production.py` a ogni
   modifica del Worker. Rollback: flag a false + revert PR; i pass già
   pagati restano validi in D1 fino a scadenza.
