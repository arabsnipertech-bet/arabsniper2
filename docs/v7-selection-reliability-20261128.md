# V7: movimenti, supporto per periodo e protezione degli slot

Una quota conservata dalla cache poteva avere `net_delta_pct=0` anche quando
`opening_delta_pct` documentava un movimento reale. La cache descrive la validita
del prezzo attuale, non l'intera traiettoria prematch. Le nuove catture conservano
la variazione dalla prima osservata, l'ultimo tratto e lo stato della cache come
misure distinte. Una sola osservazione rimane movimento mancante. Lo spostamento
storico non diventa un OCI corrente o una conferma di flusso.

La nuova policy e `V7_SELECTION_RELIABILITY_20261128_V1`. Restano invariati i tre
slot, i mercati, le fasce di quota e probabilita, il kernel Poisson, le lambda,
le probabilita e il peso base mercato 0,80. Non si introducono soglie lambda
1,3/2,6/2,7, bonus ai movimenti, nuove API o modifiche alla grafica/messaggi social.

## Supporto del periodo corretto

La precedente ammissione V7 richiedeva insieme campione FT e PT anche per un
contratto puramente FT. Ora un FT usa i requisiti FT gia esistenti. PT conserva
il suo campione PT e l'ancoraggio FT; ST e combinazioni richiedono anche i periodi
effettivamente coinvolti. `history_support` documenta gli stati utilizzati.
Non si trasforma uno storico assente in un dato positivo e non si allenta la
qualita gia attribuita alla riga del mercato.

## Scelte e prezzi

- Nel completamento, a parita degli altri requisiti di ammissione, una quota
  realmente osservata precede una stima equa priva di prezzo eseguibile.
- La revisione di una Consigliata Over di tempo non puo sostituire una scelta
  qualificata con una linea piu probabile ma non qualificabile per EV/supporto
  prudente. Il recupero BLU della linea inferiore resta disponibile quando
  l'incumbent era gia un'osservazione: inclusa la regola generale Carpi/Lecco.
- Il Colpaccio resta una singola con prezzo osservato secondo la regola corrente.

## Apprendimento e calibrazione

I kickoff conflittuali della stessa fixture vengono esclusi dalla popolazione
di apprendimento, senza modificare fotografie o risultati originali. I conflitti
devono essere noti entro il cutoff; osservazioni future non possono escludere
un campione passato. Una data di cattura esplicitamente postmatch viene rifiutata.

Il report ordinario aggiunge calibrazione per mercato/configurazione e per
origine salvata: Poisson grezzo, statistica prematch, V7 e fair. I mancanti non
sono sostituiti da altre probabilita. La selezione dell'ultimo snapshot e i suoi
candidati non scelti vengono descritti separatamente; non si ricostruisce la P
originaria di un vecchio commitment. La diagnostica non applica nuovi pesi o
soglie e non usa il ROI per scegliere la modifica.

## Rilascio e verifica

I test coprono finestre, singola osservazione, inversione dell'ultimo tratto,
supporto FT/PT/ST, invarianti numeriche, prezzi osservati, Consigliata qualificata,
conflitti temporali, mancanti e conservazione delle fotografie.

Il controllo una tantum nella CI della sola PR di questa release legge il
checkpoint privato e confronta fino a 24 fotografie future del 29 novembre con
la revisione precedente, allo stesso istante e prezzo. Emette solo aggregati,
non esporta record privati, non chiama il provider e non scrive su R2. Un replay
compattato non riproducibile e dichiarato tale, non contato come verifica valida.

Il push e classificato come aggiornamento da dati conservati: il Fast esistente
riapplica la policy ai cinque giorni senza nuova raccolta API-Football, conserva
gli istanti delle fonti e pubblica tramite il mutex e il checkpoint ordinari.
Le fotografie delle partite iniziate non vengono ricalcolate. L'Auditor ordinario
usera la nuova diagnostica al successivo rapporto giornaliero.

Il Publisher esclude sia i push di codice sia i Fast avviati da un push: applicare
una correzione non autorizza un invio editoriale. Gli eventi ordinari programmati
o esplicitamente richiesti mantengono il comportamento precedente. Il preflight
sonda inoltre in sola lettura l'oggetto del checkpoint che ha gia bloccato i Fast
ordinari, riportando solo dimensione, esito e codice di errore sanificato.

Rollback: revert del commit della release e nuovo refresh ordinario; nessun
ripristino o riscrittura degli archivi storici e necessario.
