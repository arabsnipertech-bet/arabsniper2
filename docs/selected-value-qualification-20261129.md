# Livelli delle singole proposte, 29 novembre 2026

Policy: `SELECTED_VALUE_AND_PRICE_EVIDENCE_20261129_V1`.

La qualificazione avviene dopo l'elezione delle tre proposte: non cambia mercati,
quote, probabilità, EV, lambda o peso mercato V7 (0,80). Ogni proposta può essere
promossa indipendentemente dalle altre due. Il livello della partita è il massimo
tra quelli delle proposte visibili, non una convalida collettiva.

## GOLD

Servono storico adeguato al periodo, i criteri numerici e strutturali Gold del
mercato, rispetto dei limiti del ruolo, coerenza con le proposte convalidate e
assenza di conflitto di valore con l'opposto. Quota realmente eseguibile,
bookmaker e timestamp devono coincidere tra fonte e scelta. Restano gli intervalli
di quota/probabilità, i controlli dell'aggio e il minimo EV prudente del 2%
(maggiorato con aggio elevato), incluso per GG FT, 1 FT e 2 FT.

Un prezzo invariato conservato può qualificarsi solo entro l'ordinaria finestra
di freschezza del provider: sei ore, ridotte a un'ora nelle ultime tre ore prima
del calcio d'inizio. La rilettura della cache non rinnova questi tempi.
Le stime di quota equa e i prezzi sintetici non qualificano.

OCI, direzione della quota e persistenza restano informazioni descrittive; non
attribuiscono né negano il livello. Il precedente audit di flusso rimane distinto
per confrontare le regole, senza costituire il nuovo badge.

## PLATINUM

Oltre a GOLD, la probabilità statistica prima della componente mercato deve
sostenere il prezzo offerto (EV statistico non negativo). La sensibilità deve
essere interamente verificata e l'EV prudente riproducibile dai suoi pesi.
Servono due riscontri reali recenti: due bookmaker, oppure due aggiornamenti
distinti dello stesso bookmaker con timestamp provider e osservazione distinti.
Il prezzo selezionato deve essere uno dei riscontri.

Ogni riscontro deve appartenere allo stesso mercato/linea, avere un mercato
completo dello stesso operatore, aggio tra 0 e 8%, sostegno statistico e superare
il minimo EV prudente applicabile. Nessun vincolo di OCI minimo/massimo, ribasso
o persistenza. Un solo dato o due letture della stessa cache non bastano.
Un aggiornamento provider distinto è un riscontro temporale, non una nuova
osservazione indipendente del risultato sportivo.

## Scadenza e verifica

Il livello attuale scende PLATINUM → GOLD → BLU quando scadono i rispettivi
riscontri. Rimangono il contratto e il prezzo originale. Gold ed Explorer
applicano le stesse scadenze; i documenti storici non vengono riclassificati.

La verifica di rilascio confronta vecchia e nuova versione sullo stesso input
prematch sigillato, con rete vietata durante il replay. Controlla invarianza di
previsioni, prezzi, contratti eletti e originali; esporta solo contatori aggregati.
Non chiama API-Football né scrive su R2.

Questi sono livelli di evidenza e requisiti di prodotto, non soglie già calibrate
su un campione indipendente né garanzie di vincita. La nuova policy è identificata
nelle fotografie future per verificarne calibrazione ed esiti senza alterare le
scelte passate. Due riscontri di prezzo non dimostrano da soli migliori previsioni.

## Compatibilità dell'archivio PLATINUM

Il journal verifica le nuove proposte con la policy che le ha promosse, leggendo
la fotografia V7 sigillata e riproducendo la prova al suo orario originale.
Controlla fonte, prezzo, riscontri, sensibilità, scelta pubblicata e identità della
prova; orari equivalenti UTC/Italia sono lo stesso istante. Nessuna nuova quota
o osservazione viene attribuita al passaggio nell'archivio.

Le fotografie del vecchio flusso restano nella loro coorte originale. Le nuove
conservano il proprio ID di policy, il sigillo V7, la proposta primaria e tutte
le singole PLATINUM selezionate. Anche il ritiro di una proposta viene registrato,
senza recuperare una scelta precedente. I report separano gli ID delle policy.
La verifica di rilascio include il passaggio attraverso l'archiviatore PLATINUM;
il test del journal completo copre anche il caso positivo privo di OCI.
