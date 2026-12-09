# Gold · Shadow — risultati osservati

La vista Gold misura la shortlist sperimentale dal primo report pubblicato con questo registro. Il campione visibile copre gli ultimi 28 giorni. Gli oggetti originali del registro hanno una chiave immutabile e rimangono nel deposito privato. Le proposte percorrono la normale pubblicazione Gold del Fast. Il catalogo autenticato contiene il riepilogo, la data della rilevazione e l’impronta del report.

## Evidenza al momento della pubblicazione

La chiave stabile di confronto combina identificativo della partita e contratto normalizzato. Ogni apparizione nel report conserva anche l’impronta della specifica fotografia V7, la versione dell’algoritmo, la configurazione disponibile, la decisione e l’orario di pubblicazione attestato dal catalogo. Il registro conserva gli slot esclusi e le giornate prive di fotografie utili. Un’eventuale pubblicazione interrotta rimane una bozza privata fino alla verifica del catalogo. In recupero la ricevuta distingue l’ora del catalogo conservato da quella della scrittura verificata.

Per le quote conserva contratto, linea, bookmaker, aggiornamento del provider, osservazione ed eseguibilità. Campo, fair, V7 e correzione sperimentale sono quattro campi distinti. I dati sconosciuti restano nulli. Il movimento separa variazione fair e aggio. OCI è un descrittore del movimento. Il registro conserva consenso, persistenza e inversione dove la serie li documenta.

## Refertazione e misure

- Il collegamento agli esiti usa il checkpoint V7 e la sua impronta. Un orario discordante, un esito osservato oltre il cutoff o un parziale mancante lasciano il contratto in attesa con una ragione. I riferimenti agli esiti sono salvati in oggetti separati dalla previsione.
- La prima proposta pubblicata per contratto alimenta la valutazione delle scelte. La vista delle escluse usa la prima apparizione dei contratti mai selezionati nella finestra. Per Brier, log loss e calibrazione, gli esiti complementari della stessa partizione contano una volta. Campo, fair, V7 e variante sono confrontati sulle stesse righe binarie che dispongono di tutte e quattro le stime.
- Vincite e perdite intere alimentano il tasso di riuscita con intervallo di Wilson. Il ROI è una simulazione a un’unità virtuale per scelta e usa il peso di liquidazione reale del contratto, inclusi rimborsi e mezze liquidazioni. Entra nella simulazione solo il prezzo documentato e fresco nel momento della pubblicazione. L’intervallo al 95% è calcolato ricampionando separatamente per partita e per data.
- Il CLV usa una rilevazione successiva e anteriore al calcio d’inizio sullo stesso bookmaker e contratto nativo, con partizione verificata e aggiornamento entro le tre ore precedenti alla gara. La metrica rimane indisponibile se manca questa evidenza. La finestra iniziale dipende dagli archivi V7 refertati dall’Auditor, quindi un risultato già visibile nel punteggio live può restare pendente nel registro.

## Validazione

La #273 contiene profili retrospettivi su 3.707 righe del 19–25 novembre. L’Over 1,5 PT con λ almeno 1,35 ha dato 12 esiti su 32 nel profilo esaminato e 0 su 4 nei casi selezionati del 25 novembre. Tutte le 688 coppie complementari esaminate erano prive della prova richiesta per un confronto allo stesso bookmaker. Si conserva questa evidenza a fini diagnostici.

La #308 ha stimato la correzione il 25–29 novembre, validato il 4–6 dicembre e usato il 7–8 dicembre come blocco successivo. La correzione ha migliorato il Brier complessivo del blocco successivo e ha peggiorato i due mercati PT target. Il 25 novembre compare anche nella ricerca #273. Il registro prospettico parte dalle nuove pubblicazioni e tiene separati questi insiemi, senza sommarne i campioni. [PR #273](https://github.com/arabsnipertech-bet/arabsniper2/pull/273) · [PR #308](https://github.com/arabsnipertech-bet/arabsniper2/pull/308)

Le stime del registro sono congelate alla pubblicazione. Le quote successive e gli esiti servono esclusivamente alla valutazione. Una futura stima richiede una finestra di allenamento antecedente alla validazione e un holdout ancora successivo definito prima di osservare gli esiti. Sui gruppi sotto il minimo già usato per le fasce di calibrazione la vista espone «evidenza insufficiente». Le metriche osservate restano a fini di ricerca.
