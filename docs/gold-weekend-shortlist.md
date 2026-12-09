# Gold · Shortlist sperimentale per il weekend del 12–13 dicembre 2026

Il report parte dalle scelte prematch che il V7 ha già selezionato. Mostra da zero a tre contratti e ammette una scelta per partita. Nell’audit conserva la ragione principale di ogni esclusione e segue Over 1,5 PT e GG PT anche quando la Triade li lascia fuori.

## Dove passa l’evidenza

`odds_collection`, `quote_sources` e `market_discovery` normalizzano i contratti e gli orari del provider. `matrix_quotes` conserva le coppie o terne complete del singolo operatore. `context_analysis` e `statistics_first` ricavano le statistiche disponibili al momento della previsione. `lateral_matrix`, `v7_probability` e le policy di selezione producono le stime e la Triade. Il journal prematch sigilla la fotografia. L’Auditor associa gli esiti e alimenta le analisi storiche di `v7_learning`, `v7_patterns`, `adaptive_calibration` e `selection_studies`. La Gold pubblica attraverso il percorso già in uso.

- Lo storico squadra usa il contesto di casa o trasferta e riferimenti per competizione. Gli xG hanno copertura parziale. Per stimare in modo verificabile la forza degli avversari servono le valutazioni che erano disponibili **prima di ciascun precedente**, insieme a campioni per ruolo e competizione. Gli estratti esaminati lasciano questo dato indisponibile nel report.
- Per il movimento servono aggiornamenti distinti sullo stesso contratto con lo stesso bookmaker e tutte le quote complementari. Il report riporta la variazione di probabilità fair, separata da quella dell’aggio. Mostra consenso, persistenza e inversione dove la serie li documenta. Per le nuove fotografie il journal può conservare anche la penultima osservazione completa ed eseguibile, quando esistono almeno tre aggiornamenti autentici del provider.
- La quota è verificata rispetto alla fotografia V7 e deve rispettare la finestra di freschezza già usata dal progetto. Il report espone separatamente probabilità V7, probabilità fair, soglia di pareggio `1/quota` e vantaggio stimato. Il limite prudente deriva dallo scenario di sensibilità V7. Per lo storico degli esiti si usa anche il limite inferiore di Wilson al 95%.

## Come si entra nella shortlist

1. La scelta deve avere una quota eseguibile, una partizione confrontabile e statistiche prematch verificabili. Il vantaggio deve superare la soglia anche nello scenario prudente V7.
2. Lo storico confronta contratti binari con quote fresche su una finestra di 28 giorni. Si richiedono almeno 50 gare per contratto e 25 nella fascia di quota, soglie riprese dalla calibrazione esistente. Il limite inferiore della frequenza storica deve superare la media delle soglie di pareggio della fascia.
3. Le candidate rimaste sono ordinate per vantaggio prudente e, in caso di parità, per numerosità storica. L’audit associa la partita a una sola scelta e registra le candidate oltre la terza.

La correzione sperimentale della probabilità usa il residuo storico del contratto, attenuato verso zero con il prior di 50. Il residuo di fascia è a sua volta attenuato verso il residuo generale del contratto. La stima viene conservata nell’audit come `shadow_probability`. I criteri di ammissione usano la probabilità V7 salvata. I movimenti aggiungono evidenza al report e la loro eventuale influenza sul modello richiede una prova separata.

## Verifica cronologica sui dati protetti Gold

| Fase | Dati con stime ed esiti confrontabili | Copertura |
|---|---:|---|
| Stima iniziale, 25–29 novembre | 3.745 contratti in 535 gare | 477 contratti con quota fresca, 110 gare. Questi formano lo storico per la correzione sperimentale |
| Validazione, 4–6 dicembre | 2.638 contratti in 380 gare | 451 fotografie valide per 434 partite. Esclusi 17 ID con più orari e i record privi di risultato o prezzo abbinabile. 366 contratti con quota fresca |
| Verifica successiva, 7–8 dicembre | 378 contratti in 54 gare | 79 risultati verificati. Escluse le partite già esaminate per nome o nelle schermate. 8 contratti con quota fresca |

Sette esiti dove disponibili per ciascuna gara, con deduplicazione per partita e contratto. Le stime sono quelle salvate prima del calcio d’inizio e i risultati servono a refertare il contratto. Ogni confronto usa le stesse righe. Le quote fresche si distinguono dalle quote idonee a ricostruire la probabilità fair all’epoca. Le fasce con campione sufficiente coprono 2.016 contratti su 2.638 in validazione e 287 su 378 nella verifica successiva.

| Modello | 4–6 dic. Brier | 4–6 dic. log loss | 7–8 dic. Brier | 7–8 dic. log loss |
|---|---:|---:|---:|---:|
| Mercato fair | 0,213523 | 0,616017 | 0,187778 | 0,556407 |
| Campo | 0,223193 | 0,640173 | 0,203339 | 0,595229 |
| V7 | 0,214030 | 0,617211 | 0,188291 | 0,558715 |
| Correzione attenuata per fascia | 0,215027 | 0,620787 | 0,185770 | 0,552341 |

La correzione dà risultati discordanti. L’intervallo al 95% della differenza Brier rispetto al V7 è da −0,000570 a +0,002553 in validazione e da −0,006206 a +0,001177 nella verifica successiva, con ricampionamento per partita. Nella verifica successiva il Brier sale da 0,218539 a 0,220717 per Over 1,5 PT e da 0,141235 a 0,144515 per GG PT. La correzione rimane sperimentale.

### Calibrazione per probabilità

Ogni cella indica **probabilità media / frequenza osservata (contratti)**, in percentuale. Le fasce si riferiscono alla probabilità del rispettivo modello.

| Fase e fascia | Mercato fair | V7 | Correzione attenuata |
|---|---:|---:|---:|
| 4–6 dic. · 0–20% | 15,71 / 17,47 (292) | 16,43 / 17,38 (351) | 13,97 / 18,49 (438) |
| 4–6 dic. · 20–40% | 28,66 / 28,92 (1.224) | 28,75 / 29,36 (1.165) | 28,55 / 28,88 (1.025) |
| 4–6 dic. · 40–60% | 50,26 / 47,34 (866) | 50,14 / 47,48 (872) | 51,31 / 48,65 (1.003) |
| 4–6 dic. · 60–80% | 65,74 / 62,35 (247) | 65,41 / 63,41 (246) | 65,77 / 64,60 (161) |
| 4–6 dic. · 80–100% | 82,31 / 88,89 (9) | 83,29 / 100,00 (4) | 84,68 / 72,73 (11) |
| 7–8 dic. · 0–20% | 15,56 / 7,14 (56) | 16,51 / 9,09 (66) | 13,37 / 12,00 (75) |
| 7–8 dic. · 20–40% | 28,24 / 23,64 (165) | 28,42 / 24,03 (154) | 28,30 / 24,46 (139) |
| 7–8 dic. · 40–60% | 50,08 / 53,66 (123) | 50,10 / 53,17 (126) | 51,25 / 51,45 (138) |
| 7–8 dic. · 60–80% | 65,77 / 78,12 (32) | 64,09 / 80,00 (30) | 66,76 / 84,00 (25) |
| 7–8 dic. · 80–100% | 80,74 / 100,00 (2) | 80,53 / 100,00 (2) | 86,52 / 100,00 (1) |

### Cosa aggiunge il movimento

La prova con due aggiornamenti distinti dello stesso operatore e quota fresca ha 33 contratti di 7 gare il 4 dicembre per la stima e 316 contratti di 60 gare il 5–6 dicembre per la verifica. Sulle stesse righe, aggiungere la variazione fair alla regressione fair + Campo porta il Brier da 0,263074 a 0,258512 e la log loss da 0,830258 a 0,810605. Il Brier delle stime già disponibili resta migliore, 0,192026 per V7, 0,194404 per il mercato fair e 0,197041 per Campo. L’estratto del 7–8 dicembre conserva le probabilità fair ma ha copertura insufficiente delle finestre complete per replicare questo confronto rigoroso.

Nell’analisi esplorativa del 4–6 dicembre, quando **sia Over 1,5 PT sia GG PT** guadagnavano almeno 0,5 punti di fair, si sono visti 12 Over e 6 GG su 26 gare. Solo tre di quelle gare avevano entrambe le quote fresche. Nelle altre 354 gare confrontabili gli Over sono stati 123 e i GG 74. Nella verifica successiva, tra le partite che non avevamo esaminato singolarmente, le due gare con rialzo congiunto hanno chiuso senza Over 1,5 PT. I due mercati sono correlati e condividono informazione.

| Partita | Over 1,5 PT · prima → ultima osservazione | GG PT · prima → ultima osservazione | Risultato PT |
|---|---|---|---|
| Viking–Feyenoord | Betano 2,02 → 1,95. Fair +1,56 punti | Bet365 3,00 → 2,75. Fair +2,54 punti | 2–1 |
| Villarreal–Sabah | Pinnacle 1,69 → 1,79. Fair −1,06 punti | Bet365 3,75 → 3,75. Fair invariato | 2–1 |
| Birmingham–Watford | Pinnacle 2,47 → 2,57. Fair −0,93 punti | Bet365 4,33 → 5,00. Fair −2,74 punti | 2–0 |

Tra le 8 gare di Championship esaminate si osserva 1 Over 1,5 PT e 0 GG PT. Ascoli–Juve Stabia e Benevento–Padova hanno entrambe chiuso il primo tempo sull’1–1. VVV–Waalwijk ha chiuso il primo tempo sullo 0–1 con l’Over 2,5 FT riuscito. In Millonarios–Deportivo Cali l’1 FT a 1,57 aveva V7 al 59,59%, fair al 59,41% e soglia effettiva al 63,69%. Questo divario è il caso concreto che il filtro sulla convenienza rende visibile.

### Esiti economici accessori e closing

Nel blocco 4–6 dicembre, un’unità per ciascuna delle 884 selezioni V7 con prezzo eseguibile nella fotografia avrebbe dato un rendimento simulato del −14,45%. L’intervallo per ricampionamento di 340 gare è da −23,73% a −4,91%. Il dato riguarda le selezioni storiche V7. Le fotografie contengono rilevazioni vicine alla chiusura, ma per quelle selezioni si hanno **zero** abbinamenti CLV con prezzo dello stesso operatore e contratto osservato dopo la pubblicazione e prima del calcio d’inizio. Il campione CLV resta vuoto.

## Esecuzione del report privato

Nella Gold si apre **Analisi storica sperimentale** sotto il selettore dei giorni. Ogni report usa il journal prematch sigillato della scansione e le sole fotografie presenti nella giornata Gold pubblicata. Il calendario carica il report dall’indice Gold autenticato già in uso. L’indice mostra proposte, campione e ragioni aggregate delle esclusioni. Il report JSON privato mantiene il dettaglio delle candidate e delle osservazioni PT.

Lo storico si legge dai checkpoint già verificati. La cache privata si rinnova quando cambiano la data italiana o le versioni degli archivi. Il rilascio usa il Fast senza nuove chiamate al provider e il deploy Pages già in uso. Il controllo finale apre il sito con una sessione di collaudo temporanea, verifica autenticazione, ora del report e numero di scelte, poi rimuove la sessione.

```bash
PYTHONPATH=src python src/v7_shortlist.py \
  --journal auditordata/prematch_2026-12-12.json \
  --history auditarchive \
  --date 2026-12-12 \
  --as-of 2026-12-12T12:00:00+01:00 \
  --format markdown
```

La data e il cutoff sono parametri del test. Si può ripetere `--journal` per leggere più fonti verificate e rilevare orari discordanti. Il formato JSON predefinito contiene hash del report, fotografie e esclusioni per ogni slot, coppie PT osservate, quote e campioni. Il comando legge il journal e lo storico esistenti senza richiedere quote al provider. La shortlist viene prodotta con i dati noti al cutoff e il test del weekend resta prospettico.

Nel collaudo con 9 fotografie prematch verificate del 6 dicembre, alle 14:00 ora italiana, entrambi i formati hanno restituito zero scelte. L’audit ha motivato 27 esclusioni e recuperato 10 osservazioni su Over 1,5 PT e GG PT. Due esecuzioni sugli stessi input hanno prodotto lo stesso JSON.
