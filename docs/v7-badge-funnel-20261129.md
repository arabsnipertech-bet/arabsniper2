# Diagnosi delle promozioni individuali V7

Le promozioni gia operano sulle singole proposte. La partita e il suo contatore
assumono il massimo livello fra le proposte selezionate, senza richiedere che
tutti i tre slot siano GOLD/PLATINUM.

Questa modifica aggiunge soltanto misure alle diagnostiche private esistenti:
livelli dei singoli slot, motivi GOLD e PLATINUM, motivi di esclusione unici,
valore centrale/prudente, stato della quota e due controlli distinti sul tempo.
Una quota conservata puo essere ancora utilizzabile nella finestra prematch,
ma non rispettare il controllo premium piu breve: un'ora nelle ultime tre ore
prima del kickoff, sei ore altrimenti. I timestamp non vengono aggiornati.

I motivi GOLD sono quelli salvati nella fotografia; per i mercati estesi si
usa l'audit di promozione della proposta selezionata. I controlli di flusso
PLATINUM sono descritti al tempo della stessa fotografia. Il tempo premium
e verificato anche al momento della diagnosi, senza applicare promozioni.

La diagnosi rifiuta sigilli non validi e non associa a una vecchia previsione
una sorgente con nuovi timestamp. I conteggi dei motivi si sovrappongono;
`gold_only_rejection` separa i casi con un solo motivo di esclusione.

Il workflow di diagnosi esistente usa `--saved-badges-only`: sole GET dei cinque
feed e dei loro chunk verificati, nessun ricalcolo del modello, nessuna chiamata
al provider, nessuna scrittura R2 e nessuna modifica alle scelte. Non vengono
esportate identita delle partite, quote o probabilita future.

Probabilita, lambda, peso 0,80, limiti di ingresso e motore restano invariati.
Le soglie non vengono allentate sulla base di vincite osservate a posteriori.

`cache_gate_counterfactual` e una simulazione separata: conta i contratti gia
scelti che passerebbero i controlli numerici GOLD rimuovendo soltanto il veto
cache, con prezzo identico e ancora entro la finestra premium. Mantiene anche
la soglia prudente prevista per i mercati estesi, i limiti dello slot e la
compatibilita con le selezioni confermate. Il flag Studio viene contato,
non modificato; nessun contratto viene promosso dalla diagnostica.
