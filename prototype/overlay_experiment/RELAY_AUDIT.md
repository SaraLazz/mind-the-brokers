# Verifica dei relay — 12 novembre 2026

## Cosa significano le oscillazioni del contatore

`Connected and ACKed` richiede welcome freschi e conferme recenti ricevute da
clientc, per la selezione corrente di ogni nodo e dei suoi relay a monte.
Non conta soltanto socket aperti o ricezione di welcome. Se gli ACK di un relay
scadono, tutti i percorsi che lo attraversano possono uscire dal conteggio,
anche quando i subscriber continuano a ricevere i welcome e non cambiano parent.
Le sole stampe aggregate non dimostrano una migrazione dei singoli client.

Le correzioni sotto derivano dall'ispezione dei sorgenti, da test che
riproducevano i difetti prima della correzione e da prove MQTT su loopback.
Non attribuiscono automaticamente una causa all'esecuzione sull'altro PC:
per quella diagnosi servono i suoi eventi e risultati.

## Difetti e correzioni

| Area | Difetto osservato | Correzione |
|---|---|---|
| Riconnessione MQTT | Paho può risultare non connesso mentre sta ancora chiudendo/aprendo una sessione. Impostare `connect_timeout` in quel momento generava un'eccezione fuori dal blocco di recupero; nella prova a 100 nodi sono terminati thread status di clientc. Inoltre `loop_running` poteva rimanere vero dopo la fine del thread di rete. | Chiudere e attendere il vecchio ciclo prima di riconfigurare/riconnettere; configurazione dentro il blocco che registra e recupera gli errori; avvio di un nuovo ciclo di rete. |
| Destinatari del relay | Quattro worker condivisi per cinque broker: quattro operazioni lente potevano impedire il rinnovo del quinto broker sano. | Default `--relay-workers 0`: un worker indipendente per ciascun broker scelto. Un limite positivo rimane una scelta esplicita che può introdurre attese. |
| Sessioni di pubblicazione | Welcome e ACK sullo stesso broker condividevano il lock della connessione fino al PUBACK. Un flusso lento bloccava l'altro. Anche ACK propri e dei discendenti potevano interferire. | Sessioni welcome separate dalle sessioni status; ogni worker status ha la propria sessione, compreso quello degli ACK propri. |
| Aggiornamento dei welcome | Il welcome veniva scelto prima di attendere la disponibilità del canale status; dopo l'attesa poteva esisterne uno più recente. | Rileggere l'ultimo welcome dopo l'attesa e validarlo di nuovo prima dell'invio effettivo, dopo l'eventuale riconnessione. Timestamp e sequenza restano quelli originari di clientc. |
| Retry del canale status | La pausa dopo un fallimento era pari al timeout di validità del publisher, quindi 60 secondi nel vecchio profilo. | Usare il ritardo di retry configurato, normalmente 10 secondi. |
| Code degli ACK | Il relay decifrava uno status e attendeva la sua pubblicazione prima di leggere il successivo. Nel carico a 100 nodi si accumulavano centinaia di messaggi, poi scartati perché scaduti. | Separare la ricezione/decifratura dall'invio, con quattro worker di inoltro. Per ciascun mittente mantenere solo il `CMD_ACK` più recente in attesa, oltre all'eventuale invio in corso. I risultati generici `status`/`SYNC_ACK` non vengono accorpati. |
| Errori dei job | Eccezioni nei job di inoltro potevano restare nei `Future` senza comparire nella diagnostica. | Registrare `relay_error` e `status_forward_error` per i job interessati. |
| Misura della convergenza | Un ACK della selezione precedente, arrivato in ritardo, poteva sostituire una conferma più recente nell'osservatore. | Ignorare aggiornamenti con istante di emissione precedente o uguale alla conferma già conservata. Il file degli ACK ricevuti resta completo. |
| Vecchio invio ancora in corso | Il fallimento tardivo di un ACK poteva far abbandonare un parent appena riconfermato, se broker e canale erano rimasti uguali. | Collegare anche il fallimento dell'invio all'identificativo della selezione: un errore della vecchia selezione non invalida quella nuova. |

La protezione contro pubblicazioni ormai scadute evita di pubblicare un vecchio
welcome dopo una lunga riconnessione: non rinnova artificialmente il timestamp.
Non garantisce il successo di un broker irraggiungibile o il recupero di ogni
singolo messaggio applicativo. I `CMD_ACK` sostituiti in coda sono aggiornamenti
periodici di presenza, contati come `status_coalesced`, non risultati generici.

## Perché alcuni nodi scelgono soltanto clientc

Non è emerso un criterio che dia precedenza al ruolo di clientc nella scelta
del subscriber. La discovery conferma il primo publisher valido incontrato
nell'ordine comune. Clientc è disponibile prima dei relay; un relay può
pubblicare welcome validi soltanto dopo aver trovato un percorso verso clientc.
Un parent ancora funzionante non viene rivalutato periodicamente.

Due test specifici verificano che:

- un relay già disponibile, su un candidato precedente, viene scelto anche
  quando clientc pubblica presso lo stesso broker;
- se il client ha già confermato clientc, l'arrivo successivo di un relay su un
  candidato precedente non causa un cambio di parent mentre clientc funziona.

Il secondo caso descrive la politica attuale. Le correzioni non introducono
preferenze per i relay, percorsi imposti, riscoperta periodica o annunci di
percorso. Non garantiscono un unico publisher per tutti i subscriber di un broker.

## Verifiche e limiti della prova locale

La suite del protocollo e delle misure comprende 58 test. I test offline usano
AES-GCM reale con KDF abbreviato solo nel processo dei test; le prove MQTT reali
e il codice consegnato mantengono le 100.000 iterazioni PBKDF2 originali.

Le prove a 100 clientb più clientc usano 10 listener Mosquitto su indirizzi di
loopback, 500 candidati, probabilità relay 0,5 e copertura 0,5. Sono verifiche del
prototipo sul PC di sviluppo: non 10 broker pubblici indipendenti. Non applicano
i limiti Docker di 4 GB/4 CPU del PC destinatario e non ne certificano la capacità.

Con welcome ogni 5 secondi sono stati osservati saturazione della CPU, ritardi
degli ACK e timeout della prova anche dopo le prime correzioni. Quindi le
correzioni dei bug non bastano a certificare quel profilo su questo hardware.
Il costo della cifratura originale resta parte dell'esperimento; non è stato ridotto.

Una successiva prova con welcome ogni 10 secondi e timeout 120 secondi ha
raggiunto 100/100 client validati, 28 diretti e 72 indiretti, in 87,55 secondi,
includendo una finestra stabile di 10 secondi. I relay estratti erano 41.
L'età degli ACK inoltrati aveva mediana 3,53 s e p95 4,65 s; i gap di inoltro
dei welcome avevano mediana 9,91 s e p95 10,68 s.
Il seed e la popolazione erano diversi dalle prove precedenti: questo non è un
confronto controllato che isoli il solo effetto della frequenza.

La verifica finale ha ripetuto il profilo 100/10/500 con 10/120 secondi e la
finestra stabile completa di 60 secondi. Ha raggiunto 100/100, con 28 diretti e
72 indiretti, in 183,88 secondi, inclusi avvio dei processi e stabilità. I relay
estratti erano 47. La copertura del 100% è stata osservata a 123,42 secondi;
non si sono poi perse validazioni durante la finestra richiesta. L'età degli
ACK inoltrati aveva mediana 4,90 s e p95 13,95 s; i gap di inoltro dei welcome
avevano mediana 9,84 s e p95 12,06 s. Sono stati puliti tutti i 241 topic
retained utilizzati da quella replica.

Questa è una singola replica locale con un nuovo seed, non una garanzia che
ogni replica pubblica raggiunga la stessa topologia o gli stessi tempi. Le
prove locali non vanno presentate come misure della campagna sui broker reali.

## Diagnostica da raccogliere sull'altro PC

- `pending` in console separa assenza di un percorso, ACK mancanti e welcome scaduti.
- `client-*.json` include coda degli status cifrati, mittenti con ACK in attesa e job attivi.
- `connection_errors.csv` riporta fase e scopo della sessione, se disponibile.
- `report.json` separa gap di ricezione dei welcome, gap di inoltro dei relay ed età degli ACK.
- `*.events.jsonl` include job occupati, coalescenza, scarti ed errori di inoltro.
- `resources.csv` permette di confrontare le oscillazioni con CPU, memoria e thread.

Conservare e trasferire l'intera cartella della replica. Per un paper, distinguere
errori di trasporto, scadenze dovute a ritardi, mancata validazione degli ACK e
scelte stabili del primo publisher disponibile; non attribuire tutte le oscillazioni
alla rete o a una disconnessione del subscriber.
