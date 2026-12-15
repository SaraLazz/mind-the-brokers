# Secondo esperimento: formazione autonoma dei percorsi MQTT

Questo pacchetto esegue **una sola replica** del prototipo aggiornato. Il pilot
predefinito usa **50 clientb + 1 clientc**, **20 broker estratti casualmente**,
**1.000 candidati per broker**, probabilità relay **0,20** e copertura relay
**50%**. Il numero di relay è casuale, circa 10: non viene imposto un conteggio
esatto. Ogni relay sceglie metà dei broker senza ripetizioni.

Client e relay prendono le decisioni locali usando solo i messaggi MQTT.
Condividono inizialmente seed e lista dei broker; non leggono lo stato o i file
metrici degli altri nodi. Il runner osserva snapshot e ACK per misurare e fermare
la prova. Nessun percorso viene suggerito ai partecipanti dall'osservatore.
La modalità diagnostica `known-topics` fornisce inoltre un elenco iniziale fisso
dei topic scelti dai publisher, come descritto sotto. Il default resta `full`.
Per isolare la propagazione dei welcome è disponibile `--traffic-mode publish-only`:
disattiva realmente status e relative connessioni, lasciando il default
bidirezionale nel prototipo. La guida e il comando per la prova da 100 client
sono in [PUBLISH_ONLY.md](PUBLISH_ONLY.md).

## Avvio su Windows con Docker Desktop

Estrarre il pacchetto completo e aprire PowerShell nella cartella che contiene
`run_experiment.py`, `clientb`, `clientc` e `overlay_experiment`.
Avviare Docker Desktop con container Linux, quindi:

```powershell
docker compose -f overlay_experiment/compose.yaml build
docker compose -f overlay_experiment/compose.yaml run --rm -T mqtt-overlay
```

Il secondo comando usa il pilot descritto sopra. Per renderne espliciti i parametri:

```powershell
docker compose -f overlay_experiment/compose.yaml run --rm -T mqtt-overlay --clients 50 --broker-limit 20 --relay-probability 0.2 --relay-broker-fraction 0.5 --topic-count 1000 --welcome-interval 5 --publisher-timeout 60 --discovery-wait 2 --mqtt-timeout 10 --connect-attempts 5 --retry-delay 10 --stable-seconds 60 --timeout 3600
```

## Prova veloce: 100 clientb, 10 broker e topic noti

La nuova opzione `--discovery-mode known-topics` genera l'intera finestra di
500 topic TGA per broker, ma visita soltanto i topic scelti da clientc e dai
relay, nell'ordine della finestra originale. Il ruolo di ogni clientb resta
una scelta indipendente con probabilità 0,50; ogni relay sceglie il 50% dei
broker. Si attendono circa 50 relay e 25 relay potenziali per broker, più clientc.
Il numero di topic distinti può essere inferiore al numero di publisher perché
più publisher possono scegliere lo stesso candidato.

Il pacchetto include `brokers_previously_passed.txt`: sono i 1.356 IP che avevano
superato tutte le prove della campagna `20261103T155923Z-e94841e5f6c04e2cab7b96aca72a83e7`.
Il file `.provenance.json` documenta origine e hash. Non attesta la disponibilità
odierna: il preflight registra separatamente la situazione attuale dei 10 estratti.
Per usare questo catalogo, da PowerShell nella cartella del progetto:

```powershell
$env:OVERLAY_BROKERS_FILE = (Resolve-Path '.\overlay_experiment\brokers_previously_passed.txt').Path
docker compose -f overlay_experiment/compose.yaml build
docker compose -f overlay_experiment/compose.yaml run --rm -T mqtt-overlay --discovery-mode known-topics --clients 100 --broker-limit 10 --relay-probability 0.5 --relay-broker-fraction 0.5 --topic-count 500 --relay-workers 0 --welcome-interval 10 --publisher-timeout 120 --stable-seconds 60 --timeout 3600
```

Per un elenco diverso, impostare `OVERLAY_BROKERS_FILE` al suo percorso.
Per la successiva prova completa, mantenere il profilo e usare `full`:

```powershell
docker compose -f overlay_experiment/compose.yaml run --rm -T mqtt-overlay --discovery-mode full --clients 100 --broker-limit 10 --relay-probability 0.5 --relay-broker-fraction 0.5 --topic-count 500 --relay-workers 0 --welcome-interval 10 --publisher-timeout 120 --stable-seconds 60 --timeout 3600
```

Il profilo aggiornato da 100 client usa esplicitamente welcome ogni 10 secondi
e timeout 120 secondi. Con la cifratura originale, il precedente profilo a
5 secondi ha saturato la CPU e accumulato ritardi nelle prove locali. Una prova
locale da 100 client ha invece mantenuto tutti i percorsi validi per 60 secondi
con i parametri aggiornati. Non è una certificazione di rete/capacità per il PC
remoto o per i broker pubblici. Il vecchio pilot predefinito da 50 client resta
a 5/60 secondi; i due valori sono parametri espliciti della campagna.
I difetti corretti, le misure e i limiti sono descritti in `RELAY_AUDIT.md`.

Ogni comando genera seed nuovi. Per ripetere intenzionalmente lo stesso campione
di broker si può passare lo stesso `--sample-seed NUMERO` in entrambe le prove;
il seed dei topic rimane comunque nuovo. Confrontare anche le differenze di ruolo,
collocazione dei publisher e condizioni di rete, non soltanto il tempo totale.

In `known-topics` ogni nodo prepara autonomamente le proprie scelte, poi attende
l'elenco iniziale. Il runner raccoglie soltanto questi piani e fissa una volta sola
gli indici dei candidati per broker. L'elenco include i relay ancora inattivi:
non contiene stato di connettività, parent o percorsi e non viene aggiornato in
base al successo delle connessioni. Gli indici sono ordinati e deduplicati, uguali
per tutti i nodi presso lo stesso broker. Un nodo non legge i file degli altri.
Questa conoscenza iniziale aggiuntiva è propria della prova diagnostica: la
modalità completa conserva la discovery senza tale elenco e senza questa attesa.

Conoscere un topic non conferma il publisher. Restano richiesti welcome cifrati,
freschi e aggiornati, canali status validi e ACK fino a clientc; restano timeout,
riconnessioni e connessione di discovery riusata. I relay pubblicano soltanto
dopo aver ricevuto welcome validi. La modalità non introduce preferenze per i
relay né rivalutazioni periodiche di un parent che continua a funzionare.

`known_topics_manifest.json` registra gli indici TGA (da zero) dell'elenco fisso.
`known_topics.csv` distingue publisher pianificati, topic distinti e candidati
inutilizzati saltati. `report.json` registra la modalità e il tempo di preparazione
dell'elenco dall'avvio dei processi. In `clients.csv`, `discovery_start_seconds`
e `first_valid_from_discovery_seconds` separano l'attesa iniziale dalla ricerca.
Il tempo di questa prova non è una misura del costo della discovery TGA completa.

Il container è limitato a **4 GB RAM, 4 CPU e 2.048 task/processi Linux**. Sono
limiti dichiarati per il pilot sul PC con 8 GB e 6 core, non una certificazione
che un profilo arbitrariamente più grande sia sostenibile. CPU, RAM, thread,
socket, quota CPU e indicatori OOM del container vengono registrati. La cartella
di lavoro veloce `/work` è una tmpfs limitata a 512 MB. Il filtro accanto al
Dockerfile include solo il codice necessario, escludendo risultati e ambienti
virtuali anche quando nel progetto sono presenti file molto grandi.

La somma RSS dei processi include più volte le librerie condivise: per il
consumo complessivo del container si usa anche `container_memory_bytes`.
`socket_descriptors` include i socket interni di risveglio di Paho e non equivale
al numero di connessioni MQTT. `active_clientb_mqtt_connections_observed`
stima invece le sessioni MQTT dei clientb dagli eventi CONNACK/disconnessione;
esclude clientc e risente del periodo degli snapshot.

L'elenco di ingresso è `clientb/dir/public_mqtt_brokers.txt`, montato in sola
lettura. Per usare un altro elenco senza modificare quello originale:

```powershell
$env:OVERLAY_BROKERS_FILE = (Resolve-Path '.\miei-broker.txt').Path
```

Le variabili `OVERLAY_BROKERS_FILE` e `OVERLAY_RESULTS_DIR` sono distinte dalle
variabili del primo benchmark, per evitare di usare accidentalmente i suoi dati.
Per vedere solo il piano e creare la configurazione senza collegarsi ai broker:

```powershell
docker compose -f overlay_experiment/compose.yaml run --rm -T mqtt-overlay --dry-run
```

Il limite predefinito è **3.600 secondi dopo le verifiche/preparazione**, inclusi
avvio dei processi e formazione dei percorsi. La fine può arrivare prima, quando
tutti i clientb hanno un percorso valido per 60 secondi consecutivi. Con 1.000
candidati e attesa di 2 secondi per topic vuoto, la discovery può richiedere
minuti: il precedente limite di 180 secondi non è più il riferimento.
Il programma stampa lo stato ogni cinque secondi. Ctrl+C richiede l'arresto,
il salvataggio dei risultati e la pulizia dei welcome dell'esperimento.

## Protocollo e parametri

- Il seed TGA è nuovo a ogni esecuzione; anche il seed del campione broker è
  casuale per default. Entrambi sono salvati in `config.json`. `--sample-seed`
  permette intenzionalmente di ripetere il campione, senza riutilizzare il seed
  TGA. Prima dell'avvio si verifica che i 1.000 candidati siano distinti per
  ciascun broker; nell'improbabile caso di collisione si estrae un nuovo seed.
- La derivazione TGA usa l'intero seed, l'IP/hostname del broker, la porta 1883
  e il canale. Un hash precede la riduzione a 64 bit del TGA originale. Il nome
  del topic contiene anche namespace della replica e del broker: i retained
  delle campagne precedenti non vengono riutilizzati.
- Tutti i subscriber usano lo stesso ordine dei candidati **presso lo stesso
  broker**. L'ordine dei broker è casuale per nodo e viene registrato. Scelta dei
  broker relay e posizione di pubblicazione restano decisioni locali.
- Durante la ricerca presso un broker si riusa la stessa connessione:
  SUBSCRIBE QoS 1, attesa SUBACK, verifica, UNSUBSCRIBE e attesa UNSUBACK prima
  del candidato seguente. Non si riconnette per ogni topic. L'apertura di una
  connessione dispone di cinque tentativi, distanziati di dieci secondi. Dopo
  una caduta riprende la discovery; esauriti i tentativi o fallita la
  cancellazione, si passa ad altri broker. Il timeout
  per apertura TCP e operazioni/ACK è configurabile con `--mqtt-timeout`.
- Gli errori in fase TCP, CONNACK, SUBACK, PUBACK e UNSUBACK sono registrati
  separatamente. In MQTT 3.1.1 un UNSUBACK con codici vuoti è accettato.
- Clientc tenta su **tutti i broker estratti**, non solo sui broker che hanno
  superato il preflight. `--exclude-unusable` abilita esplicitamente quel filtro.
  `--skip-preflight` omette i controlli preliminari. Se nessun broker supera un
  preflight eseguito, il runner salva il risultato e non avvia i nodi.
- Clientc pubblica welcome retained con sessione, sequenza e timestamp.
  Il periodo obiettivo è 5 secondi; il lavoro e i ritardi reali possono superarlo.
  La connessione di pubblicazione viene mantenuta fra aggiornamenti.
- Un candidato è confermato dopo due welcome freschi e distinti. Le copie e i
  replay non rinnovano il percorso. In assenza di welcome validi riparte la
  discovery. Il timeout predefinito del pilot è 60 secondi.
- I relay inoltrano solo welcome effettivamente ricevuti, conservando sessione,
  sequenza e istante originari del controller. Non annunciano elenchi di percorsi.
  In modalità bidirezionale, prima di pubblicare rendono pronto il proprio
  canale status. L'inoltro usa
  per default un worker indipendente per ogni broker scelto (`--relay-workers 0`),
  quindi cinque nel profilo da dieci broker e copertura del 50%. Un invio in corso
  verso lo stesso broker non viene duplicato. Un valore positivo impone invece
  un limite condiviso: se tutti i worker restano bloccati, anche gli altri
  destinatari attendono. Il modo automatico aumenta i thread: resta necessario
  controllare risorse e scala, soprattutto con elenchi di broker molto grandi.
  Dopo l'attesa del canale status si usa il welcome più recente ricevuto e si
  ricontrolla la validità prima della pubblicazione effettiva. Il retry del
  canale status usa `--retry-delay`, non l'intero timeout di validità del publisher.
- In modalità bidirezionale gli ACK, non retained e cifrati, tornano verso clientc attraverso i relay.
  Il controller registra il mittente originale. Il grafo completo è ricostruito
  soltanto dall'osservatore per la misura, non fornito ai nodi per la discovery.
  Ricezione/decifratura e invio degli ACK dei discendenti sono separati. Quattro
  worker per relay inoltrano le conferme, mantenendo al massimo l'ultimo
  `CMD_ACK` in attesa per ciascun mittente, oltre all'eventuale invio già in corso.
  Gli aggiornamenti superati sono contati come `status_coalesced`; i risultati
  generici `status`/`SYNC_ACK` conservano il loro flusso individuale. I worker status
  hanno sessioni MQTT distinte da quelle dei welcome e dagli altri worker, così
  un PUBACK lento non blocca tutti gli altri flussi. Questo comporta connessioni
  aggiuntive. Un vecchio ACK arrivato in ritardo non sostituisce una prova più recente.
- I payload restano cifrati con AES-256-GCM e PBKDF2 originali, senza ridurre il
  numero di iterazioni nel pilot. Il costo crittografico è incluso nella prova.

La modalità bidirezionale si ferma con successo quando **tutti i clientb** hanno contemporaneamente
una catena senza cicli che termina in clientc, welcome freschi e almeno due ACK
validi ricevuti dal controller per la selezione corrente, per tutta la finestra
stabile. `--require-relay` aggiunge la richiesta di almeno un percorso indiretto.
La quota diretta/indiretta è sempre registrata: una prova tutta diretta non
costituisce una dimostrazione di relaying. La stabilità richiesta riguarda la
continuità dei percorsi validi, non l'immutabilità dei parent.
Ogni nuova selezione ha un identificativo diverso: ACK di una selezione
precedente non la confermano. Anche una perdita di percorso registrata fra due
snapshot fa ripartire il conteggio della stabilità.

## Risultati da trasferire per l'analisi

I risultati sono nella cartella:

```text
overlay_experiment/results/<run-id>/
```

Inviare **l'intera directory della replica**, non soltanto il riepilogo:

| File | Contenuto |
|---|---|
| `report.json` | Esito, grafo finale, ACK, metriche aggregate e pulizia |
| `config.json` | Seed, campione, parametri, validazione TGA, versioni e hash dei sorgenti |
| `timeline.csv` | Client collegati e ACKati, diretti/indiretti, relay e profondità nel tempo |
| `clients.csv` | Tempi al primo percorso valido/stabile e costo discovery per client |
| `brokers.csv` | Topic e publisher osservati, contatori per broker |
| `topic_discards.csv` | Scarti per client/broker/motivo |
| `publisher_discards.csv` | Publisher distinti osservati e scartati, con motivi e conteggi |
| `connection_errors.csv` | Errori di trasporto con fase e tentativo |
| `resources.csv` | RSS, CPU, thread, socket e indicatori del container nel tempo |
| `*.events.jsonl` | Eventi temporizzati per ricalcolare costi e diagnosticare i ritardi |
| `controller-acks.jsonl` | Solo modalità bidirezionale: ACK applicativi effettivamente validati da clientc |
| `broker_checks.json` | Risultati del preflight, separati dalla convergenza |
| `known_topics_manifest.json`, `known_topics.csv` | Solo modalità diagnostica: elenco fisso e densità pianificata |
| `*.log`, `client-*.json` | Diagnostica e snapshot |

`Connected and ACKed` conta percorsi bidirezionali validati, non soltanto socket
aperti o ricezione di welcome. Il riepilogo `pending` distingue `not_connected`,
`waiting_for_controller_acks`, welcome scaduti e gli altri motivi di esclusione.
Un calo dei percorsi indiretti non prova da solo che i client abbiano cambiato
publisher: può dipendere dagli ACK del client o di un relay a monte.
Gli snapshot includono profondità della coda status cifrata, mittenti con ACK in
attesa e job attivi. I nuovi riepiloghi separano gap di ricezione dei welcome,
gap di inoltro dei relay ed età degli ACK inoltrati. `connection_errors.csv`
include anche lo scopo della sessione quando disponibile.
La modalità `publish-only` mostra invece `Connected by welcomes` e verifica il
rinnovo dei messaggi nella finestra stabile; il suo esito non certifica il ritorno
degli status. La modalità e l'ambito di validazione sono espliciti nei risultati.

I file vengono prodotti nella directory veloce e copiati sul PC ogni 30 secondi,
poi integralmente al termine, prima e dopo la pulizia. Un arresto forzato può
perdere l'ultima parte non copiata. Il codice di uscita 0 indica convergenza;
2 indica timeout, uscita di un processo o assenza di broker utilizzabili.
La copia esclude i file `.tmp`: sono scritture ancora in corso, rinominate
atomicamente nei corrispondenti `.json`. Copiarli poteva interrompere la prova
se un client completava la rinomina durante il salvataggio. Gli errori
inaspettati del runner sono registrati come `runner_error`, con tipo e messaggio,
e producono un'uscita con errore anziché essere classificati come timeout.

`first_valid_seconds` è misurato dall'avvio della fase dei processi; la colonna
`first_valid_from_ready_seconds` sottrae la preparazione locale del client.
La validazione riguarda l'andata in `publish-only` e anche le conferme di ritorno
in `bidirectional`; la modalità va mantenuta esplicita nei confronti dei risultati.
`first_stable_window_start_seconds` è l'inizio della prima finestra risultata
stabile; `first_stable_confirmed_seconds` è quando l'osservatore ha raccolto
l'intera finestra. Gli snapshot hanno periodo di un secondo e l'osservatore
campiona ogni mezzo secondo: i tempi non sono misure sub-millisecondo.
Campionamento, validazione TGA, preflight e pulizia hanno fasi separate.

Un tempo vuoto indica che non si è osservato l'evento entro la fine della prova:
non viene trasformato in un falso successo al timeout. Gli scarti di topic vuoti
sono distinti dagli errori di connessione e dai publisher osservati ma rifiutati.
`*_before_first_valid` conta soltanto gli eventi prima della prima validazione
secondo la modalità dichiarata; per un client mai connesso conta tutta la finestra.
Le metriche aggregate escludono gli eventi di arresto e la pulizia. I contatori
applicativi distinguono pubblicazioni tentate, confermate e ricezioni; non sono
una cattura di tutti i pacchetti TCP/MQTT scambiati dal broker.

Il numero di publisher scartati riguarda solo identità effettivamente osservate:
più publisher possono condividere lo stesso topic retained. La mancata ricezione
non dimostra da sola che un publisher non esista o che il broker sia guasto.

## Prima di aumentare la scala

Analizzare esito del pilot, tempi, gap dei welcome, errori, picchi di memoria,
CPU e socket. Il runner conserva ancora processi separati per nodo e thread
MQTT per connessione: non certifica 1.000 clientb su 1.000 broker con il 50% di
copertura relay. Quel profilo può richiedere circa 100.000 coppie relay/broker
e fino a circa 200.000 sessioni per quei canali. I parametri possono essere
modificati da CLI, ma il loro aumento va deciso sui risultati misurati.

Questa versione non avvia automaticamente 30 repliche. Ogni nuovo comando di
esecuzione genera una replica indipendente con seed nuovi. Dopo la calibrazione
si potrà fissare un profilo e raccogliere 30 repliche senza scartare i timeout.
