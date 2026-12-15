# Esperimento dei welcome senza status applicativi

L'opzione `--traffic-mode publish-only` isola la propagazione clientc → clientb,
direttamente o attraverso relay. Il default del prototipo resta
`--traffic-mode bidirectional`, con status e ACK applicativi attivi.

## Avvio su Windows con Docker

Estrarre il pacchetto completo e aprire PowerShell nella cartella contenente
`run_experiment.py`, `clientb`, `clientc` e `overlay_experiment`.
Per riutilizzare l'insieme dei dieci broker della replica analizzata:

```powershell
$env:OVERLAY_BROKERS_FILE = (Resolve-Path '.\overlay_experiment\brokers_20261112T055708Z.txt').Path
docker compose -f overlay_experiment/compose.yaml build
docker compose -f overlay_experiment/compose.yaml run --rm -T mqtt-overlay --traffic-mode publish-only --discovery-mode known-topics --clients 100 --broker-limit 10 --relay-probability 0.5 --relay-broker-fraction 0.5 --topic-count 500 --relay-workers 0 --welcome-interval 10 --publisher-timeout 120 --stable-seconds 60 --timeout 3600
```

Il file conserva soltanto gli IP di quella replica, non il seed o i vecchi topic.
La sua provenienza è nel file `.provenance.json`. Non certifica la disponibilità
attuale: il preflight rimane attivo e gli errori vengono registrati. Nuovi seed
TGA, ruoli e scelte autonome vengono generati a ogni esecuzione. Sono gli stessi
dieci indirizzi, ma la topologia non viene imposta o riprodotta artificialmente.

Per estrarre invece dieci broker dal catalogo dei precedenti successi:

```powershell
$env:OVERLAY_BROKERS_FILE = (Resolve-Path '.\overlay_experiment\brokers_previously_passed.txt').Path
```

Per la prova con tutta la discovery TGA, mantenere il comando e sostituire
`--discovery-mode known-topics` con `--discovery-mode full`.
La scelta del traffico è indipendente dalla scelta della discovery.

## Cosa viene disattivato

- Clientc non apre sottoscrizioni status e non attende il relativo SUBACK prima
  di pubblicare i welcome.
- I relay non aprono i propri listener status; non avviano i worker che ricevono
  e inoltrano gli ACK applicativi.
- I clientb non generano `CMD_ACK`, non aprono connessioni per inviarli e non
  attendono conferme di ritorno per la misura dell'esperimento.
- Le funzioni status restano nel prototipo e si riattivano scegliendo
  `--traffic-mode bidirectional`.

Restano i normali pacchetti del protocollo MQTT: CONNACK, SUBACK, UNSUBACK,
PUBACK dei publish QoS 1, keepalive e riconnessioni. Sono distinti dagli status
applicativi esclusi dalla prova. Anche il preflight usa normali prove di capacità.
Il formato cifrato del welcome conserva il campo del canale di risposta per
compatibilità, ma il canale non viene aperto o utilizzato in `publish-only`.

Ruoli probabilistici, scelte dei publisher, cifratura originale, ordine TGA,
connessione riusata, freschezza e recupero per inattività restano operativi.
Ogni relay inoltra soltanto welcome ricevuti da monte, con sessione, sequenza
e timestamp originari di clientc; non rinnova artificialmente vecchi messaggi.

## Criterio di successo

L'osservatore richiede contemporaneamente:

1. Tutti i clientb hanno confermato il publisher attraverso welcome nuovi e
   distinti, con un messaggio ancora fresco e snapshot recenti.
2. Il grafo dei parent termina in clientc, non contiene cicli e usa soltanto
   relay con sessioni coerenti come nodi intermedi.
3. Queste condizioni restano valide per 60 secondi consecutivi, rilevando anche
   le perdite registrate fra due snapshot.
4. Ogni client ha almeno due ricevimenti di welcome con sequenze distinte nella
   finestra finale di 60 secondi, riferiti alla selezione e sessione correnti.

Un retained isolato o ripetuto senza avanzamento di sequenza non basta. Il
controllo richiede aggiornamenti effettivamente ricevuti; non impone però la
consegna senza perdite di ogni singola pubblicazione o un gap esattamente pari
al periodo richiesto. I gap reali vengono misurati e salvati.

Il programma osserva gli snapshot locali soltanto per misurare la prova. I
partecipanti non ricevono suggerimenti sul parent e non leggono lo stato degli
altri nodi. La modalità `known-topics` conserva il suo elenco iniziale fisso,
senza informazioni di connettività o percorsi.

La console mostra `Connected by welcomes`, non `Connected and ACKed`.
`new_updates=N/100` indica quanti dei percorsi attualmente validi hanno i due
ricevimenti recenti richiesti; `waiting_for_welcome_updates` segnala quelli che
devono ancora completarli. Il timer `stable` misura la continuità del grafo
valido e l'arresto richiede anche il controllo degli aggiornamenti.

## Interpretazione dei risultati

`config.json` e `report.json` dichiarano `traffic_mode=publish-only`,
`validation_scope=clientc_to_clients` e `status_messages_enabled=false`.
`timeline.csv` include `recently_updated`; gli snapshot conservano le ultime due
ricezioni con timestamp, sequenza, sessione e identificativo della selezione.
`controller-acks.jsonl` non viene prodotto. I contatori applicativi di ACK devono
restare a zero, mentre `publish_ack` MQTT può essere presente.

I risultati restano in `overlay_experiment/results/<run-id>/`. Conservare
l'intera cartella. La convergenza dimostra percorsi e aggiornamenti nella
direzione clientc → clientb nelle condizioni della prova; non certifica il
ritorno degli status o la scalabilità della modalità bidirezionale.

I periodi di preparazione, la disponibilità dei broker, i ruoli estratti e i
seed restano documentati: confrontare repliche con topologie diverse non isola
automaticamente l'effetto di un solo parametro.

## Verifica locale

La suite offline copre entrambe le modalità, inclusi retained singoli, replay,
cicli, recupero dai relay e scadenza di una catena a più hop senza clientc.
Una prova MQTT reale su dieci listener locali con 100 clientb, 500 candidati,
welcome a 10 s e timeout 120 s ha raggiunto 100/100, 41 diretti e 59 indiretti,
mantenendo 60 s di stabilità e i due aggiornamenti recenti per ciascun nodo.
Tempo osservato: 112,70 s; relay estratti: 56. Sono state verificate assenza di
ACK applicativi e listener status di clientc, e pulizia di tutti i 283 retained.
Anche una prova `publish-only/full` e una regressione `bidirectional/full` sono
convergete. Cifratura e 100.000 iterazioni PBKDF2 sono rimaste attive.

Sono test su loopback, fuori dalle quote Docker 4 CPU/4 GB del PC remoto:
non sono misure sui broker pubblici o una certificazione della sua capacità.
