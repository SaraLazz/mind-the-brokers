# Esperimento MQTT

Il prototipo aggiornato e il pilot del **secondo esperimento** sono descritti in
[overlay_experiment/README.md](overlay_experiment/README.md). Su Windows si usa
il Docker dedicato: 50 clientb più clientc, 20 broker casuali, 1.000 candidati
per broker, probabilità relay 20% e copertura relay 50%. La discovery riusa la
connessione presso un broker, con SUBACK/UNSUBACK verificati; i nomi dei topic
includono la derivazione dall'intero seed e dall'IP. Tutti i partecipanti devono
essere aggiornati insieme. Le misure e i limiti Docker del pilot sono documentati
nella guida; questa configurazione non certifica la fattibilità di 1.000 nodi.

Il coordinatore `clientc` pubblica welcome retained. Ogni `clientb` cerca un
publisher sui topic generati dal seed comune; può essere un client semplice
oppure un relay, con probabilità configurabile indipendente dall'ID.
I relay inoltrano welcome e riportano verso il coordinatore gli status downstream.

## Avvio (Bash / WSL, Python 3.10+)

Dalla cartella principale:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Configurare i broker nei file `clientb/dir/public_mqtt_brokers.txt` e
`clientc/dir/public_mqtt_brokers.txt`. Il formato è un hostname/IP per riga;
si usa MQTT sulla porta 1883. Nessun broker viene avviato dal progetto.

In terminali separati, dalla cartella principale e con l'ambiente attivato:

```bash
# Coordinatore
cd clientc
python main.py --seed esperimento-1
```

```bash
# Un nodo: 30% di probabilità di essere relay
cd clientb
python main.py --instance 1 --relay-probability 0.3 --seed esperimento-1
```

Oppure più nodi, dalla cartella `clientb`:

```bash
bash run_clientb.sh 10 --relay-probability 0.3 --seed esperimento-1
```

Usare `--relay-probability 0` per un client semplice e `1` per un relay certo.
L'ID non determina più il ruolo. Senza l'opzione, la probabilità è `0.5`.
Interrompere i processi con Ctrl-C.

**Usare lo stesso seed per tutti i partecipanti.** Senza `--seed` rimane la
raccolta originale da CoinGecko, dipendente anche dall'ora locale: avvii in ore
diverse possono produrre seed differenti. I processi già avviati non ruotano il seed.

## Discovery e mantenimento

Le costanti comuni sono in `mqtt_protocol.py`:

- `WELCOME_INTERVAL = 5`: intervallo tra le pubblicazioni del coordinatore,
  oltre al tempo necessario alla pubblicazione.
- `PUBLISHER_TIMEOUT = 20`: età massima del welcome, in secondi.
- `DISCOVERY_WAIT = 2`: attesa iniziale su un topic senza messaggi.
- `CLOCK_TOLERANCE = 2`: tolleranza per timestamp leggermente nel futuro.

Il timeout deve superare l'intervallo e i ritardi di pubblicazione e inoltro.
Gli orologi delle macchine devono essere allineati.

Presso ciascun broker i subscriber visitano gli stessi candidati nell'ordine
TGA, senza shuffle locale dei topic. L'ordine dei broker può essere diverso.
Un welcome scaduto viene scartato. Un welcome fresco identifica un candidato:
serve un secondo welcome nuovo dello stesso publisher per confermarlo.
In seguito, l'assenza di welcome nuovi e freschi fa ripartire la discovery.
I duplicati non rinnovano la validità del percorso.

Il relay non pubblica welcome iniziali autonomi: inoltra solo nuovi welcome
ricevuti dopo la conferma dell'upstream. Conserva `issued_at`, `date`,
`controller_session` e `sequence` del coordinatore; aggiorna `publisher_id` e
`status_base_string` per annunciare il proprio canale di risposta. Non annuncia
elenchi di percorsi. Eventuali cicli temporanei non possono rinnovare da soli
la data del welcome e scadono in assenza di nuovi messaggi del coordinatore.
L'inoltro avviene in un thread separato dal monitoraggio dell'upstream: una
coda di un solo elemento conserva il welcome più recente, evitando che un
broker downstream lento blocchi il controllo del publisher selezionato.
Anche gli ACK propri usano una coda di un solo elemento e un thread separato:
un invio lento non interrompe la ricezione e il controllo dei welcome. Se la
pubblicazione sul canale di risposta fallisce, il nodo riprende la discovery.
Il timeout delle singole operazioni MQTT dei clientb è configurabile; il pilot usa 10 secondi.
Le connessioni di pubblicazione dei clientb sono riutilizzate per broker e
chiuse all'arresto: evitare una riconnessione per messaggio permette ai relay
di aggiornare i retained entro il timeout anche su più broker. Durante
l'inoltro si usa sempre il welcome più recente effettivamente ricevuto.

Più publisher possono condividere un topic: `publisher_id` distingue i mittenti.
Ogni publisher usa un canale status distinto, descritto da `status_base_string`,
e attende SUBACK prima di annunciarlo. Client e relay inviano un proprio
`CMD_ACK` alla conferma e agli aggiornamenti successivi. Gli status sono
**non retained**, sono distinti dai welcome e non confermano la discovery.
Il publisher registra i subscriber che lo hanno scelto; i relay inoltrano gli
status verso monte preservando il mittente originario. Il coordinatore riceve
anche gli ACK dei client raggiunti indirettamente.

Generazione dei topic e cifratura AES-GCM/PBKDF2 rimangono quelle originali.
Il nuovo formato dei welcome richiede di aggiornare insieme tutti i processi.
La convergenza richiede broker accessibili, aggiornamenti entro timeout e un
percorso disponibile: non è una garanzia in presenza di partizioni di rete.

## Verifica offline

Dalla cartella principale:

```bash
python3 -m unittest discover -s tests -v
```

I test usano un broker in memoria con cifratura reale e tempi ridotti. Coprono
conferma dopo due welcome, scadenza, duplicati, ordine dei candidati, probabilità
del ruolo, sottoscrizione status prima dell'annuncio, comunicazione diretta e
attraverso due relay, perdita di un relay, riavvio del coordinatore e publisher
sullo stesso topic. Non sostituiscono una verifica del trasporto con broker reali.

## Esperimento con arresto automatico

Dalla cartella principale, con le dipendenze installate:

```bash
python run_experiment.py --clients 50 --broker-limit 20 --topic-count 1000 --relay-probability 0.2 --relay-broker-fraction 0.5 --publisher-timeout 60 --stable-seconds 60 --timeout 3600
```

Il runner campiona 20 indirizzi dall'elenco senza modificarlo (campionamento
riproducibile con `--sample-seed`, casuale e salvato per default). Prima verifica i broker con al
massimo quattro prove simultanee: connessione, sottoscrizione, pubblicazione,
ricezione retained da un nuovo subscriber e sostituzione del retained.
Usa un nuovo topic dedicato per ogni prova e lo elimina alla fine.
La lista completa del campione viene mantenuta e clientc tenta su tutti i broker.
`--exclude-unusable` abilita esplicitamente il filtro dei soli broker verificati;
se nessuno passa il preflight, non vengono avviati i client.

Avvia un coordinatore e 50 processi clientb con seed condiviso nuovo per ogni
esperimento. Il ruolo resta estratto con probabilità indipendente configurabile
tramite `--relay-probability` (default 0.2). Le liste complete da 10.000 broker
non vengono caricate dai processi dell'esperimento.

Il successo richiede, per tutti i clientb contemporaneamente:

- Snapshot recenti e welcome non scaduti dopo la conferma del publisher.
- Una catena di publisher che termina in clientc, senza cicli e con ogni nodo
  intermedio effettivamente relay della stessa sessione.
- Almeno due ACK relativi a welcome distinti ricevuti e validati da clientc,
  con un ACK recente che corrisponde al publisher selezionato.
- Mantenimento di queste condizioni per 60 secondi consecutivi nel pilot.

Il runner distingue collegamenti diretti e indiretti: una prova in cui tutti
scelgono clientc non dimostra l'uso dei relay. Per richiedere anche almeno un
percorso indiretto, aggiungere `--require-relay`. `--controller-brokers 1` limita
clientc a un solo broker verificato, lasciando agli altri nodi l'intero campione;
può facilitare l'osservazione dei relay senza modificare il protocollo.
In questo caso il coordinatore usa il broker con la verifica più rapida.

Il timeout del pilot di 3.600 secondi riguarda avvio e convergenza, dopo le verifiche dei
broker. Alla convergenza, al timeout, all'uscita inattesa di un processo o con
Ctrl-C il runner ferma tutti i processi. Tenta poi di eliminare i soli retained
welcome dell'esperimento e registra eventuali errori di pulizia.

Ogni esecuzione salva in `experiment_runs/<identificativo>/`:

- `broker_checks.json`: broker compatibili e fase degli eventuali fallimenti.
- `report.json`: esito, percorsi, ACK ricevuti, nodi mancanti e pulizia finale.
- `controller-acks.jsonl`, snapshot e log separati per ciascun processo.
- `config.json` e liste del campione per ricostruire la prova.

Durante la prova snapshot e log sono scritti su disco locale sotto
`/tmp/mqtt-experiment-runs/` e copiati nella cartella dei risultati dopo
l'arresto e la pulizia. Questo evita che la sincronizzazione di OneDrive o
la lentezza del filesystem montato falsino il monitoraggio con molti processi.
La directory di lavoro si può impostare con `--runtime-root`.

Il codice di uscita è 0 soltanto per la convergenza, 2 per una prova non riuscita.
`--dry-run` prepara il campione senza aprire connessioni. La prova riguarda
soltanto il campione selezionato: non certifica tutti gli indirizzi dell'elenco
né la disponibilità futura dei broker.
