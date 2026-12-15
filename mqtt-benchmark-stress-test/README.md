# Stress test MQTT: pacchetto essenziale

Questa cartella contiene solo il necessario per eseguire il primo esperimento
e verificare in seguito la permanenza dei retained. I sorgenti Python, i file
Docker e la lista dei 10.000 broker sono copie invariate del progetto originale.
Il prototipo clientc/relay, i risultati precedenti, i test e gli ambienti virtuali
sono esclusi. La cartella `clientb` contiene solo il TGA e la lista dei broker.

## Contenuto

```text
mqtt-benchmark-stress-test/
  README.md
  .dockerignore
  broker_benchmark/
    *.py
    requirements.txt
    Dockerfile
    Dockerfile.dockerignore
    compose.yaml
    results/                       # inizialmente vuota
  clientb/
    tga_generator.py
    dir/public_mqtt_brokers.txt     # 10.000 indirizzi
```

Trasferire tutta questa cartella sull'altro PC, conservando la struttura e anche
il file `.dockerignore`. Su Windows serve Docker Desktop avviato con container
Linux e Docker Compose v2; non serve installare Python sul PC. La prima build
scarica l'immagine Python e la dipendenza `paho-mqtt`.

## Avvio in PowerShell

Aprire PowerShell nella cartella che contiene questo README. I comandi seguenti
usano la lista e la cartella risultati incluse, anche se il terminale aveva gia
variabili del vecchio progetto. Se si vogliono usare percorsi esterni, impostare
invece queste due variabili ai propri percorsi assoluti.

```powershell
$env:MQTT_BROKERS_FILE = (Resolve-Path ".\clientb\dir\public_mqtt_brokers.txt").Path
New-Item -ItemType Directory -Path ".\broker_benchmark\results" -Force | Out-Null
$env:MQTT_RESULTS_DIR = (Resolve-Path ".\broker_benchmark\results").Path
docker compose -f broker_benchmark/compose.yaml build
if ($LASTEXITCODE -ne 0) { throw "Build fallita." }
```

Verificare il piano senza aprire connessioni ai broker:

```powershell
docker compose -f broker_benchmark/compose.yaml run --rm -T mqtt-benchmark --brokers-file /brokers/brokers.txt --broker-limit 20 --broker-workers 1 --publishers 100 --cycles 100 --subscriber-workers 1 --connection-threads 256 --timeout 10 --connection-failure-limit 10 --keep-retained --output /results --runtime-root /results --dry-run
```

Prova sui primi 20 broker, un broker alla volta:

```powershell
docker compose -f broker_benchmark/compose.yaml run --rm -T mqtt-benchmark --brokers-file /brokers/brokers.txt --broker-limit 20 --broker-workers 1 --publishers 100 --cycles 100 --subscriber-workers 1 --subscriber-connect-attempts 5 --subscriber-retry-delay 10 --connection-threads 256 --timeout 10 --connection-failure-limit 10 --keep-retained --output /results --runtime-root /results
```

Campagna completa, con lo stesso carico e parallelismo della campagna finale
del 5 novembre 2026: 50 broker alla volta, 100 publisher e 100 cicli per broker,
un subscriber A persistente, pool di apertura connessioni da 256 thread.

```powershell
docker compose -f broker_benchmark/compose.yaml run --rm -T mqtt-benchmark --brokers-file /brokers/brokers.txt --all-brokers --broker-workers 50 --publishers 100 --cycles 100 --subscriber-workers 1 --subscriber-connect-attempts 5 --subscriber-retry-delay 10 --connection-threads 256 --timeout 10 --connection-failure-limit 10 --keep-retained --output /results --runtime-root /results
```

Non eseguire questi due esperimenti contemporaneamente. `--broker-workers`
controlla quanti broker vengono provati insieme; `--connection-threads` limita
i thread per aprire le connessioni, non il totale delle connessioni aperte.
Il limite di lavoro per broker resta 900 secondi. Il codice di uscita 2 indica
che almeno un broker non ha superato tutte le prove; i risultati sono salvati.

## Cosa viene provato

- A: 100 topic distinti, SUBACK, ricezione verificata di un messaggio non
  retained e UNSUBACK. Lo stesso subscriber riusa la connessione; dopo una
  perdita dispone di 5 tentativi di riconnessione, con pausa di 10 secondi.
- B: altri 100 topic distinti, un retained per publisher. Un subscriber
  separato si collega dopo le pubblicazioni e verifica payload e flag retained.
- MQTT 3.1.1, QoS 1, TCP senza TLS, timeout di rete di 10 secondi. Ogni nuova
  campagna genera seed e namespace nuovi. `--keep-retained` conserva i messaggi
  B per una lettura successiva; non li aggiorna periodicamente.

## Risultati, durata, controllo successivo e ripresa

I risultati vengono salvati in `broker_benchmark/results/<RUN>/`. La durata
totale e in `summary.json`, campo `elapsed_seconds`, ed e stampata alla fine.
Conservare tutta la directory della campagna, inclusi i file per broker.

Sostituire `NOME_CARTELLA_RUN` con il nome effettivo della campagna da verificare:

```powershell
docker compose -f broker_benchmark/compose.yaml run --rm -T mqtt-benchmark --check-retained /results/NOME_CARTELLA_RUN/retained_manifest.json --all-brokers --broker-workers 50 --connection-threads 256 --timeout 10 --output /results --runtime-root /results
```

Questo controllo legge i messaggi originali senza ripubblicarli. Per cancellarli
dopo la verifica aggiungere `--delete-retained` allo stesso comando; vengono
interessati soltanto i topic registrati nel manifest.

Per riprendere una campagna interrotta, dopo aver fermato il processo precedente:

```powershell
docker compose -f broker_benchmark/compose.yaml run --rm -T mqtt-benchmark --resume /results/NOME_CARTELLA_RUN --broker-workers 50 --connection-threads 256 --output /results --runtime-root /results
```

La ripresa salta i broker con risultato definitivo e rifà dall'inizio quelli
incompleti, con nuovi seed. Salva una nuova directory: conservare anche le
directory dei segmenti precedenti nella stessa cartella `results`.
