# Versione originale della campagna del 12 novembre

Il 18 novembre 2026 il prototipo e stato ripristinato alla versione registrata
nelle 30 repliche di `campaign-30-20261112-173640-ef5a2cde`.

La verifica confronta tutti i 20 file elencati in `source_sha256` nei
`config.json` di tutte le repliche. Tutti coincidono byte per byte. Prima del
ripristino, l'unico file di esecuzione diverso era `overlay_transport.py`.
E stato recuperato dall'archivio originale `mqtt-overlay-publish-only.zip`.

Il ripristino comprende quindi entrambe le modifiche successive al trasporto:
l'assegnazione esplicita del Client ID MQTT e la gestione della race in
`loop_stop()` sono state rimosse. Le relative limitazioni note fanno parte
della versione storica che si intende riprodurre.

Anche README, documentazione dei test, guida publish-only e helper di prova
locale sono tornati alle copie originali. I cinque test aggiunti per le due
correzioni successive e i relativi documenti sono conservati fuori dall'albero
attivo, nel backup indicato in `restored_version.json`. Il launcher
`run_30_publish_only.ps1` e conservato e mantiene lo stesso profilo sperimentale.
I dati delle campagne e gli archivi delle versioni successive sono invariati.

## Trasferimento sull'altro PC

Per una cartella gia aggiornata alle versioni precedenti basta sostituire
**`overlay_transport.py`**, accanto a `run_experiment.py`. Non serve sostituire
`run_experiment.py`: coincide gia con quello della campagna originale.

Il pacchetto completo `mqtt-overlay-original-20261112.zip` contiene invece
tutti i sorgenti originali, il launcher PowerShell e questo manifest.

Da PowerShell nella cartella del progetto, con Docker Desktop avviato:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\run_30_publish_only.ps1 -Replicas 30 -DiscoveryMode full
```

Lo script ricostruisce l'immagine e avvia nuove repliche con gli stessi
parametri: 100 clientb + 1 clientc, dieci indirizzi di broker, probabilita
relay 0.5, frazione broker relay 0.5, 500 candidati, publish-only, welcome
ogni 10 secondi, timeout 120 secondi, stabilita 60 secondi e limite 3.600 secondi.
Ogni nuova replica genera seed nuovi. Per una sola prova usare `-Replicas 1`.

Il ripristino identifica esattamente i sorgenti, non ricrea lo stato passato
dei broker o le scelte casuali dei nodi. Numero di broker utilizzabili, tempi
e convergenza possono quindi differire dai risultati storici. Le versioni
dell'ambiente registrate nella campagna sono riportate nel manifest.
