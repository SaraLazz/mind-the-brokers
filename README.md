# Mind the Brokers

Reproducibility material for *Mind the Brokers: An MQTT Botnet Model with Topic Generation Algorithms*.

Unless otherwise specified, paths are relative to the repository root. Archived results used in the paper are stored in `results/`; newly generated outputs are stored separately.

## 1. Simulation

[`simulation/`](simulation/) contains the offline discrete-event simulator used in Section 7 of the paper. It models MQTT operations in virtual time and does not require a network connection or MQTT brokers.

### Requirements

- Python 3.10 or later
- NumPy and Matplotlib for plotting
- Linux or WSL for running simulation campaigns
- Optional: a C++17 compiler and Python development headers for the native event queue

### Running the code

**Regenerate the paper figures.** From the repository root, run:

```bash
python3 simulation/plot_paper_results.py results/simulation --output figures
```

This command reads the archived campaign summary and exports the panels for Figures 3 and 4, together with additional plots.

**Run a new simulation campaign.** From the repository root, run:

```bash
python3 simulation/run.py paper --runs-per-configuration 30 --workers 4 --output simulation/output/paper
```

The campaign covers 121 configurations with 30 runs per configuration. Use a fresh output directory for each new campaign.

Optional: build the native event queue before running the campaign to improve performance.

```bash
python3 simulation/build_native.py
```

### Results

**New outputs**

| Path | Contents |
| --- | --- |
| `figures/` | Regenerated paper figures and additional plots. |
| `simulation/output/paper/` | Results of a new simulation campaign using the output path specified above. |

**Archived results**

The [`results/simulation/`](results/simulation/) directory contains the results of the 3,630 simulation runs used in the paper.

| Path | Contents |
| --- | --- |
| [`runs.csv`](results/simulation/runs.csv) | One row per run, including the configuration, outcome, and metrics. |
| [`aggregated.csv`](results/simulation/aggregated.csv) | Summary statistics for each of the 121 configurations. |
| [`campaign.json`](results/simulation/campaign.json) | Campaign completion and convergence counts. |
| [`run-records.tar.gz`](results/simulation/run-records.tar.gz) | Original simulation records, campaign specification, and configuration table, with original checksums retained. |
| [`figures/`](results/simulation/figures/) | The six simulation panels used in the paper. |

**Key findings**

- **Section 7.2 (Figure 3):** All 3,630 simulations reached steady state. The results describe broker coverage and MQTT path lengths.
- **Section 7.3 (Figure 4):** The mean number of examined brokers was 31.83 for random-order selection and 19.63 for greedy selection.

The [timing profiles](simulation/profiles/) retain the numerical samples used in the simulations. Broker identifiers were removed from the released profiles, so a new campaign has a different fingerprint from the archived campaign.

## 2. Prototype Deployment

[`prototype-deployment/`](prototype-deployment/) contains the prototype evaluated in Section 6.3 of the paper. It was adapted from [Winner Ozekhome's MQTT botnet research repository](https://github.com/winnerozekhome/mqtt-based-botnet). The experiment evaluates client connectivity and the role of relays in the resulting paths.

### Requirements

- Docker

### Running the code

Prepare prototype-brokers.txt containing exactly 10 brokers to retain the same
broker set across replicas. Run:

```bash
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\prototype-deployment\run_30_publish_only.ps1 -Replicas 30 -DiscoveryMode full -BrokersFile .\prototype-brokers.txt
```

The script builds Docker automatically. Use -Replicas 1 for an initial trial.

Each replica uses 100 clientb + 1 clientc, relay probability 0.5, relay broker
fraction 0.5, and 500 TGA candidates per broker. Welcomes are generated every
10 seconds; publisher timeout is 120 seconds, required stability is 60 seconds,
and the experiment limit is 3,600 seconds. The campaign uses publish-only mode
and fresh seeds.

Outputs are saved under: [`prototype-deployment/overlay_experiment/results/campaign-*/`]

They include the campaign's replicas.csv, logs, and per-run configurations,
reports, client tables, discovery statistics, connection errors and resource
measurements.

### Results

**New outputs**

| Path | Contents |
| --- | --- |
| `prototype-deployment/overlay_experiment/results/campaign-*/` | Campaign-level `replicas.csv` and logs, as well as per-run configurations, reports, client tables, discovery statistics, connection errors, and resource measurements. |

**Archived results**

The archived measurements used in the paper are available in [`results/prototype/`](results/prototype/).

**Key findings (Section 6.3)**

- All 30 experimental replicas reached steady state.
- Of the 3,000 final client paths, 2,267 (75.57%) included a relay.
- Four of the ten configured brokers carried traffic during the archived campaign.

## 3. Broker Measurements

[`broker-measurements/`](broker-measurements/) contains the two complementary measurement tools used in Section 6.1 of the paper:

- [`publish-subscribe/`](broker-measurements/publish-subscribe/): measures verified MQTT message delivery and retained-message retrieval.
- [`retained-check/`](broker-measurements/retained-check/): checks whether previously verified retained messages remain retrievable after a chosen interval, without refreshing them.

### Requirements

- Docker and Docker Compose

### Running the code

Prepare brokers.txt, then build and run the benchmark:

```bash
    $env:MQTT_BROKERS_FILE = (Resolve-Path ".\brokers.txt").Path

    docker compose -f broker-measurements/publish-subscribe/compose.yaml build
    docker compose -f broker-measurements/publish-subscribe/compose.yaml run --rm -T mqtt-benchmark
```

The default configuration tests 50 brokers concurrently, with 100 publishers per
broker, one persistent subscriber for the subscription cycles, and a 10-second
operation timeout. Each campaign uses fresh seeds and retains its published
messages for the follow-up.

Results are saved under: [`broker-measurements/publish-subscribe/results/<RUN_ID>/`]

They include campaign summaries, per-broker operation counts, errors, timing
measurements, and retained_manifest.json. Preserve the entire run directory for
the follow-up.

After the desired interval, replace RUN_ID below with the initial campaign
directory:

```bash
    docker compose -f broker-measurements/retained-check/compose.yaml build

    docker compose -f broker-measurements/retained-check/compose.yaml run --rm -T mqtt-retained-check --check-retained /source/RUN_ID/retained_manifest.json --all-brokers --broker-workers 50 --connection-threads 256 --timeout 10 --output /results --runtime-root /results
```

The checker verifies payloads and retained flags without refreshing the messages.
Its results are saved under [`broker-measurements/retained-check/results/`].


### Results

**New outputs**

| Path | Contents |
| --- | --- |
| `broker-measurements/publish-subscribe/results/<RUN_ID>/` | Initial campaign summaries, per-broker operation counts, errors, timing measurements, and `retained_manifest.json`. |
| `broker-measurements/retained-check/results/` | Results of the retained-message follow-up. |

**Archived results**

The archived measurements used in the paper are available in [`results/broker-benchmark/`](results/broker-benchmark/) and cover both the initial benchmark and the follow-up.

**Key findings (Section 6.1)**

- **Initial benchmark:** Of 10,000 brokers in the archived measurements, 4,844 completed all trials in both tests. At 8,820 brokers, more than 90% of the trials succeeded in each test.
- **Retained-message follow-up:** 844,489 of 878,428 initially verified messages (96.14%) were retrieved again. The follow-up started about 18 hours after the initial campaign ended. At the time of each check, the corresponding message was approximately 19–24 hours old.
