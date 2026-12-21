# Mind the Brokers

Reproducibility material for *Mind the Brokers: An MQTT Botnet Model with Topic Generation Algorithms*.

## Simulation

[`simulation/`](simulation/) contains the offline discrete-event simulator used in Section 7 of the paper. It models MQTT operations in virtual time and runs without a network connection or MQTT brokers.

- **Section 7.2 and Figure 3** report the number of brokers served by active relays and by the C&C, and the number of MQTT hops in paths to clients. All 3,630 simulations reached steady state.
- **Section 7.3 and Figure 4** report the number of brokers examined in the random-order and greedy intersection analyses. Across all runs, the mean counts were 31.83 for random order and 19.63 for greedy selection.

### Regenerate the paper figures

Use Python 3.10 or later with NumPy and Matplotlib. From the repository root, run

```bash
python3 simulation/plot_paper_results.py results/simulation --output figures
```

This command reads the archived campaign summary and writes the panels for Figures 3 and 4 to `figures/`, along with the additional plots exported by the script.

### Run a new simulation campaign

From the repository root on Linux or WSL, run

```bash
python3 simulation/run.py paper --runs-per-configuration 30 --workers 4 --output simulation/output/paper
```

The campaign uses 121 configurations with 30 runs each. Choose a fresh output directory for each new campaign. To speed up the runs, optionally build the native event queue first with `python3 simulation/build_native.py`. The build requires a C++17 compiler and Python development headers.

### Results

The files below contain the results of the 3,630 simulation runs used in the paper.

| File | Contents |
| --- | --- |
| [`runs.csv`](results/simulation/runs.csv) | One row per run, including the configuration, outcome, and metrics. |
| [`aggregated.csv`](results/simulation/aggregated.csv) | Summary statistics for each of the 121 configurations. |
| [`campaign.json`](results/simulation/campaign.json) | Campaign completion and convergence counts. |
| [`run-records.tar.gz`](results/simulation/run-records.tar.gz) | Original simulation records, campaign specification, and configuration table. The records retain their original checksums. |
| [`figures/`](results/simulation/figures/) | The six simulation panels used in the paper. |

The [timing profiles](simulation/profiles/) retain the numerical samples used in the simulations. Broker identifiers were removed from the released profiles, so a new campaign has a different fingerprint from the archived campaign.

## Prototype Deployment

The prototype used in the paper was adapted from [Winner Ozekhome's MQTT botnet research repository](https://github.com/winnerozekhome/mqtt-based-botnet). Section 6.3 evaluates whether clients can establish paths from the controller, including paths through relays.

prototype-deployment/ contains the prototype used for the 30 experimental
replicas. It evaluates autonomous discovery of paths from clientc to clientb
nodes, directly or through relays.

Prepare prototype-brokers.txt containing exactly 10 brokers to retain the same
broker set across replicas. Run:

    powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\prototype-deployment\run_30_publish_only.ps1 -Replicas 30 -DiscoveryMode full -BrokersFile .\prototype-brokers.txt

The script builds Docker automatically. Use -Replicas 1 for an initial trial.

Each replica uses 100 clientb + 1 clientc, relay probability 0.5, relay broker
fraction 0.5, and 500 TGA candidates per broker. Welcomes are generated every
10 seconds; publisher timeout is 120 seconds, required stability is 60 seconds,
and the experiment limit is 3,600 seconds. The campaign uses publish-only mode
and fresh seeds.

Outputs are saved under:

    prototype-deployment/overlay_experiment/results/campaign-*/

They include the campaign's replicas.csv, logs, and per-run configurations,
reports, client tables, discovery statistics, connection errors and resource
measurements.

The archived results are in results/prototype/: 30/30 replicas converged, with
75.57% of final paths passing through relays. In that campaign, traffic flowed
through four of the ten configured brokers.

### Results

The archived measurements in `results/prototype/` cover 30 replicas and 3,000 final client paths. All 30 replicas reached steady state. Of the 3,000 paths, 2,267 (75.57%) included a relay. Four of the ten brokers carried traffic in the campaign.

## Broker Measurements

 **Section 6.1** reports two measurements on 10,000 public MQTT brokers: subscription cycles with verified message delivery and retained publications with verified retrieval. It also reports a follow-up measurement of retained-message retrieval.

[`broker-measurements/`] contains two complementary tools:

- [`publish-subscribe/`] tests 100 subscribe-delivery-unsubscribe cycles on a
  persistent subscriber connection and 100 retained publications on separate
  topics.
- [`retained-check/`] checks whether the same retained messages remain retrievable
  after a user-chosen interval.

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

Results are saved under:

    [`broker-measurements/publish-subscribe/results/<RUN_ID>/`]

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
Its results are saved under broker-measurements/retained-check/results/.

The archived measurements are in results/broker-benchmark/. Among 10,000 brokers,
4,844 completed both tests entirely; the follow-up retrieved 96.14% of initially
verified retained messages, approximately 19-24 hours later.

### Results

The archived measurements in `results/broker-benchmark/` cover both the initial benchmark and the follow-up.

- **Initial benchmark.** 4,844 brokers completed all trials in both tests. At 8,820 brokers, more than 90% of the trials succeeded in each test.
- **Retained-message follow-up.** 844,489 of 878,428 initially verified messages (96.14%) were retrieved again. The follow-up started about 18 hours after the initial campaign ended. At the time of each check, the corresponding message was about 19 to 24 hours old.
