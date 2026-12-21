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

The prototype used in the paper was adapted from Winner Ozekhome's `winnerozekhome/mqtt-based-botnet` repository. The analysis script recalculates the convergence and path statistics reported in Section 6.3 from the archived measurements.

### Recalculate the prototype statistics

From the repository root, run

```bash
python3 prototype-analysis/summarize.py
```

### Results

- [`overlay_replicas.csv`](results/prototype/overlay_replicas.csv) contains one row for each of the 30 prototype runs. All 30 reached steady state.
- [`overlay_clients.csv`](results/prototype/overlay_clients.csv) contains the 3,000 client observations. The replica column links each observation to its run. The two tables omit the original broker, client, and run identifiers.
- [`overlay_metrics.json`](results/prototype/overlay_metrics.json) contains the summary statistics.

## Broker Measurements

The analysis script recalculates the benchmark results and the retained-message follow-up reported in Section 6.1 from the archived measurements.

### Recalculate the broker statistics

From the repository root, run

```bash
python3 benchmark-analysis/summarize.py
```

### Results

- [`publish-subscribe/broker_outcomes.csv`](results/broker-benchmark/publish-subscribe/broker_outcomes.csv) contains the initial connection and operation counts for the 10,000 brokers.
- [`retained-check/broker_outcomes.csv`](results/broker-benchmark/retained-check/broker_outcomes.csv) contains the retained-message follow-up for the same brokers. The tables share an anonymous `broker_id`; broker endpoints and topic identifiers are omitted.
- [`benchmark_metrics.json`](results/broker-benchmark/publish-subscribe/benchmark_metrics.json) and [`joint_success.json`](results/broker-benchmark/publish-subscribe/joint_success.json) summarize the benchmark. In 8,820 brokers, both tested operations succeeded in more than 90 of 100 trials.
- [`retention_metrics.json`](results/broker-benchmark/retained-check/retention_metrics.json) summarizes the follow-up. The retrieval fraction uses the initially verified retained messages as its denominator.
