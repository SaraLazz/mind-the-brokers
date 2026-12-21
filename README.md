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

### Archived simulation results

| File | Contents |
| --- | --- |
| [`runs.csv`](results/simulation/runs.csv) | One row per run, including the configuration, outcome, and metrics. |
| [`aggregated.csv`](results/simulation/aggregated.csv) | Summary statistics for each of the 121 configurations. |
| [`campaign.json`](results/simulation/campaign.json) | Campaign completion and convergence counts. |
| [`run-records.tar.gz`](results/simulation/run-records.tar.gz) | Original simulation records, campaign specification, and configuration table. The records retain their original checksums. |
| [`figures/`](results/simulation/figures/) | The six simulation panels used in the paper. |

The [timing profiles](simulation/profiles/) retain the numerical samples used in the simulations. Broker identifiers were removed from the released profiles, so a new campaign has a different fingerprint from the archived campaign.

## Prototype and broker measurements

The prototype used in the paper was adapted from Winner Ozekhome's `winnerozekhome/mqtt-based-botnet` repository. The archived data and analysis scripts cover the measurements in Section 6.

| Experiment | Archived data | Analysis script |
| --- | --- | --- |
| Prototype deployment | [`results/prototype/`](results/prototype/) has 30 replicas and 3,000 client observations. The replica column links the two CSV tables. | [`prototype-analysis/summarize.py`](prototype-analysis/summarize.py) |
| Broker measurements | [`broker_outcomes.csv`](results/broker-benchmark/broker_outcomes.csv) has 10,000 rows. Each row links the initial connection and operation counts to the retained-message follow-up for the same broker. | [`benchmark-analysis/summarize.py`](benchmark-analysis/summarize.py) |

The archived tables omit broker endpoints and topic identifiers. The prototype tables also omit the original client and run identifiers. The broker benchmark counts a joint success when both operations succeeded in more than 90 of 100 trials at the same broker. The follow-up retrieval fraction uses the initially verified retained messages as its denominator.
