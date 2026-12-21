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

[`prototype-deployment/`](prototype-deployment/) contains the prototype evaluated in Section 6.3 of the paper. It was adapted from Winner Ozekhome's MQTT botnet research repository. The experiment evaluates client connectivity and the role of relays in the resulting paths.

### Requirements

- PowerShell and Docker
- An isolated, authorized test environment with dedicated MQTT brokers

### Running the code

The prototype's experiment harness is located in `prototype-deployment/`. For a controlled replication:

1. Prepare an isolated test network using brokers dedicated to the experiment.
2. Review the prototype configuration and ensure that all components are restricted to that network.
3. Validate a small-scale trial before considering a larger authorized experiment.
4. Preserve the generated campaign directory for subsequent analysis.

Do not deploy the prototype against public or third-party brokers. The archived results below can be inspected without running or deploying the prototype.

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
- MQTT brokers owned by the experimenter or explicitly authorized for testing

### Running the code

The two measurement stages are configured separately in their respective directories.

1. **Initial benchmark:** within an authorized lab environment, configure the publish-subscribe benchmark for the dedicated test brokers. Keep the generated run directory, including `retained_manifest.json`.
2. **Retained-message follow-up:** after the desired interval, use the retained-check component with the corresponding manifest to evaluate whether the original messages remain retrievable. Retain the follow-up output for comparison.

Keep measurement traffic within the agreed test scope and limits. To examine the published findings without generating network traffic, use the archived results below.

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
