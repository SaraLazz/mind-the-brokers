# Mind the Brokers

Reproducibility artifact for *Mind the Brokers: A Resilient MQTT Botnet with
Topic Generation Algorithms*.

| Directory | Contents |
| --- | --- |
| `simulation/` | Offline discrete-event simulator, tests, experiment plan, timing profiles, and plotting tools |
| `prototype-analysis/` | Offline script that reconstructs the prototype statistics from the released CSVs |
| `benchmark-analysis/` | Offline script that recalculates the broker benchmark and retained-message follow-up results |
| `results/` | All 3,630 simulation runs, anonymized data from 30 prototype runs and 10,000 broker measurements, and figures |

The prototype used in the paper was adapted from Winner Ozekhome's GitHub
repository, `winnerozekhome/mqtt-based-botnet`. This artifact includes the
prototype measurements and their analysis. The deployable prototype, public
broker measurement tools, and broker identifiers are excluded.

## Reproduce the results

Use Python 3.10 or later. From the repository root:

```bash
python3 benchmark-analysis/summarize.py
python3 prototype-analysis/summarize.py
python3 simulation/plot_paper_results.py results/simulation --output figures
```

Plotting requires NumPy and Matplotlib. The simulation treats MQTT operations
as virtual events and needs no broker or network connection.

To run the simulation grid on Linux, first build the optional native event
queue for better performance. It requires a C++17 compiler and Python headers.

```bash
cd simulation
python3 build_native.py
python3 run.py paper --runs-per-configuration 30 --workers 4 --output output/paper
```

Use a fresh output directory for a new campaign. See [data provenance](results/README.md)
for the saved records and the timing-profile export.
