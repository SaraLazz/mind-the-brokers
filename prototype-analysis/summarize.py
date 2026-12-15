"""Reproduce the prototype table from the anonymized CSVs."""
import argparse
from collections import Counter
import csv
import json
from pathlib import Path
from statistics import mean, median, stdev


def describe(values):
    return {
        "mean": mean(values),
        "sample_sd": stdev(values),
        "median": median(values),
        "minimum": min(values),
        "maximum": max(values),
    }


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def summarize(directory):
    replicas = read_csv(directory / "overlay_replicas.csv")
    clients = read_csv(directory / "overlay_clients.csv")
    run_ids = {row["replica"] for row in replicas}
    client_counts = Counter(row["replica"] for row in clients)
    if len(run_ids) != len(replicas) or set(client_counts) != run_ids:
        raise ValueError("Replica and client records disagree")

    converged = [row for row in replicas if row["outcome"] == "converged"]
    hops = [int(row["hops"]) for row in clients if row["valid_at_end"] == "True"]
    paths_via_relay = sum(value > 1 for value in hops)
    if paths_via_relay != sum(int(row["indirect"]) for row in replicas):
        raise ValueError("Relayed path totals disagree")
    return {
        "runs": len(replicas),
        "runs_reaching_steady_state": len(converged),
        "convergence_seconds": describe([float(row["convergence_seconds"]) for row in converged]),
        "valid_paths": len(hops),
        "paths_via_relay": paths_via_relay,
        "fraction_of_paths_via_relay": paths_via_relay / len(hops),
        "path_length_hops": describe(hops),
        "candidate_topic_attempts": describe([
            int(row["topic_attempt_before_first_valid"])
            for row in clients if row["topic_attempt_before_first_valid"]
        ]),
    }


if __name__ == "__main__":
    default_data = Path(__file__).resolve().parents[1] / "results/prototype"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=default_data)
    args = parser.parse_args()
    print(json.dumps(summarize(args.data), indent=2))
