"""Recalculate the broker benchmark and retained follow-up results offline."""

import argparse
from collections import Counter
import csv
import json
from pathlib import Path


def _read_csv(path):
    with path.open(newline="", encoding="utf-8") as file:
        return [
            {key: int(value) for key, value in row.items()}
            for row in csv.DictReader(file)
        ]


def _read_rows(path):
    if path.is_file():
        return _read_csv(path)
    legacy_csv = path / "broker_outcomes.csv"
    if legacy_csv.is_file():
        return _read_csv(legacy_csv)
    initial = _read_csv(path / "publish-subscribe/broker_outcomes.csv")
    followup = _read_csv(path / "retained-check/broker_outcomes.csv")
    initial_ids = {row["broker_id"] for row in initial}
    followup_by_id = {row["broker_id"]: row for row in followup}
    if len(initial_ids) != len(initial) or len(followup_by_id) != len(followup):
        raise ValueError("Duplicate anonymous broker_id in the measurement tables")
    if initial_ids != set(followup_by_id):
        raise ValueError("Initial and follow-up tables refer to different brokers")
    rows = []
    for row in initial:
        later = followup_by_id[row["broker_id"]]
        if row["retained_verified"] != later["retained_verified"]:
            raise ValueError("Initial retained baseline does not match the follow-up")
        rows.append({**row, **later})
    return rows


def summarize(path):
    rows = _read_rows(path)

    cycles = Counter(row["cycles_ok"] for row in rows)
    retained = Counter(row["retained_verified"] for row in rows)
    connected = sum(row["connected"] for row in rows)
    both_complete = sum(
        row["cycles_ok"] == 100 and row["retained_verified"] == 100 for row in rows
    )
    initial_retained = sum(row["retained_verified"] for row in rows)
    retrieved = sum(row["retained_retrieved"] for row in rows)
    brokers_with_retained = len(rows) - retained[0]
    brokers_retrieving_all = sum(
        row["retained_retrieved"] == row["retained_verified"] > 0 for row in rows
    )

    return {
        "benchmark": {
            "brokers": len(rows),
            "brokers_accepting_mqtt_connections": connected,
            "brokers_without_mqtt_connections": len(rows) - connected,
            "proof_a_passed": cycles[100],
            "proof_b_passed": retained[100],
            "both_passed": both_complete,
            "fraction_of_connected_brokers_completing_a": cycles[100] / connected,
            "fraction_of_connected_brokers_completing_b": retained[100] / connected,
            "subscription_and_unsubscription_above_90": sum(
                count for successes, count in cycles.items() if successes > 90
            ),
            "verified_retained_publications_above_90": sum(
                count for successes, count in retained.items() if successes > 90
            ),
            "both_operation_types_above_90_at_the_same_broker": sum(
                row["cycles_ok"] > 90 and row["retained_verified"] > 90 for row in rows
            ),
            "cycles_distribution": dict(sorted(cycles.items())),
            "retained_distribution": dict(sorted(retained.items())),
        },
        "retention": {
            "baseline_expected": initial_retained,
            "baseline_present": retrieved,
            "retrieval_fraction": retrieved / initial_retained,
            "brokers_with_baseline": brokers_with_retained,
            "brokers_with_all_baseline_present": brokers_retrieving_all,
            "brokers_with_some_baseline_not_retrieved": (
                brokers_with_retained - brokers_retrieving_all
            ),
            "brokers_initially_all_100": retained[100],
            "brokers_still_all_100": sum(row["retained_retrieved"] == 100 for row in rows),
            "later_present_without_initial_verification": sum(
                row["retained_retrieved_without_initial_verification"] for row in rows
            ),
        },
    }


if __name__ == "__main__":
    default_data = Path(__file__).resolve().parents[1] / "results/broker-benchmark"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=default_data)
    args = parser.parse_args()
    print(json.dumps(summarize(args.data), indent=2))
