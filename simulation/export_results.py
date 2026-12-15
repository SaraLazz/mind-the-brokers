"""Export validated, compact rows from a local offline simulation campaign."""
import argparse
from collections import Counter
import json
from pathlib import Path

from mqtt_event_sim.campaign import aggregate, atomic_csv, atomic_json, digest


def export(source, destination):
    spec = json.loads((source / "campaign_spec.json").read_text())
    fingerprint = digest(spec)
    planned = Counter(job["configuration"] for job in spec["jobs"])
    rows = []
    for job in spec["jobs"]:
        configuration, run = job["configuration"], job["run"]
        path = source / f"config-{configuration:04d}" / f"run-{run:04d}.json"
        if not path.is_file():
            continue
        result = json.loads(path.read_text())
        if (result.pop("content_sha256", None) != digest(result)
                or result["campaign_fingerprint"] != fingerprint or result["job"] != job):
            raise ValueError(f"Incompatible result: {path}")
        rows.append(result["row"])
    if not rows:
        raise ValueError("No completed runs found")
    rows.sort(key=lambda row: (row["configuration"], row["run"]))
    destination.mkdir(parents=True, exist_ok=True)
    converged = sum(row["outcome"] == "converged" for row in rows)
    snapshot = {
        "planned": len(spec["jobs"]), "completed": len(rows),
        "converged": converged, "not_converged": len(rows) - converged,
        "complete": len(rows) == len(spec["jobs"]), "fingerprint": fingerprint,
    }
    atomic_csv(destination / "runs.csv", rows)
    atomic_csv(destination / "aggregated.csv", aggregate(rows, planned))
    atomic_json(destination / "campaign.json", snapshot)
    print(json.dumps(snapshot, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    export(args.source, args.destination)
