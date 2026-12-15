"""Reconstruct publisher maps for saved, offline simulation runs."""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from functools import partial
import gzip
import hashlib
import json
from pathlib import Path
import sys
import tempfile

from mqtt_event_sim.campaign import digest
from mqtt_event_sim import model


SCHEMA = "mqtt-offline-publisher-map-v1"


def broker_map(candidates, selected, collision_counts):
    """Use one ordering per broker and store each candidate identity once."""
    selected_topics = defaultdict(dict)
    for publisher, clients in selected.items():
        selected_topics[candidates[publisher]][publisher] = clients

    ordered = sorted(candidates.items(), key=lambda pair: (pair[1], pair[0]))
    topics = [topic for _, topic in ordered]
    counts = Counter(topics)
    expected = (len(ordered), len(counts), sum(n for n in counts.values() if n > 1))
    keys = ("publishers", "occupied_topics", "publishers_sharing_topic")
    if expected != tuple(collision_counts[key] for key in keys):
        raise ValueError("Reconstructed candidate topics do not match saved collision counts")

    selections = {}
    for topic, publishers in sorted(selected_topics.items()):
        start = bisect_left(topics, topic)
        stop = bisect_right(topics, topic)
        selections[str(topic)] = {
            "publishers_and_client_counts": publishers,
            "same_topic_range": [start, stop],
        }
    return {
        "candidates_in_topic_order": ordered,
        "selections_by_topic": selections,
        "origin_topic": candidates["origin"],
        "origin_client_count": selected.get("origin", 0),
    }


def reconstruct(result, job):
    config = model.Config(**job["config"])
    topology = model.Topology.generate(config)
    candidates = {str(broker): {"origin": topic} for broker, topic in topology.origin_channels.items()}
    for client in topology.clients:
        for broker, topic in client.channels.items():
            candidates[str(broker)][client.node] = topic
    upstream_counts = Counter(str(client.broker) for client in topology.clients)
    active = result["publisher_subscribers_per_broker"]
    collisions = result["topic_collisions"]
    if active.keys() != candidates.keys() or collisions.keys() != candidates.keys():
        raise ValueError("Broker IDs do not match the saved run")
    brokers = {}
    total_clients = 0
    for broker, selected in active.items():
        clients = sum(selected.values())
        if clients > upstream_counts[broker] or (
            result["outcome"] == "converged" and clients != upstream_counts[broker]
        ):
            raise ValueError(f"Broker {broker}: inconsistent client counts")
        try:
            brokers[broker] = broker_map(candidates[broker], selected, collisions[broker])
        except (ValueError, KeyError) as error:
            raise ValueError(f"Broker {broker}: inconsistent publisher map ({error})") from error
        total_clients += clients

    origin_clients = sum(broker["origin_client_count"] for broker in brokers.values())
    if total_clients != result["connected_clients"] or origin_clients != result["direct_clients"]:
        raise ValueError("Publisher totals do not match the saved client totals")
    return brokers


def export_run(job, source, output, fingerprint, resume):
    configuration, run = job["configuration"], job["run"]
    folder = f"config-{configuration:04d}"
    name = f"run-{run:04d}"
    input_file = source / folder / f"{name}.json"
    destination = output / folder / f"{name}.publisher-map.json.gz"
    try:
        result = json.loads(input_file.read_bytes())
        checksum = result.pop("content_sha256")
        if (result["job"] != job or result["campaign_fingerprint"] != fingerprint
                or digest(result) != checksum):
            raise ValueError("Saved result does not match the campaign or its checksum")

        metadata = {
            "schema": SCHEMA,
            "source_fingerprint": fingerprint,
            "source_checksum": checksum,
            "configuration": configuration,
            "run": run,
            "seed": job["config"]["seed"],
            "connected_clients": result["connected_clients"],
        }
        if destination.exists():
            if not resume:
                raise ValueError(f"{destination} already exists; use --resume")
            with gzip.open(destination, "rt", encoding="utf-8") as stream:
                previous = json.load(stream)
            if any(previous.get(key) != value for key, value in metadata.items()):
                raise ValueError(f"Incompatible existing output: {destination}")
            return False

        data = {**metadata, "brokers": reconstruct(result, job)}
        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as temporary:
            temporary_path = Path(temporary.name)
            try:
                payload = json.dumps(data, separators=(",", ":"), allow_nan=False).encode()
                with gzip.GzipFile(filename="", mode="wb", fileobj=temporary, compresslevel=1, mtime=0) as stream:
                    stream.write(payload)
                temporary.close()
                temporary_path.replace(destination)
            finally:
                temporary_path.unlink(missing_ok=True)
        return True
    except (OSError, ValueError, KeyError) as error:
        raise ValueError(f"{input_file}: {error}") from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Directory holding the saved campaign")
    parser.add_argument("--output", type=Path, required=True, help="Separate directory for maps")
    parser.add_argument("--configuration", action="append", type=int, help="Configuration index; repeat to select multiple")
    parser.add_argument("--run", action="append", type=int, help="Run number; repeat to select multiple")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--resume", action="store_true", help="Reuse maps matching the saved run")
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    source = args.source.resolve()
    output = args.output.resolve()
    if output == source or output.is_relative_to(source):
        parser.error("--output must be outside the saved campaign")

    try:
        spec = json.loads((source / "campaign_spec.json").read_bytes())
        if spec["python"] != list(sys.version_info[:3]):
            raise ValueError(f"Use the campaign's Python version: {spec['python']}")
        model_hash = hashlib.sha256(Path(model.__file__).read_bytes()).hexdigest()
        if model_hash != spec["source_sha256"]["model.py"]:
            raise ValueError("The topology generator differs from the original campaign")
        configurations = set(args.configuration or ())
        runs = set(args.run or ())
        if configurations - {job["configuration"] for job in spec["jobs"]}:
            raise ValueError("Unknown configuration index")
        if runs - {job["run"] for job in spec["jobs"]}:
            raise ValueError("Unknown run number")
        jobs = [job for job in spec["jobs"] if
                (not configurations or job["configuration"] in configurations)
                and (not runs or job["run"] in runs)]
        if not jobs:
            raise ValueError("No matching runs")
        process = partial(export_run, source=source, output=output,
                          fingerprint=digest(spec), resume=args.resume)
        with ProcessPoolExecutor(max_workers=args.workers) as pool:
            outcomes = pool.map(process, jobs) if args.workers > 1 else map(process, jobs)
            created = 0
            for index, written in enumerate(outcomes, 1):
                created += written
                if index % 100 == 0:
                    print(f"Checked {index}/{len(jobs)} runs", flush=True)
        print(f"Checked {len(jobs)} runs, wrote {created} maps, reused {len(jobs)-created}.")
    except (OSError, ValueError, KeyError) as error:
        parser.exit(2, f"error: {error}\n")


if __name__ == "__main__":
    main()
