"""Resumable offline paper grid with compact, fingerprinted per-run results."""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, wait, FIRST_COMPLETED
from contextlib import contextmanager
from dataclasses import asdict
from decimal import Decimal
import gc
import hashlib
import json
import math
import multiprocessing
import os
from pathlib import Path
import platform
import statistics
import sys
import time
import csv

from .model import Config, Simulator
from .timing import TimingProfile
from .engine import BACKEND, source_fingerprints

ROOT = Path(__file__).resolve().parents[1]
_TIMING = None
_STOP = None


@contextmanager
def campaign_lock(directory):
    """Kernel-released lock: Ctrl-C or a crash does not leave a stale PID lock."""
    with (directory / ".campaign.lock").open("a+b") as stream:
        if os.fstat(stream.fileno()).st_size == 0:
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise ValueError("Another process is already using this campaign output") from error
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == "nt":
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def has_outputs(directory):
    return any(p.name != ".campaign.lock" for p in directory.iterdir())


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, allow_nan=False).encode()).hexdigest()


def atomic_json(path, value):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")
    os.replace(temporary, path)


def atomic_csv(path, rows):
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", newline="") as stream:
        if rows:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    os.replace(temporary, path)


def jobs_for(plan, base_config, clients=None, runs=None, max_time=None, max_events=None):
    count = plan["runs_per_configuration"] if runs is None else runs
    n = plan["clients_excluding_controller"] if clients is None else clients
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise ValueError("runs per configuration must be positive")
    if isinstance(n, bool) or not isinstance(n, int) or n < 1:
        raise ValueError("clients must be positive")
    jobs = []
    for i, relay in enumerate(plan["relay_percent_values"]):
        for j, broker in enumerate(plan["selected_broker_percent_values"]):
            configuration = i * len(plan["selected_broker_percent_values"]) + j
            probability = float(Decimal(str(relay)) / 100)
            fraction = float(Decimal(str(broker)) / 100)
            for run in range(count):
                values = dict(base_config)
                values.update(clients=n, brokers=plan["brokers"], relay_probability=probability,
                    relay_broker_fraction=fraction, topics=plan.get("minimum_topics", 500),
                    collision_target=plan.get("collision_target", 0.1),
                    aggregate_empty_topics=plan.get("aggregate_empty_topics", values.get("aggregate_empty_topics", False)),
                    terminal_leaves=plan.get("terminal_leaves", values.get("terminal_leaves", True)),
                    puback_deadlines=plan.get("puback_deadlines", values.get("puback_deadlines", True)),
                    design_relay_count=math.ceil(n * probability), require_retained=True,
                    announcement_mode="bootstrap",
                    seed=plan["base_seed"] + configuration * max(plan["runs_per_configuration"], count) + run,
                    max_time=plan["time_limits"]["max_time_seconds"] if max_time is None else max_time,
                    max_events=plan["time_limits"]["max_events"] if max_events is None else max_events)
                jobs.append({"configuration": configuration, "run": run + 1,
                    "relay_percent": relay, "broker_percent": broker,
                    "config": asdict(Config(**values))})
    if len({j["config"]["seed"] for j in jobs}) != len(jobs):
        raise ValueError("The requested repetitions overlap reserved seed ranges")
    return jobs


def initialize_worker(timing_data, stop=None):
    global _TIMING, _STOP
    _TIMING = TimingProfile(timing_data)
    _STOP = stop


def summarize(result, job):
    candidates = result["candidate_intersection"]
    collisions = result["topic_collisions"].values()
    return {"configuration": job["configuration"], "run": job["run"],
        "relay_percent": job["relay_percent"], "broker_percent": job["broker_percent"],
        "seed": result["config"]["seed"], "clients": result["config"]["clients"],
        "brokers": result["config"]["brokers"], "topics": result["config"]["topics"],
        "design_relays": result["topic_sizing"]["design_relay_count"],
        "realized_relays": result["relay_count"], "outcome": result["outcome"],
        "stop_reason": result["stop_reason"], "convergence_time": result["convergence_time"],
        "first_95_percent_time": result["first_95_percent_time"],
        "first_100_percent_time": result["first_100_percent_time"],
        "c1": result["c1_active_relays_brokers_served"]["mean"],
        "c2": result["c2_origin_brokers_served"],
        "c3": result["distinct_publisher_rejections_per_client"]["mean"],
        "c3_rejection_events": result["c3_publisher_rejections_per_client"]["mean"],
        "c4": result["c4_hops_per_connected_client"]["mean"],
        "r1_full_candidates": candidates["candidate_set_sizes"]["mean"] - 1,
        "r2_greedy": candidates["greedy_brokers_upper_bound"],
        "r3_random": candidates["random_brokers"],
        "mean_sharing_fraction": statistics.mean(c["sharing_fraction"] for c in collisions),
        "max_sharing_fraction": max(c["sharing_fraction"] for c in collisions),
        "max_expected_sharing_fraction": max(c["expected_sharing_fraction"] for c in collisions),
        "max_publishers_per_broker": max(result["publisher_counts_per_broker"].values()),
        "events": result["events_executed"], "wall_seconds": result["wall_seconds"]}


def execute_job(job, destination, fingerprint, details):
    if _STOP is not None and _STOP.is_set():
        raise InterruptedError("Campaign stopped before starting this run")
    started = time.perf_counter()
    last_progress = [started]
    def progress(row, events):
        now = time.perf_counter()
        if now - last_progress[0] >= 30:
            print(json.dumps({"event":"run_progress","configuration":job['configuration'],
                "run":job['run'],"wall_seconds":round(now-started,1),
                "virtual_seconds":row['time'],"connected":row['connected'],"events":events}),flush=True)
            last_progress[0] = now
    print(json.dumps({"event":"run_started","configuration":job['configuration'],
                      "run":job['run'],"seed":job['config']['seed']}),flush=True)
    simulation = Simulator(Config(**job["config"]), _TIMING, progress=progress,
                           should_stop=(None if _STOP is None else _STOP.is_set))
    result = simulation.run()
    if _STOP is not None and _STOP.is_set():
        raise InterruptedError("Campaign interrupted; this unfinished run will be repeated on resume")
    clients, timeline = result.pop("clients"), result.pop("timeline")
    mismatches = sum(c["publisher"] is not None and c["publisher"] != c["retained_publisher"]
                     for c in clients)
    if mismatches:
        raise AssertionError("A selected status publisher differs from its retained binding")
    result["status_binding_mismatches"] = mismatches
    result["distinct_publisher_rejections_per_client"] = _describe(
        c["distinct_rejected_publishers"] for c in clients)
    for percentile in (50, 95, 99, 100):
        threshold = math.ceil(result["config"]["clients"] * percentile / 100)
        result[f"first_{percentile}_percent_time"] = next(
            (r["time"] for r in timeline if r["connected"] >= threshold), None)
    result["final_stability_start"] = (timeline[-1]["time"] - timeline[-1]["stable_for"]
        if result["outcome"] == "converged" else None)
    result["last_welcome_latency"] = _describe(c["last_accepted_at"] - c["last_issued_at"]
        for c in clients if c["hops"] is not None)
    result["wall_seconds"] = time.perf_counter() - started
    result["campaign_fingerprint"] = fingerprint
    result["job"] = job
    result["row"] = summarize(result, job)
    path = Path(destination)
    path.parent.mkdir(parents=True, exist_ok=True)
    if details:
        folder = path.parent / (path.stem + "-details")
        folder.mkdir(exist_ok=True)
        atomic_csv(folder / "clients.csv", clients)
        atomic_csv(folder / "timeline.csv", timeline)
        atomic_json(folder / "topology.json", asdict(simulation.topology))
    result["content_sha256"] = digest(result)
    atomic_json(path, result)
    row = result["row"]
    del simulation, result, clients, timeline
    gc.collect()
    return row


def _describe(values):
    from .metrics import describe
    return describe(values)


def aggregate(rows, planned):
    grouped = {}
    for row in rows:
        grouped.setdefault(row["configuration"], []).append(row)
    result = []
    measures = ("c1", "c2", "c3", "c3_rejection_events", "c4", "r1_full_candidates",
                "r2_greedy", "r3_random", "convergence_time", "first_95_percent_time",
                "first_100_percent_time", "mean_sharing_fraction", "wall_seconds")
    for key, values in sorted(grouped.items()):
        successful = [r for r in values if r["outcome"] == "converged"]
        row = {"configuration": key, "relay_percent": values[0]["relay_percent"],
            "broker_percent": values[0]["broker_percent"], "topics": values[0]["topics"],
            "runs_planned": planned[key], "runs_completed": len(values),
            "runs_converged": len(successful), "runs_not_converged": len(values) - len(successful),
            "aggregation_scope": "converged_runs_only_reported_with_outcomes"}
        for name in measures:
            stats = _describe(r[name] for r in successful if r[name] is not None)
            row.update({f"{name}_{suffix}": stats[source] for suffix, source in
                        (("n", "n"), ("mean", "mean"), ("std", "sample_std"),
                         ("median", "median"), ("min", "min"), ("max", "max"))})
        result.append(row)
    return result


def run_campaign(args):
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    with campaign_lock(out):
        return _run_campaign(args)


def _run_campaign(args):
    if args.workers < 1 or (args.limit is not None and args.limit < 1):
        raise ValueError("workers and limit must be positive")
    plan_path = Path(args.plan)
    plan = json.loads(plan_path.read_text())
    base = json.loads((ROOT / plan.get("base_config", "examples/overlay-simplified.json")).read_text())
    timing_path = ROOT / plan["timing_profile"]
    timing_data = json.loads(timing_path.read_text())
    TimingProfile(timing_data)
    jobs = jobs_for(plan, base, args.clients, args.runs_per_configuration, args.max_time, args.max_events)
    spec = {"schema": "mqtt-paper-grid-v1", "plan": plan, "jobs": jobs,
        "timing_sha256": hashlib.sha256(timing_path.read_bytes()).hexdigest(),
        "python": list(sys.version_info[:3]), "platform": platform.system(),
        "engine_backend": BACKEND, "source_sha256": source_fingerprints()}
    fingerprint = digest(spec)
    out = Path(args.output)
    if out.exists() and has_outputs(out) and not args.resume:
        raise ValueError("Output exists; use --resume to continue this exact campaign")
    out.mkdir(parents=True, exist_ok=True)
    spec_path = out / "campaign_spec.json"
    if spec_path.exists():
        if json.loads(spec_path.read_text()) != spec:
            raise ValueError("Resume refused: parameters, timing, Python/platform or source hashes changed")
    elif has_outputs(out):
        raise ValueError("Cannot resume an output without campaign_spec.json")
    else:
        atomic_json(spec_path, spec)
        atomic_json(out / "timing_input.json", timing_data)
    planned = Counter(job["configuration"] for job in jobs)
    configurations = [dict(configuration=j["configuration"], relay_percent=j["relay_percent"],
        broker_percent=j["broker_percent"], **j["config"]) for j in jobs if j["run"] == 1]
    atomic_csv(out / "configurations.csv", configurations)
    completed, pending = [], []
    for job in jobs:
        path = out / f'config-{job["configuration"]:04d}' / f'run-{job["run"]:04d}.json'
        if path.exists():
            saved = json.loads(path.read_text())
            checksum = saved.pop("content_sha256", None)
            if checksum != digest(saved) or saved["campaign_fingerprint"] != fingerprint or saved["job"] != job:
                raise ValueError(f"Invalid or incompatible completed result: {path}")
            completed.append(saved["row"])
        else:
            pending.append((job, str(path)))
    print(json.dumps({"planned_runs": len(jobs), "configurations": len(planned),
        "already_completed": len(completed), "pending": len(pending), "workers": args.workers,
        "engine_backend": BACKEND,
        "terminal_leaves": jobs[0]["config"]["terminal_leaves"],
        "puback_deadlines": jobs[0]["config"]["puback_deadlines"],
        "topics_min": min(j["config"]["topics"] for j in jobs),
        "topics_max": max(j["config"]["topics"] for j in jobs)}), flush=True)
    if args.plan_only:
        return 0
    if args.configuration:
        allowed = set(args.configuration)
        if not allowed <= set(planned):
            raise ValueError("Unknown configuration index")
        pending = [(job, path) for job, path in pending if job["configuration"] in allowed]
    if args.limit is not None:
        pending = pending[:args.limit]
    def checkpoint():
        rows = sorted(completed, key=lambda r: (r["configuration"], r["run"]))
        atomic_csv(out / "runs.csv", rows)
        atomic_csv(out / "aggregated.csv", aggregate(rows, planned))
        atomic_json(out / "campaign.json", {"planned": len(jobs), "completed": len(rows),
            "converged": sum(r["outcome"] == "converged" for r in rows),
            "not_converged": sum(r["outcome"] != "converged" for r in rows),
            "complete": len(rows) == len(jobs), "fingerprint": fingerprint})
    try:
        if args.workers == 1:
            initialize_worker(timing_data)
            for job, path in pending:
                row = execute_job(job, path, fingerprint, args.save_client_details)
                completed.append(row)
                if len(completed) % 10 == 0:
                    checkpoint()
                print(json.dumps(row), flush=True)
        else:
            context = multiprocessing.get_context("spawn")
            stop = context.Event()
            pool = ProcessPoolExecutor(max_workers=args.workers, mp_context=context,
                    initializer=initialize_worker, initargs=(timing_data,stop))
            iterator = iter(pending)
            futures = set()
            def submit_next():
                item = next(iterator, None)
                if item is not None:
                    job, path = item
                    futures.add(pool.submit(execute_job, job, path, fingerprint, args.save_client_details))
            try:
                for _ in range(args.workers * 2):
                    submit_next()
                while futures:
                    done, _ = wait(futures, return_when=FIRST_COMPLETED)
                    for future in done:
                        futures.remove(future)
                        row = future.result()
                        completed.append(row)
                        if len(completed) % 10 == 0:
                            checkpoint()
                        print(json.dumps(row), flush=True)
                        submit_next()
            except BaseException:
                stop.set()
                for future in futures:
                    future.cancel()
                raise
            finally:
                pool.shutdown(wait=True,cancel_futures=True)
    finally:
        checkpoint()
    return 0
