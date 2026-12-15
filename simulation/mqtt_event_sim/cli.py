import argparse
import csv
from dataclasses import asdict
import hashlib
from .engine import BACKEND, source_fingerprints
import json
from pathlib import Path
import sys

from . import __version__
from .logs import audit_logs
from .legacy import calibrate_legacy
from .metrics import describe
from .model import Config, Simulator
from .timing import TimingProfile

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / "examples/overlay-simplified.json"
DEFAULT_TIMING = ROOT / "profiles/overlay-simplified.json"


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False)+"\n")


def output_dir(path):
    path = Path(path)
    if path.exists() and any(path.iterdir()):
        raise ValueError(f"Output directory must be absent or empty: {path}")
    path.mkdir(parents=True, exist_ok=True)
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description="Offline application-event pub/sub simulation")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--config", default=str(DEFAULT_CONFIG),
                     help="Configuration JSON; default: examples/overlay-simplified.json")
    run.add_argument("--timing", default=str(DEFAULT_TIMING),
                     help="Timing JSON; default: profiles/overlay-simplified.json")
    run.add_argument("--runs", type=int, default=1)
    run.add_argument("--output", required=True)
    run.add_argument("--trace", action="store_true")
    paper = commands.add_parser("paper", help="Resumable grid matching the paper, with shared 10% topic sizing")
    paper.add_argument("--plan", default=str(ROOT / "campaigns/paper-grid-plan.json"))
    paper.add_argument("--output", required=True)
    paper.add_argument("--resume", action="store_true")
    paper.add_argument("--workers", type=int, default=1)
    paper.add_argument("--limit", type=int, help="Maximum new runs in this invocation; useful for the pilot")
    paper.add_argument("--configuration", type=int, action="append",
                       help="Execute only this configuration index; repeat to select several")
    paper.add_argument("--plan-only", action="store_true")
    paper.add_argument("--clients", type=int, help="Override for software checks; changes the campaign specification")
    paper.add_argument("--runs-per-configuration", type=int)
    paper.add_argument("--max-time", type=float)
    paper.add_argument("--max-events", type=int)
    paper.add_argument("--save-client-details", action="store_true",
                       help="Also save per-client CSVs/topologies; large disk use at paper scale")
    audit = commands.add_parser("audit-logs")
    audit.add_argument("--input", required=True, help="One JSONL file or a directory of *.events.jsonl files")
    audit.add_argument("--output", required=True)
    legacy = commands.add_parser("calibrate-legacy", help="Derived application-level profile from archived prototype runs")
    legacy.add_argument("--input", required=True, help="One run or its parent campaign directory")
    legacy.add_argument("--output", required=True)
    legacy.add_argument("--limit-runs", type=int)
    legacy.add_argument("--sample-limit", type=int, default=2000)
    legacy.add_argument("--seed", type=int, default=73)
    args = parser.parse_args(argv)
    try:
        if args.command == "paper":
            from .campaign import run_campaign
            return run_campaign(args)
        if args.command == "calibrate-legacy":
            report,profile=calibrate_legacy(args.input,args.limit_runs,args.sample_limit,args.seed)
            out=output_dir(args.output)
            write_json(out/'calibration_report.json',report)
            write_json(out/('timing_profile.json' if report['complete'] else 'partial_timing_samples.json'),profile)
            print(json.dumps({'runs':len(report['runs']),'complete':report['complete'],
                              'missing_delays':report['missing_delays'],
                              'samples':{k:v['observations'] for k,v in report['sample_statistics'].items()}}))
            return 0
        if args.command == "audit-logs":
            source = Path(args.input)
            paths = [source] if source.is_file() else sorted(set(source.rglob("*.events.jsonl")) | set(source.rglob("events.jsonl")))
            if not paths:
                raise ValueError("No observational event logs found")
            report, profile = audit_logs(paths)
            out = output_dir(args.output)
            write_json(out/"timing_audit.json", report)
            write_json(out/("timing_profile.json" if report["complete_timing_profile"] else "partial_timing_samples.json"), profile)
            print(json.dumps({"files":report["files"], "complete":report["complete_timing_profile"],
                              "missing_delays":report["missing_delays"]}))
            return 0
        if args.runs < 1:
            raise ValueError("runs must be positive")
        raw_config = asdict(Config(**json.loads(Path(args.config).read_text())))
        timings = TimingProfile.load(args.timing)
        out = output_dir(args.output)
        write_json(out/"config.json", raw_config)
        write_json(out/"timing_input.json", json.loads(Path(args.timing).read_text()))
        package = Path(__file__).parent
        write_json(out/"provenance.json", {"version": __version__, "python": sys.version,
            "engine_backend": BACKEND, "source_sha256": source_fingerprints()})
        summaries = []
        for index in range(args.runs):
            values = dict(raw_config)
            values["seed"] = raw_config.get("seed", 1)+index
            config = Config(**values)
            directory = out/f"run-{index+1:04d}"
            directory.mkdir()
            stream = (directory/"events.jsonl").open("w") if args.trace else None
            try:
                trace = (lambda row: stream.write(json.dumps(row)+"\n")) if stream else None
                simulator = Simulator(config, timings, trace=trace)
                result = simulator.run()
            finally:
                if stream:
                    stream.close()
            clients = result.pop("clients")
            timeline = result.pop("timeline")
            write_json(directory/"result.json", result)
            write_json(directory/"topology.json", asdict(simulator.topology))
            for name, rows in (("clients.csv", clients), ("timeline.csv", timeline)):
                with (directory/name).open("w", newline="") as file:
                    writer = csv.DictWriter(file, fieldnames=list(rows[0]))
                    writer.writeheader()
                    writer.writerows(rows)
            summary = {"run": index+1, "seed": config.seed, "outcome": result["outcome"],
                       "convergence_time": result["convergence_time"], "connected": result["connected_clients"],
                       "distinct_publishers": result["distinct_active_publishers"],
                       "publisher_broker_pairs": result["active_publisher_broker_pairs"],
                       "mean_hops": result["c4_hops_per_connected_client"]["mean"],
                       "events": result["events_executed"]}
            summaries.append(summary)
            print(json.dumps(summary))
        write_json(out/"campaign.json", {"timing_status": timings.status, "runs": args.runs,
                    "converged": sum(r["outcome"] == "converged" for r in summaries),
                    "convergence_time": describe(r["convergence_time"] for r in summaries if r["convergence_time"] is not None)})
        with (out/"runs.csv").open("w", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list(summaries[0]))
            writer.writeheader()
            writer.writerows(summaries)
        return 0
    except KeyboardInterrupt:
        print("Interrupted. Completed paper runs are saved; continue with --resume.", file=sys.stderr)
        return 130
    except (OSError, ValueError, TypeError) as error:
        parser.exit(2, f"error: {error}\n")


if __name__ == "__main__":
    main()
