"""CLI: python -m broker_benchmark --broker 127.0.0.1:1883 ..."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import ipaddress
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import signal
import sys
import tempfile
from urllib.parse import urlsplit

from .engine import BrokerBenchmark, Settings, SUBSCRIBER_CONNECTION_MODE
from .mqtt_async import ConnectionPool
from .reports import CampaignReports
from .runtime import RunTimer, bounded_map, new_run_id, utc_now, write_json
from .topics import topic_prefix


def endpoint(value, default_port=1883):
    value = value.strip()
    if '://' in value:
        url = urlsplit(value)
        if (url.scheme != 'mqtt' or not url.hostname or url.username is not None
                or url.password is not None or url.path not in ('', '/')):
            raise ValueError(f'Expected an MQTT TCP hostname/IP, not {value!r}')
        host, port = url.hostname, url.port or default_port
    elif value.startswith('['):
        url = urlsplit('mqtt://' + value)
        host, port = url.hostname, url.port or default_port
    elif value.count(':') > 1:
        host, port = str(ipaddress.IPv6Address(value)), default_port
    elif ':' in value:
        host, raw_port = value.rsplit(':', 1)
        port = int(raw_port)
    else:
        host, port = value, default_port
    if not host or not 1 <= port <= 65535 or any(c.isspace() for c in host):
        raise ValueError(f'Invalid endpoint: {value!r}')
    return host.lower(), port


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=(
        'MQTT broker checks: A) SUB/UNSUB cycles; B) publish then retrieve retained messages.'))
    targets = parser.add_mutually_exclusive_group(required=True)
    targets.add_argument('--broker', action='append', help='Hostname/IP or hostname:port; repeatable')
    targets.add_argument('--brokers-file', type=Path, help='One hostname/IP[:port] per line')
    targets.add_argument('--check-retained', type=Path, help='Read an existing retained_manifest.json without republishing')
    targets.add_argument('--resume', type=Path,
                        help='Campaign directory or config.json; restart only unfinished brokers with new seeds')
    parser.add_argument('--port', type=int, default=1883)
    parser.add_argument('--broker-limit', type=int, default=1,
                        help='First N distinct brokers; default 1')
    parser.add_argument('--all-brokers', action='store_true', help='Test the entire supplied list')
    parser.add_argument('--broker-workers', type=int, default=1,
                        help='Brokers tested concurrently; each has its own publisher pool')
    parser.add_argument('--publishers', type=int, default=100)
    parser.add_argument('--cycles', type=int, default=100,
                        help='Total SUB/proof/UNSUB trials on persistent subscriber connections per broker')
    parser.add_argument('--subscriber-workers', type=int, default=1,
                        help='Persistent Test A subscriber connections per broker; default 1')
    parser.add_argument('--subscriber-connect-attempts', type=int, default=5,
                        help='Maximum attempts for initial or lost Test A subscriber connections')
    parser.add_argument('--subscriber-retry-delay', type=float, default=10,
                        help='Seconds between failed subscriber connection attempts and before recovery; default 10')
    parser.add_argument('--connect-concurrency', type=int, default=20,
                        help='Maximum concurrent initial publisher connections per broker')
    parser.add_argument('--connection-threads', type=int, default=32,
                        help='Maximum shared DNS/TCP connection threads across all brokers')
    parser.add_argument('--timeout', type=float, default=10, help='Per-operation timeout, seconds')
    parser.add_argument('--connection-failure-limit', type=int, default=10,
                        help='Abort a broker after N consecutive MQTT connection failures; 0 disables')
    parser.add_argument('--keep-retained', action='store_true',
                        help='Keep B messages and write a manifest for a later duration check')
    parser.add_argument('--delete-retained', action='store_true',
                        help='With --check-retained, delete saved topics after the check')
    parser.add_argument('--broker-timeout', type=float, default=900,
                        help='Workload deadline per broker, excluding bounded cleanup')
    parser.add_argument('--unsubscribe-window', type=float, default=0,
                        help='Optional extra sentinel check after UNSUBACK; default 0 (disabled)')
    parser.add_argument('--cycle-delay', type=float, default=0,
                        help='Additional pause between SUB/UNSUB trials on each persistent subscriber')
    parser.add_argument('--topic-length', type=int, default=40)
    parser.add_argument('--topic-levels', type=int, default=4)
    parser.add_argument('--verify-batch-size', type=int, default=10,
                        help='Topics in each verifier SUBSCRIBE packet')
    parser.add_argument('--payload-bytes', type=int, default=256,
                        help='Exact test payload size in bytes, including run metadata (minimum 128)')
    parser.add_argument('--username')
    parser.add_argument('--password-env', help='Environment variable containing the MQTT password')
    parser.add_argument('--output', type=Path, default=Path(__file__).parent / 'results')
    parser.add_argument('--runtime-root', type=Path,
                        default=Path(tempfile.gettempdir()) / 'mqtt-broker-benchmark')
    parser.add_argument('--dry-run', action='store_true', help='Show the workload without network activity')
    args = parser.parse_args(argv)
    if args.resume:
        from .resume import prepare_resume
        explicit = {value.split('=', 1)[0] for value in (sys.argv[1:] if argv is None else argv)
                    if value.startswith('--')}
        try:
            prepare_resume(args, explicit)
        except (ValueError, OSError, KeyError, TypeError) as error:
            parser.error(str(error))
    for name in ('broker_limit', 'broker_workers', 'publishers', 'cycles', 'subscriber_workers',
                 'subscriber_connect_attempts',
                 'connect_concurrency', 'connection_threads', 'timeout', 'broker_timeout', 'topic_length',
                 'topic_levels', 'verify_batch_size', 'payload_bytes'):
        if not math.isfinite(getattr(args, name)) or getattr(args, name) <= 0:
            parser.error(f'--{name.replace("_", "-")} must be positive')
    if args.topic_levels > args.topic_length:
        parser.error('--topic-levels must not exceed --topic-length')
    if (not math.isfinite(args.cycle_delay) or not math.isfinite(args.unsubscribe_window)
            or not math.isfinite(args.subscriber_retry_delay)
            or min(args.cycle_delay, args.unsubscribe_window, args.subscriber_retry_delay) < 0):
        parser.error('Delay and observation window must not be negative')
    if args.payload_bytes < 128:
        parser.error('--payload-bytes must be at least 128')
    if args.connection_failure_limit < 0:
        parser.error('--connection-failure-limit must not be negative')
    if args.delete_retained and not args.check_retained:
        parser.error('--delete-retained requires --check-retained')
    if args.check_retained:
        if args.keep_retained:
            parser.error('--keep-retained applies to a new campaign, not a retained check')
        if not args.check_retained.is_file():
            parser.error('The retained manifest does not exist')
    if args.password_env and args.password_env not in os.environ:
        parser.error(f'Password environment variable {args.password_env!r} is not set')
    if args.check_retained:
        args.endpoints = []
        return args
    if args.resume:
        return args
    try:
        lines = args.broker or args.brokers_file.read_text().splitlines()
        args.endpoints = list(dict.fromkeys(endpoint(line, args.port) for line in lines
                                            if line.strip() and not line.lstrip().startswith('#')))
    except (ValueError, OSError) as error:
        parser.error(str(error))
    if not args.endpoints:
        parser.error('The broker list is empty')
    if not args.all_brokers:
        args.endpoints = args.endpoints[:args.broker_limit]
    return args


async def run(args):
    if args.check_retained:
        from .retention import run_check
        return await run_check(args)
    timer = RunTimer()
    settings = Settings(**{key: getattr(args, key) for key in asdict(Settings())})
    run_id = new_run_id()
    topic_seed = secrets.token_hex(32)
    active_brokers = min(args.broker_workers, len(args.endpoints))
    plan = dict(schema_version=3, run_id=run_id, started_at=timer.started_at,
                subscriber_connection_mode=SUBSCRIBER_CONNECTION_MODE,
                topic_seed=topic_seed, topic_namespace=topic_prefix(run_id),
                settings=asdict(settings), brokers=args.endpoints,
                broker_workers=active_brokers, connection_threads=args.connection_threads,
                total_cycles=len(args.endpoints)*settings.cycles,
                topics_per_broker=settings.publishers + settings.cycles,
                topic_subscriptions_per_broker=settings.publishers + settings.cycles,
                retained_publications_per_broker=settings.publishers,
                total_retained_publications=len(args.endpoints)*settings.publishers,
                optional_unsubscribe_probe=bool(settings.unsubscribe_window),
                effective_publisher_connect_concurrency=min(settings.connect_concurrency,
                    settings.connection_failure_limit) if settings.connection_failure_limit else settings.connect_concurrency,
                maximum_simultaneous_publishers=active_brokers*settings.publishers,
                maximum_subscriber_workers=active_brokers*settings.subscriber_workers)
    if args.resume:
        plan.update(args.resume_info)
    if args.dry_run:
        print(json.dumps(plan, indent=2))
        return 0
    if args.resume and not args.endpoints:
        print('All brokers already have a final result; no connections opened.', flush=True)
        return 0
    check_capacity(active_brokers * (settings.publishers + min(settings.subscriber_workers, settings.cycles) + 1))
    # asyncio.to_thread() opens Paho's blocking DNS/TCP connections here.
    # MQTT reads/writes and ACK callbacks stay on the existing socket loop.
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(
        max_workers=args.connection_threads, thread_name_prefix='mqtt-connect'))
    connection_pool = ConnectionPool(args.connection_threads)
    runtime = (args.runtime_root / run_id).resolve()
    destination = (args.output / run_id).resolve()
    runtime.mkdir(parents=True)
    write_json(runtime / 'config.json', plan)
    if settings.keep_retained:
        write_json(runtime / 'retained_manifest.json', dict(schema_version=1, source_run_id=run_id,
                   created_at=utc_now(), broker_files='broker-*/retained.json'))
    print(f'Brokers: {len(args.endpoints)}; parallel brokers: {active_brokers}; '
          f'{settings.publishers} publishers + {settings.cycles} SUB/UNSUB trials per broker '
          f'on {settings.subscriber_workers} persistent subscriber(s)', flush=True)
    print(f'Operation timeout: {settings.timeout:g}s; subscriber workers: {settings.subscriber_workers}; '
          f'parallel publisher connections: {settings.connect_concurrency}; '
          f'connection thread pool: {args.connection_threads}', flush=True)
    print(f'Live files: {runtime}\nFinal results: {destination}', flush=True)
    if args.resume:
        print(f'Resuming {len(args.endpoints)} unfinished brokers; '
              f'{args.resume_info["previously_finalized_brokers"]} finalized brokers skipped. '
              'New seed and topic namespace for this segment.', flush=True)
    reports = CampaignReports(runtime, len(args.endpoints))
    active = {}
    password = os.environ.get(args.password_env) if args.password_env else None
    interrupted = False

    async def one(item):
        number, (host, port) = item
        folder = runtime / f'broker-{number:05}'
        benchmark = BrokerBenchmark(host, port, settings, run_id, folder, args.username, password,
                                    connection_pool=connection_pool, topic_seed=topic_seed)
        active[number] = benchmark
        print(f'[{number}/{len(args.endpoints)}] Starting {host}:{port}', flush=True)
        try:
            summary = await benchmark.run()
            count = summary['cycle_counts'].get('ok', 0)
            print(f'[{number}] {host}:{port}: publishers={summary["publisher_connections"]}/{settings.publishers}, '
                  f'retained={summary["publishers_with_retained_verified"]}/{settings.publishers}, '
                  f'cycles={count}/{settings.cycles}, passed={summary["passed"]}; outcome={summary["outcome"]}', flush=True)
        finally:
            active.pop(number, None)
            summary_file = folder / 'summary.json'
            if summary_file.exists():
                result = json.loads(summary_file.read_text())
                result['folder'] = folder.name
                reports.append(result)

    async def progress():
        while True:
            await asyncio.sleep(5)
            print(f'Active brokers: {len(active)}/{active_brokers}; '
                  f'completed: {len(reports.results)}/{len(args.endpoints)}; '
                  f'results: {dict(reports.counts)}', flush=True)
    monitor = asyncio.create_task(progress())
    try:
        await bounded_map(enumerate(args.endpoints, 1), active_brokers, one)
    except asyncio.CancelledError:
        interrupted = True
        raise
    finally:
        monitor.cancel()
        await asyncio.gather(monitor, return_exceptions=True)
        results = sorted(reports.results, key=lambda r: r['folder'])
        aggregate = dict(plan=plan, interrupted=interrupted, brokers_completed=len(results),
                         brokers_not_completed=len(args.endpoints)-len(results),
                         statuses=dict(reports.counts), results=results, **timer.snapshot())
        from .resume import FINAL_OUTCOMES
        previous = plan.get('previously_finalized_brokers', 0)
        aggregate['campaign_finalized_brokers'] = previous + sum(r['outcome'] in FINAL_OUTCOMES for r in results)
        aggregate['campaign_remaining_brokers'] = plan.get('campaign_total_brokers', len(args.endpoints)) \
            - aggregate['campaign_finalized_brokers']
        write_json(runtime / 'summary.json', aggregate)
        if runtime != destination:
            shutil.copytree(runtime, destination, dirs_exist_ok=True)
        print(f'Saved: {destination / "summary.json"}', flush=True)
        print(f'Campaign duration: {aggregate["elapsed_seconds"]:.3f} seconds', flush=True)
    return 0 if len(results) == len(args.endpoints) and all(r['passed'] for r in results) else 2


def check_capacity(sockets):
    if sys.platform == 'win32':
        if sockets > 480:
            raise ValueError('This parallelism exceeds the Windows selector capacity. Use the Linux Docker container.')
    else:
        import resource
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and soft < sockets + 128:
            raise ValueError(f'Open-file limit {soft} is too low: allow at least {sockets + 128}; '
                             'the Docker Compose file configures 65536.')


def run_async(coro):
    # Paho's socket integration needs add_reader/add_writer on Windows.
    # Prefer an explicit loop factory on Python 3.11+; preserve 3.10 support.
    async def supervised():
        loop = asyncio.get_running_loop()
        if sys.platform != 'win32':
            loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
        try:
            return await coro
        finally:
            if sys.platform != 'win32':
                loop.remove_signal_handler(signal.SIGTERM)
    if sys.platform == 'win32':
        if hasattr(asyncio, 'Runner'):
            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
                return runner.run(supervised())
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(supervised())


def main():
    args = arguments()
    try:
        return run_async(run(args))
    except (KeyboardInterrupt, asyncio.CancelledError):
        print('Interrupted; connections closed and partial results saved.', flush=True)
        return 130


if __name__ == '__main__':
    raise SystemExit(main())
