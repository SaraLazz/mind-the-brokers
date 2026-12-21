"""CLI: python -m retained_check --check-retained /source/RUN/retained_manifest.json."""
import argparse
import asyncio
import math
import os
from pathlib import Path
import signal
import sys
import tempfile

from .retention import run_check


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=(
        'Retrieve the original retained messages from a previous measurement campaign.'))
    parser.add_argument('--check-retained', type=Path, required=True,
                        help='Existing retained_manifest.json; keep all per-broker records beside it')
    parser.add_argument('--broker-limit', type=int, default=1,
                        help='First N broker records; default 1')
    parser.add_argument('--all-brokers', action='store_true')
    parser.add_argument('--broker-workers', type=int, default=1)
    parser.add_argument('--connection-threads', type=int, default=32)
    parser.add_argument('--timeout', type=float, default=10,
                        help='Per-operation timeout, seconds')
    parser.add_argument('--broker-timeout', type=float, default=900)
    parser.add_argument('--verify-batch-size', type=int, default=10)
    parser.add_argument('--delete-retained', action='store_true',
                        help='Delete only the recorded topics after checking them')
    parser.add_argument('--username')
    parser.add_argument('--password-env')
    parser.add_argument('--output', type=Path, default=Path(__file__).parent / 'results')
    parser.add_argument('--runtime-root', type=Path,
                        default=Path(tempfile.gettempdir()) / 'mqtt-broker-benchmark')
    parser.add_argument('--dry-run', action='store_true',
                        help='Show the check plan without network activity')
    args = parser.parse_args(argv)
    for name in ('broker_limit', 'broker_workers', 'connection_threads',
                 'timeout', 'broker_timeout', 'verify_batch_size'):
        value = getattr(args, name)
        if not math.isfinite(value) or value <= 0:
            parser.error(f'--{name.replace("_", "-")} must be positive')
    if not args.check_retained.is_file():
        parser.error('The retained manifest does not exist')
    if args.password_env and args.password_env not in os.environ:
        parser.error(f'Password environment variable {args.password_env!r} is not set')
    return args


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
        return run_async(run_check(args))
    except (KeyboardInterrupt, asyncio.CancelledError):
        print('Interrupted; connections closed and partial results saved.', flush=True)
        return 130


if __name__ == '__main__':
    raise SystemExit(main())
