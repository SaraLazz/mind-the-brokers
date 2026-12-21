"""Check the original retained messages later, without refreshing them."""
import asyncio
import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil

from .helpers import write_csv
from .mqtt_async import AsyncMQTT, ConnectionPool
from .runtime import RunTimer, bounded_map, new_run_id, utc_now, write_json
from .helpers import topic_prefix


def load_manifest(path):
    path = Path(path).resolve()
    manifest = json.loads(path.read_text(encoding='utf-8'))
    if manifest.get('schema_version') != 1 or manifest.get('broker_files') != 'broker-*/retained.json':
        raise ValueError('Unsupported retained manifest')
    files = sorted(path.parent.glob('broker-*/retained.json'))
    if not files:
        raise ValueError('No per-broker retained records found beside the manifest')
    return path, manifest, files


def read_source(path, source_run_id):
    data = json.loads(path.read_text(encoding='utf-8'))
    if data.get('source_run_id') != source_run_id or not data.get('host'):
        raise ValueError(f'Invalid retained source: {path}')
    if not 1 <= int(data['port']) <= 65535:
        raise ValueError('Invalid retained broker port')
    topics = set()
    for record in data['records']:
        payload = base64.b64decode(record['payload_base64'], validate=True)
        topic = record['topic']
        if (hashlib.sha256(payload).hexdigest() != record['payload_sha256'] or
                not topic.startswith((topic_prefix(source_run_id), f'mqtt-benchmark/{source_run_id}/')) or
                '#' in topic or '+' in topic or topic in topics):
            raise ValueError(f'Invalid retained topic or payload: {path}')
        topics.add(topic)
    return data


def age_seconds(record):
    since = record.get('baseline_observed_at') or record['published_at']
    return round((datetime.now(timezone.utc)-datetime.fromisoformat(since)).total_seconds(), 3)


async def delete_saved(client, rows, cleanup):
    cleanup['requested'] = len(rows)
    acknowledged = set()
    try:
        await client.connect()
        slots = asyncio.Semaphore(10)
        async def remove(row):
            async with slots:
                try:
                    await client.publish(row['topic'], b'', retain=True)
                    acknowledged.add(row['topic'])
                except Exception as error:
                    cleanup['failed'].append(dict(topic=row['topic'], error=str(error)))
        await asyncio.gather(*(remove(row) for row in rows))
    except Exception as error:
        cleanup['failed'] = [dict(topic=row['topic'], error=str(error)) for row in rows]
    finally:
        cleanup['acknowledged'] = len(acknowledged)
        accounted = acknowledged | {r['topic'] for r in cleanup['failed']}
        cleanup['failed'].extend(dict(topic=row['topic'], error='Deletion was not confirmed')
                                for row in rows if row['topic'] not in accounted)
        await client.close()


async def check_source(source, args, run_id, folder, pool, password):
    folder.mkdir(parents=True)
    host, port = source['host'], source['port']
    endpoint = f'[{host}]:{port}' if ':' in host else f'{host}:{port}'
    token = hashlib.sha256(f'{run_id}:{endpoint}'.encode()).hexdigest()[:16]
    client = AsyncMQTT(host, port, f'rc{token}', args.timeout, args.username, password)
    client.connection_pool = pool
    rows = [dict(topic=r['topic'], baseline_verified=bool(r['baseline_verified']),
                 age_seconds=age_seconds(r), status='unverified', retained_flag=None,
                 payload_matches=False, checked_at=None) for r in source['records']]
    cleanup = dict(requested=0, acknowledged=0, failed=[])
    connection_error = None
    outcome = 'completed'
    try:
        if rows:
            await client.connect()
        for start in range(0, len(rows), args.verify_batch_size):
            batch = rows[start:start+args.verify_batch_size]
            records = source['records'][start:start+args.verify_batch_size]
            futures = [client.expect(row['topic']) for row in batch]
            try:
                await client.subscribe([row['topic'] for row in batch])
                async def verify(row, record, future):
                    try:
                        message = await asyncio.wait_for(future, args.timeout)
                        matches = message.payload == base64.b64decode(record['payload_base64'])
                        row.update(retained_flag=bool(message.retain), payload_matches=matches,
                                   payload_sha256=hashlib.sha256(message.payload).hexdigest())
                        row['status'] = ('not_retained' if not message.retain else
                                         'different_payload' if not matches else 'present')
                    except asyncio.TimeoutError:
                        row['status'] = 'missing'
                    except Exception as error:
                        row.update(status='unverified', error=f'{type(error).__name__}: {error}')
                    finally:
                        row.update(checked_at=utc_now(), age_seconds=age_seconds(record))
                await asyncio.gather(*(verify(*item) for item in zip(batch, records, futures)))
            except Exception as error:
                for row in batch:
                    row.update(status='subscribe_failed', error=f'{type(error).__name__}: {error}',
                               checked_at=utc_now())
            finally:
                for future in futures:
                    future.cancel()
    except asyncio.CancelledError:
        outcome = 'interrupted'
        raise
    except Exception as error:
        connection_error = f'{type(error).__name__}: {error}'
        for row in rows:
            if row['status'] == 'unverified':
                row.update(status='unreachable', error=connection_error, checked_at=utc_now())
    finally:
        try:
            await client.close()
            # This is the only publishing operation in the check, and is opt-in.
            if args.delete_retained and rows:
                cleaner = AsyncMQTT(host, port, f'rd{token}', args.timeout, args.username, password)
                cleaner.connection_pool = pool
                await delete_saved(cleaner, rows, cleanup)
        except asyncio.CancelledError:
            outcome = 'interrupted'
            raise
        finally:
            counts = Counter(row['status'] for row in rows)
            baseline = [row for row in rows if row['baseline_verified']]
            summary = dict(endpoint=endpoint, outcome=outcome, records=len(rows), baseline_expected=len(baseline),
                           baseline_present=sum(row['status']=='present' for row in baseline),
                           present=counts['present'], statuses=dict(counts), connection_error=connection_error,
                           cleanup=cleanup, checked_at=utc_now(), folder=folder.name)
            summary['passed'] = (outcome == 'completed' and bool(baseline)
                                 and summary['baseline_present'] == len(baseline))
            write_csv(folder / 'retention_topics.csv', rows)
            write_json(folder / 'summary.json', summary)
    return summary


async def run_check(args):
    from .helpers import check_capacity
    timer = RunTimer()
    manifest_path, manifest, sources = load_manifest(args.check_retained)
    if not args.all_brokers:
        sources = sources[:args.broker_limit]
    workers = min(args.broker_workers, len(sources))
    plan = dict(mode='retained_check', run_id=new_run_id('check-'), started_at=timer.started_at,
                source_run_id=manifest['source_run_id'], source_manifest=str(manifest_path),
                brokers=len(sources), broker_workers=workers, timeout=args.timeout,
                connection_threads=args.connection_threads, delete_retained=args.delete_retained,
                republishes_messages=False)
    if args.dry_run:
        print(json.dumps(plan, indent=2))
        return 0
    check_capacity(workers * 2)
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(
        max_workers=args.connection_threads, thread_name_prefix='mqtt-retention'))
    pool = ConnectionPool(args.connection_threads)
    runtime = (args.runtime_root / plan['run_id']).resolve()
    destination = (args.output / plan['run_id']).resolve()
    runtime.mkdir(parents=True)
    write_json(runtime / 'config.json', plan)
    password = os.environ.get(args.password_env) if args.password_env else None
    results, interrupted = [], False
    print(f'Retained check of {len(sources)} brokers; source run: {manifest["source_run_id"]}', flush=True)
    print(f'Live files: {runtime}\nFinal results: {destination}', flush=True)
    async def one(item):
        number, source_path = item
        source = read_source(source_path, manifest['source_run_id'])
        folder = runtime / f'broker-{number:05}'
        try:
            result = await asyncio.wait_for(check_source(source, args, plan['run_id'], folder, pool, password),
                                            args.broker_timeout)
            print(f'[{number}] {result["endpoint"]}: baseline retained '
                  f'{result["baseline_present"]}/{result["baseline_expected"]}; {result["statuses"]}', flush=True)
        except asyncio.TimeoutError:
            path = folder / 'summary.json'
            if path.exists():
                partial = json.loads(path.read_text())
                partial.update(outcome='timeout', passed=False)
                write_json(path, partial)
        finally:
            path = folder / 'summary.json'
            if path.exists():
                result = json.loads(path.read_text())
                results.append(result)
                with (runtime / 'results.jsonl').open('a') as stream:
                    stream.write(json.dumps(result)+'\n')
                write_json(runtime / 'progress.json', dict(completed=len(results), total=len(sources)))
    try:
        await bounded_map(enumerate(sources, 1), workers, one)
    except asyncio.CancelledError:
        interrupted = True
        raise
    finally:
        baseline_expected = sum(r['baseline_expected'] for r in results)
        baseline_present = sum(r['baseline_present'] for r in results)
        passed = (not interrupted and len(results)==len(sources) and baseline_expected>0
                  and baseline_expected==baseline_present and all(r['outcome']=='completed' for r in results))
        summary = dict(plan=plan, interrupted=interrupted, brokers_completed=len(results),
                       brokers_not_completed=len(sources)-len(results),
                       baseline_expected=baseline_expected, baseline_present=baseline_present,
                       passed=passed, results=results, **timer.snapshot())
        write_json(runtime / 'summary.json', summary)
        write_csv(runtime / 'summary.csv', [dict(endpoint=r['endpoint'], records=r['records'],
                  baseline_expected=r['baseline_expected'], baseline_present=r['baseline_present'],
                  present=r['present'], missing=r['statuses'].get('missing',0),
                  unreachable=r['statuses'].get('unreachable',0), passed=r['passed'],
                  cleanup_failures=len(r['cleanup']['failed'])) for r in results])
        if runtime != destination:
            shutil.copytree(runtime, destination, dirs_exist_ok=True)
        print(f'Saved: {destination / "summary.json"}', flush=True)
        print(f'Retained-check duration: {summary["elapsed_seconds"]:.3f} seconds', flush=True)
    return 0 if passed else 2
