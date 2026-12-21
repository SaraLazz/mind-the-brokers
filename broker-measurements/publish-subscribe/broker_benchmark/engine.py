"""Two per-broker checks: SUB/UNSUB cycles and retained-message retrieval."""
import asyncio
import base64
from collections import Counter
import csv
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics
import time

from .mqtt_async import AsyncMQTT, MQTTError
from .topics import broker_seed, generate_topics, topic_prefix
from .runtime import utc_now, write_json


SUBSCRIBER_CONNECTION_MODE = 'persistent'


class ConnectionFailureLimit(MQTTError):
    pass


@dataclass
class Settings:
    publishers: int = 100
    cycles: int = 100
    subscriber_workers: int = 1
    subscriber_connect_attempts: int = 5
    subscriber_retry_delay: float = 10.0
    connect_concurrency: int = 20
    timeout: float = 10.0
    broker_timeout: float = 900.0
    unsubscribe_window: float = 0.0
    cycle_delay: float = 0.0
    topic_length: int = 40
    topic_levels: int = 4
    verify_batch_size: int = 10
    payload_bytes: int = 256
    connection_failure_limit: int = 10
    keep_retained: bool = False


def latency(values):
    values = sorted(values)
    if not values:
        return dict(samples=0, min_ms=None, mean_ms=None, p50_ms=None, p95_ms=None, max_ms=None)
    return dict(samples=len(values), min_ms=round(values[0], 3),
                mean_ms=round(statistics.mean(values), 3),
                p50_ms=round(statistics.median(values), 3),
                p95_ms=round(values[min(len(values)-1, int(.95 * len(values)))], 3),
                max_ms=round(values[-1], 3))


def write_csv(path, rows):
    if not rows:
        Path(path).write_text('')
        return
    columns = list(dict.fromkeys(key for row in rows for key in row))
    with Path(path).open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


class BrokerBenchmark:
    def __init__(self, host, port, settings, run_id, output, username=None, password=None,
                 connection_pool=None, topic_seed=None):
        self.host, self.port, self.cfg = host, port, settings
        self.endpoint = f'{host}:{port}'
        self.run_id, self.output = run_id, Path(output)
        self.output.mkdir(parents=True, exist_ok=True)
        self.prefix = hashlib.sha256(f'{run_id}:{self.endpoint}'.encode()).hexdigest()[:10]
        self.username, self.password = username, password
        self.connection_pool = connection_pool
        self.topic_seed = topic_seed or run_id
        self.topics = generate_topics(self.topic_seed, self.endpoint, settings.publishers + settings.cycles,
                                      settings.topic_length, settings.topic_levels, namespace=run_id)
        (self.output / 'topics.json').write_text(json.dumps(dict(
            namespace=topic_prefix(run_id), broker_seed=broker_seed(self.topic_seed, self.endpoint),
            publisher_topics=self.topics[:settings.publishers],
            cycle_topics=self.topics[settings.publishers:]), indent=2))
        self.events = (self.output / 'events.jsonl').open('w')
        self.sessions = []
        self.publishers = [None] * settings.publishers
        self.publisher_stats = [dict(publisher=i + 1, connected=False, attempts=0,
                                     pubacks=0, deliveries=0, first_puback=False,
                                     retained_verified=False, retained_flag=None,
                                     retained_payload_matches=False, errors=0)
                                for i in range(settings.publishers)]
        self.cycle_rows = []
        self.subscriber_stats = []
        self.pub_latencies, self.delivery_latencies = [], []
        self.last_payloads = {}
        self.sent_payloads = {}
        self.published_at = {}
        self.publication_started = {}
        self.stop = asyncio.Event()
        self.gate = asyncio.Event()
        self.connected_events = [asyncio.Event() for _ in self.publishers]
        self.first_events = [asyncio.Event() for _ in self.publishers]
        opening_limit = min(settings.connect_concurrency, settings.connection_failure_limit) \
            if settings.connection_failure_limit else settings.connect_concurrency
        self.connect_slots = asyncio.Semaphore(opening_limit)
        self.connection_attempts = 0
        self.connection_successes = 0
        self.consecutive_connection_failures = 0
        self.connection_attempts_since_success = 0
        self.connection_budget = asyncio.Event()
        self.connection_budget.set()
        self.abort_connections = asyncio.Event()
        self.jobs = []
        self.publisher_peak = 0
        self.started = time.monotonic()

    def event(self, kind, **data):
        self.events.write(json.dumps(dict(timestamp_utc=datetime.now(timezone.utc).isoformat(),
                                          elapsed_seconds=round(time.monotonic() - self.started, 6),
                                          kind=kind, **data)) + '\n')
        self.events.flush()

    def session(self, name):
        session = AsyncMQTT(self.host, self.port, f'mb{self.prefix}{name}', self.cfg.timeout,
                            self.username, self.password)
        session.connection_pool = self.connection_pool
        self.sessions.append(session)
        return session

    async def connect(self, session):
        while (self.cfg.connection_failure_limit and
               self.connection_attempts_since_success >= self.cfg.connection_failure_limit
               and not self.abort_connections.is_set()):
            await self.connection_budget.wait()
        if self.abort_connections.is_set():
            raise ConnectionFailureLimit('Connection failure limit already reached')
        self.connection_attempts += 1
        self.connection_attempts_since_success += 1
        if self.connection_attempts_since_success == self.cfg.connection_failure_limit:
            self.connection_budget.clear()
        try:
            await session.connect()
        except Exception:
            self.consecutive_connection_failures += 1
            if (self.cfg.connection_failure_limit and
                    self.consecutive_connection_failures >= self.cfg.connection_failure_limit):
                self.abort_connections.set()
                self.connection_budget.set()
            raise
        else:
            self.connection_successes += 1
            self.consecutive_connection_failures = 0
            self.connection_attempts_since_success = 0
            self.connection_budget.set()

    async def guarded_workload(self):
        workload = asyncio.create_task(self.workload())
        abort = asyncio.create_task(self.abort_connections.wait())
        try:
            done, _ = await asyncio.wait([workload, abort], return_when=asyncio.FIRST_COMPLETED)
            if abort in done and self.abort_connections.is_set():
                raise ConnectionFailureLimit(
                    f'Aborted after {self.cfg.connection_failure_limit} consecutive MQTT connection failures')
            await workload
        finally:
            workload.cancel()
            abort.cancel()
            await asyncio.gather(workload, abort, return_exceptions=True)

    def payload(self, role, index, sequence):
        data = dict(run=self.run_id, role=role, index=index, sequence=sequence, padding='')
        raw = json.dumps(data, separators=(',', ':')).encode()
        if len(raw) > self.cfg.payload_bytes:
            raise ValueError('Payload size is too small for benchmark metadata')
        data['padding'] = 'x' * (self.cfg.payload_bytes - len(raw))
        return json.dumps(data, separators=(',', ':')).encode()

    async def subscribe_verifier(self, session, topics):
        # Do not confuse a broker's maximum packet size with its ability to
        # handle independent publishers: keep verifier SUB packets small.
        for start in range(0, len(topics), self.cfg.verify_batch_size):
            batch = topics[start:start + self.cfg.verify_batch_size]
            codes = await session.subscribe(batch)
            self.event('retained_subscribe', topics=batch, suback=True, suback_codes=codes)

    async def publisher_job(self, index):
        stats = self.publisher_stats[index]
        publisher = self.session(f'p{index:03}')
        self.publishers[index] = publisher
        connected = False
        try:
            queued = time.monotonic()
            async with self.connect_slots:
                stats['connect_queue_ms'] = round((time.monotonic() - queued) * 1000, 3)
                started = time.monotonic()
                await self.connect(publisher)
            stats['connect_ms'] = round((time.monotonic() - started) * 1000, 3)
            stats['connected'] = connected = True
            self.publisher_peak = max(self.publisher_peak, sum(
                bool(session and session.client.is_connected()) for session in self.publishers))
            self.event('publisher_connect', publisher=index + 1, ok=True,
                       connect_ms=stats['connect_ms'], active_publishers=sum(
                           bool(s and s.client.is_connected()) for s in self.publishers))
        except Exception as error:
            stats.update(errors=1, connect_error=f'{type(error).__name__}: {error}')
            self.event('publisher_connect', publisher=index + 1, ok=False, error=stats['connect_error'])
        finally:
            self.connected_events[index].set()
        if not connected:
            self.first_events[index].set()
            await publisher.close()
            return
        try:
            await self.gate.wait()
            # B publishes exactly once per topic. Keep these connections open
            # so A can also use them for its non-retained verification messages.
            topic = self.topics[index]
            payload = self.payload('publisher', index + 1, 1)
            self.sent_payloads[topic] = payload
            self.published_at[topic] = utc_now()
            stats['attempts'] += 1
            started = self.publication_started[topic] = time.monotonic()
            row = dict(publisher=index + 1, topic=topic, ok=False, puback=False)
            try:
                await publisher.publish(topic, payload, retain=True)
                row.update(ok=True, puback=True, puback_ms=round((time.monotonic()-started)*1000, 3))
                stats['pubacks'] += 1
                stats['first_puback'] = True
                self.last_payloads[topic] = payload
                self.pub_latencies.append(row['puback_ms'])
            except Exception as error:
                row['error'] = f'{type(error).__name__}: {error}'
                stats['errors'] += 1
            finally:
                self.event('retained_publish', **row)
                self.first_events[index].set()
            await self.stop.wait()
        finally:
            self.first_events[index].set()
            await publisher.close()

    async def verify_retained(self):
        indices = [i for i, stats in enumerate(self.publisher_stats) if stats['first_puback']]
        if not indices:
            return
        verifier = self.session('retained')
        # Observe the actual flag and payload, including incorrect deliveries,
        # so failures are recorded explicitly rather than just timing out.
        waits = {i: verifier.expect(self.topics[i]) for i in indices}
        try:
            await self.connect(verifier)
            await self.subscribe_verifier(verifier, [self.topics[i] for i in indices])
            async def verify(index, future):
                stats = self.publisher_stats[index]
                row = dict(publisher=index + 1, topic=self.topics[index], ok=False,
                           retained_flag=None, payload_matches=False)
                try:
                    message = await asyncio.wait_for(future, self.cfg.timeout)
                    matches = message.payload == self.last_payloads[self.topics[index]]
                    stats.update(retained_flag=bool(message.retain), retained_payload_matches=matches)
                    row.update(retained_flag=bool(message.retain), payload_matches=matches,
                               payload_sha256=hashlib.sha256(message.payload).hexdigest())
                    if not message.retain:
                        raise MQTTError('Retrieval did not have the retained flag')
                    if not matches:
                        raise MQTTError('Retained payload differs from the expected payload')
                    stats['retained_verified'] = True
                    stats['retained_observed_at'] = utc_now()
                    stats['deliveries'] += 1
                    elapsed = round((time.monotonic()-self.publication_started[self.topics[index]])*1000, 3)
                    row.update(ok=True, delivery_ms=elapsed)
                    self.delivery_latencies.append(elapsed)
                except Exception as error:
                    row['error'] = f'{type(error).__name__}: {error}'
                finally:
                    self.event('retained_delivery', **row)
            await asyncio.gather(*(verify(i, future) for i, future in waits.items()))
        except Exception as error:
            self.event('retained_verifier', ok=False, error=f'{type(error).__name__}: {error}')
        finally:
            for future in waits.values():
                future.cancel()
            await verifier.close()

    def probe_publisher(self, index):
        available = [s for s in self.publishers if s is not None and s.client.is_connected()]
        if not available:
            raise MQTTError('No connected publisher available for the subscription proof')
        return available[index % len(available)]

    async def cycle(self, index, worker, subscriber):
        topic = self.topics[self.cfg.publishers + index]
        row = dict(cycle=index + 1, worker=worker, client_id=subscriber.client_id,
                   topic=topic, ok=False,
                   connection_attempted=False, connection_reused=True,
                   connected=True, suback=False,
                   proof_puback=False, received=False, unsuback=False,
                   received_after_unsubscribe=False, phase='subscribe')
        started = time.monotonic()
        expected = sentinel = None
        cancelled = False
        try:
            t = time.monotonic()
            codes = await subscriber.subscribe([topic])
            row.update(suback=True, suback_codes=codes, subscribe_ms=round((time.monotonic()-t)*1000, 3))
            payload = self.payload('cycle-proof', index + 1, 1)
            expected = subscriber.expect(topic, payload, retained=False)
            row['phase'] = 'proof_publish'
            t = time.monotonic()
            await self.probe_publisher(index).publish(topic, payload, retain=False)
            row['proof_puback'] = True
            row['phase'] = 'proof_delivery'
            await asyncio.wait_for(expected, self.cfg.timeout)
            row.update(received=True, proof_delivery_ms=round((time.monotonic()-t)*1000, 3))
            row['phase'] = 'unsubscribe'
            t = time.monotonic()
            codes = await subscriber.unsubscribe(topic)
            row.update(unsuback=True, unsuback_codes=codes, unsubscribe_ms=round((time.monotonic()-t)*1000, 3))
            if self.cfg.unsubscribe_window:
                row['phase'] = 'unsubscribe_check'
                after = self.payload('after-unsubscribe', index + 1, 2)
                sentinel = subscriber.expect(topic, after)
                await self.probe_publisher(index).publish(topic, after, retain=False)
                try:
                    await asyncio.wait_for(sentinel, self.cfg.unsubscribe_window)
                    row['received_after_unsubscribe'] = True
                    raise MQTTError('Message received after UNSUBACK')
                except asyncio.TimeoutError:
                    pass
            row.update(ok=True, phase='complete')
        except asyncio.CancelledError:
            cancelled = True
            row['error'] = 'CancelledError: subscriber trial interrupted'
            raise
        except Exception as error:
            row['error'] = f'{type(error).__name__}: {error}'
        finally:
            if expected is not None:
                expected.cancel()
            if sentinel is not None:
                sentinel.cancel()
            # A failed proof must not leave its topic subscribed while the
            # same connection proceeds to another trial. Cleanup does not
            # promote the failed trial to a success.
            if not cancelled and not row['unsuback'] and subscriber.client.is_connected():
                try:
                    await subscriber.unsubscribe(topic)
                    row['cleanup_unsuback'] = True
                except Exception as error:
                    row['cleanup_error'] = f'{type(error).__name__}: {error}'
            row['total_ms'] = round((time.monotonic()-started)*1000, 3)
            self.cycle_rows.append(row)
            self.event('cycle', **row)
        return row

    async def connect_subscriber(self, number, stats):
        for attempt in range(1, self.cfg.subscriber_connect_attempts + 1):
            # A recovery also waits before its first attempt. An initial
            # connection starts immediately; later attempts are paced alike.
            if stats['connections'] or attempt > 1:
                await asyncio.sleep(self.cfg.subscriber_retry_delay)
            subscriber = self.session(f's{number:03}')
            stats['connection_attempts'] += 1
            started = time.monotonic()
            try:
                await self.connect(subscriber)
            except asyncio.CancelledError:
                await subscriber.close()
                raise
            except Exception as error:
                detail = dict(attempt=attempt, error=f'{type(error).__name__}: {error}')
                stats['connection_errors'].append(detail)
                self.event('subscriber_connect', worker=number, client_id=subscriber.client_id,
                           ok=False, **detail)
                await subscriber.close()
            else:
                stats.update(connected=True, disconnected=False, error=None,
                             connections=stats['connections'] + 1)
                self.event('subscriber_connect', worker=number, client_id=subscriber.client_id,
                           ok=True, attempt=attempt,
                           connect_ms=round((time.monotonic()-started)*1000, 3))
                return subscriber
        stats['error'] = (f'Subscriber failed after {self.cfg.subscriber_connect_attempts} connection attempts: '
                          + stats['connection_errors'][-1]['error'])
        return None

    async def close_subscriber(self, subscriber, stats):
        try:
            await subscriber.close()
        except Exception as error:
            stats['error'] = f'{type(error).__name__}: {error}'
        closed = subscriber.is_closed
        stats['disconnected'] = closed
        stats['disconnections'] += int(closed)
        if not closed:
            stats['error'] = stats['error'] or 'Subscriber socket did not close'
        self.event('subscriber_disconnect', worker=stats['worker'],
                   client_id=subscriber.client_id, ok=closed)
        return closed

    async def subscriber_worker(self, number, queue):
        stats = dict(worker=number, connected=False, disconnected=False,
                     connections=0, disconnections=0, connection_attempts=0,
                     connection_errors=[], cycles=0, error=None)
        self.subscriber_stats.append(stats)
        subscriber = None
        try:
            while not queue.empty():
                if subscriber is not None and not subscriber.client.is_connected():
                    closed = await self.close_subscriber(subscriber, stats)
                    subscriber = None
                    if not closed:
                        break
                if subscriber is None:
                    subscriber = await self.connect_subscriber(number, stats)
                    if subscriber is None:
                        break
                try:
                    index = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                try:
                    row = await self.cycle(index, number, subscriber)
                finally:
                    stats['cycles'] += 1
                    queue.task_done()
                if row.get('cleanup_error'):
                    closed = await self.close_subscriber(subscriber, stats)
                    subscriber = None
                    if not closed:
                        break
                if self.cfg.cycle_delay:
                    await asyncio.sleep(self.cfg.cycle_delay)
        finally:
            if subscriber is not None:
                await self.close_subscriber(subscriber, stats)

    async def workload(self):
        self.jobs = [asyncio.create_task(self.publisher_job(i)) for i in range(self.cfg.publishers)]
        await asyncio.gather(*(event.wait() for event in self.connected_events))
        self.gate.set()
        await asyncio.gather(*(event.wait() for event in self.first_events))
        queue = asyncio.Queue()
        for index in range(self.cfg.cycles):
            queue.put_nowait(index)
        workers = [asyncio.create_task(self.subscriber_worker(i + 1, queue))
                   for i in range(min(self.cfg.subscriber_workers, self.cfg.cycles))]
        # The only B subscriber starts after publication/PUBACK. Its retrieval
        # may run alongside A, which uses a disjoint set of topics.
        retained = asyncio.create_task(self.verify_retained())
        self.jobs.extend([*workers, retained])
        try:
            await asyncio.gather(*workers, retained)
        finally:
            self.stop.set()
        results = await asyncio.gather(*self.jobs[:self.cfg.publishers], return_exceptions=True)
        for i, result in enumerate(results):
            if isinstance(result, BaseException):
                self.publisher_stats[i]['errors'] += 1
                self.publisher_stats[i]['task_error'] = str(result)

    async def cleanup(self):
        topics = [self.topics[i] for i, stats in enumerate(self.publisher_stats) if stats['attempts']]
        if not topics:
            return dict(requested=0, acknowledged=0, failed=[])
        cleaner = self.session('clean')
        failures = []
        try:
            await cleaner.connect()
            slots = asyncio.Semaphore(10)
            async def remove(topic):
                async with slots:
                    try:
                        await cleaner.publish(topic, b'', retain=True)
                        self.event('retained_cleanup', topic=topic, acknowledged=True)
                    except Exception as error:
                        failures.append(dict(topic=topic, error=f'{type(error).__name__}: {error}'))
                        self.event('retained_cleanup', topic=topic, acknowledged=False,
                                   error=failures[-1]['error'])
            await asyncio.gather(*(remove(topic) for topic in topics))
        except Exception as error:
            failures = [dict(topic=t, error=f'{type(error).__name__}: {error}') for t in topics]
        finally:
            await cleaner.close()
        return dict(requested=len(topics), acknowledged=len(topics)-len(failures), failed=failures)

    def save_retained(self):
        records = []
        for index, stats in enumerate(self.publisher_stats):
            topic = self.topics[index]
            if topic not in self.sent_payloads:
                continue
            payload = self.sent_payloads[topic]
            records.append(dict(topic=topic, payload_base64=base64.b64encode(payload).decode('ascii'),
                                payload_sha256=hashlib.sha256(payload).hexdigest(),
                                published_at=self.published_at[topic],
                                baseline_verified=stats['retained_verified'],
                                baseline_observed_at=stats.get('retained_observed_at'),
                                puback=bool(stats['pubacks'])))
        write_json(self.output / 'retained.json', dict(source_run_id=self.run_id, host=self.host,
                   port=self.port, records=records))

    async def run(self):
        outcome, error = 'completed', None
        try:
            await asyncio.wait_for(self.guarded_workload(), self.cfg.broker_timeout)
        except ConnectionFailureLimit as exc:
            outcome, error = 'connection_aborted', str(exc)
        except asyncio.TimeoutError:
            outcome, error = 'timeout', 'Per-broker workload deadline exceeded'
        except asyncio.CancelledError:
            outcome, error = 'interrupted', 'Benchmark interrupted'
            raise
        except Exception as exc:
            outcome, error = 'setup_failed', f'{type(exc).__name__}: {exc}'
        finally:
            self.stop.set()
            for job in self.jobs:
                job.cancel()
            await asyncio.gather(*self.jobs, return_exceptions=True)
            await asyncio.gather(*(s.close() for s in self.sessions), return_exceptions=True)
            if self.cfg.keep_retained:
                self.save_retained()
                cleanup = dict(requested=0, acknowledged=0, failed=[], skipped=True,
                               reason='Retained messages kept for the duration test')
            else:
                cleanup = await self.cleanup()
            count = Counter(key for row in self.cycle_rows for key in (
                'connected', 'suback', 'proof_puback', 'received', 'unsuback', 'ok') if row.get(key))
            proof_a_passed = (count['ok'] == self.cfg.cycles
                              and len(self.subscriber_stats) == min(self.cfg.subscriber_workers, self.cfg.cycles)
                              and all(s['connected'] and s['disconnections'] == s['connections'] and not s['error']
                                      for s in self.subscriber_stats))
            proof_b_passed = (self.publisher_peak == self.cfg.publishers
                              and all(s['pubacks'] == 1 and s['retained_verified']
                                      and s['errors'] == 0 for s in self.publisher_stats))
            summary = dict(schema_version=3, endpoint=self.endpoint, outcome=outcome, error=error,
                           seconds=round(time.monotonic()-self.started, 3), settings=asdict(self.cfg),
                           subscriber_connection_mode=SUBSCRIBER_CONNECTION_MODE,
                           subscriber_connections=sum(s['connections'] for s in self.subscriber_stats),
                           subscriber_disconnections=sum(s['disconnections'] for s in self.subscriber_stats),
                           subscriber_connection_attempts=sum(s['connection_attempts'] for s in self.subscriber_stats),
                           subscriber_reconnections=sum(max(0, s['connections']-1) for s in self.subscriber_stats),
                           subscriber_sessions=self.subscriber_stats,
                           publisher_connections=sum(s['connected'] for s in self.publisher_stats),
                           peak_connected_publishers=self.publisher_peak,
                           connection_attempts=self.connection_attempts,
                           connection_successes=self.connection_successes,
                           consecutive_connection_failures=self.consecutive_connection_failures,
                           publish_attempts=sum(s['attempts'] for s in self.publisher_stats),
                           publish_pubacks=sum(s['pubacks'] for s in self.publisher_stats),
                           publish_deliveries=sum(s['deliveries'] for s in self.publisher_stats),
                           publishers_with_retained_verified=sum(s['retained_verified'] for s in self.publisher_stats),
                           proof_a_passed=proof_a_passed, proof_b_passed=proof_b_passed,
                           topic_subscriptions_requested=self.cfg.cycles + self.cfg.publishers,
                           cycles_attempted=len(self.cycle_rows), cycles_not_attempted=self.cfg.cycles-len(self.cycle_rows),
                           cycle_counts=dict(count), failed_cycle_phases=dict(Counter(
                               r['phase'] for r in self.cycle_rows if not r['ok'])),
                           puback_latency=latency(self.pub_latencies),
                           publish_delivery_latency=latency(self.delivery_latencies),
                           cycle_latency=latency([r['total_ms'] for r in self.cycle_rows]),
                           cleanup=cleanup, cleanup_successful=None if cleanup.get('skipped') else not cleanup['failed'])
            summary['passed'] = outcome == 'completed' and proof_a_passed and proof_b_passed
            write_csv(self.output / 'publishers.csv', self.publisher_stats)
            write_csv(self.output / 'cycles.csv', sorted(self.cycle_rows, key=lambda r: r['cycle']))
            write_json(self.output / 'summary.json', summary)
            self.events.close()
        return summary
