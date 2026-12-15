"""Run isolated MQTT nodes and validate welcome propagation or both directions."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import random
import signal
import shutil
import subprocess
import sys
import threading
import tempfile
import time
import uuid
import secrets
import math
import csv
import os
import hashlib
import platform
from collections import Counter
from importlib.metadata import version

from mqtt_protocol import PUBLISHER_TIMEOUT, WELCOME_INTERVAL
from overlay_metrics import Recorder
from overlay_report import resources, observe_nodes, build_tables, write_csv
from overlay_channels import validate_candidate_window

ROOT = Path(__file__).resolve().parent
STATE_MAX_AGE = 2 * WELCOME_INTERVAL


def write_json(path, value):
    path = Path(path)
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2))
    temporary.replace(path)


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def archive_results(run_dir, destination):
    """Copy committed snapshots; temporary files may disappear during a rename."""
    if destination != run_dir:
        shutil.copytree(run_dir, destination, dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns('*.tmp'))


def build_known_topic_manifest(seed, brokers, root_brokers, mapping, states, client_count, topic_count):
    """Collect only static choices, including relays that have never received a welcome."""
    if set(mapping) != set(root_brokers) or any(
            states.get(str(n), {}).get('ready_at') is None for n in range(1, client_count + 1)):
        return None
    indices = {broker: set() for broker in brokers}
    providers = {broker: 0 for broker in brokers}

    def add(broker, item):
        index = item.get('candidate_index')
        if broker not in indices or type(index) is not int or not 0 <= index < topic_count:
            raise ValueError('Invalid publisher candidate in known-topic preparation')
        indices[broker].add(index)
        providers[broker] += 1

    for broker, item in mapping.items():
        add(broker, item)
    for n in range(1, client_count + 1):
        state = states[str(n)]
        if state.get('is_relay'):
            for item in state.get('relay_topics', []):
                add(item['broker'], item)
    return dict(schema='known-topics-v1', seed_token=hashlib.sha256(seed.encode()).hexdigest(),
                topic_count=topic_count, created_at=time.time(),
                candidate_indices={b: sorted(v) for b, v in indices.items()},
                planned_publishers_per_broker=providers)


def check_convergence(states, acknowledgments, expected_count, now=None,
                      publisher_timeout=None, ack_max_age=None, state_max_age=None,
                      require_acks=True):
    """Validate the fresh rooted graph; require return-path proof by default."""
    now = time.time() if now is None else now
    publisher_timeout = PUBLISHER_TIMEOUT if publisher_timeout is None else publisher_timeout
    ack_max_age = 2*WELCOME_INTERVAL if ack_max_age is None else ack_max_age
    state_max_age = STATE_MAX_AGE if state_max_age is None else state_max_age
    by_publisher = {state.get('publisher_id'): state for state in states.values()
                    if state.get('publisher_id')}
    paths, reasons = {}, {}
    for number in range(1, expected_count + 1):
        state = states.get(str(number), {})
        path, seen = [], set()
        current = state
        reason = None
        while True:
            publisher = current.get('publisher_id')
            if not publisher or not current.get('connected'):
                reason = 'not_connected'
                break
            if not 0 <= now - current.get('observed_at', 0) < state_max_age:
                reason = 'stale_snapshot'
                break
            if not -2 <= now - current.get('welcome_issued_at', 0) < publisher_timeout:
                reason = 'expired_welcome'
                break
            if publisher in seen:
                reason = 'cycle'
                break
            seen.add(publisher)
            path.append(publisher)
            ack = acknowledgments.get(publisher, {})
            data = ack.get('data', {})
            if require_acks and (data.get('controller_session') != current.get('controller_session')
                    or data.get('selected_publisher_id') != current.get('parent_id')
                    or (current.get('selection_id') is not None
                        and data.get('selection_id') != current.get('selection_id'))
                    or (data.get('selected_broker') is not None
                        and data.get('selected_broker') != current.get('broker'))
                    or not 0 <= now - ack.get('received_at', 0) < ack_max_age
                    or not -2 <= now - data.get('issued_at', 0) < publisher_timeout
                    or ack.get('updates', 0) < 2):
                reason = 'waiting_for_controller_acks'
                break
            parent = current.get('parent_id')
            if parent == 'MASTER':
                path.append('MASTER')
                break
            upstream = by_publisher.get(parent, {})
            if (not upstream.get('is_relay')
                    or upstream.get('controller_session') != current.get('controller_session')):
                reason = 'missing_or_invalid_relay'
                break
            current = upstream
        if reason:
            reasons[str(number)] = reason
        else:
            paths[str(number)] = path
    direct = sum(len(path) == 2 for path in paths.values())
    return dict(all_connected=len(paths) == expected_count,
                connected=len(paths), total=expected_count, direct=direct,
                indirect=len(paths) - direct, paths=paths, pending=reasons)


def check_welcome_updates(states, paths, now, window_seconds):
    """Require two actual, distinct receipts in the final observation window."""
    updated, pending = [], []
    for number in paths:
        state = states[number]
        recent = {entry['sequence'] for entry in state.get('recent_welcomes', [])
                  if entry.get('controller_session') == state.get('controller_session')
                  and entry.get('selection_id') == state.get('selection_id')
                  and type(entry.get('sequence')) is int and entry['sequence'] > 0
                  and -2 <= now-entry.get('received_at', 0) < window_seconds}
        (updated if len(recent) >= 2 else pending).append(number)
    return dict(recently_updated=len(updated), updated_nodes=updated,
                welcome_updates_pending=pending)


def probe_broker(broker, timeout=5):
    """Only use a new private topic; never subscribe to existing application topics."""
    import paho.mqtt.client as mqtt
    topic = '/mqtt-experiment-probe/' + uuid.uuid4().hex
    clients = []
    stage = 'connect_subscribe'
    started = time.monotonic()
    result = dict(broker=broker, usable=False)

    def subscriber(expected, retained=False):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        client.connect_timeout = timeout
        ready, received = threading.Event(), threading.Event()
        error = []

        def on_connect(client, userdata, flags, reason, properties):
            if reason.is_failure:
                error.append(str(reason))
                ready.set()
            else:
                client.subscribe(topic, qos=1)

        def on_subscribe(client, userdata, mid, codes, properties):
            if not codes or any(code.is_failure for code in codes):
                error.append('subscription rejected')
            ready.set()

        def on_message(client, userdata, message):
            if message.payload == expected and (not retained or message.retain):
                received.set()

        client.on_connect = on_connect
        client.on_subscribe = on_subscribe
        client.on_message = on_message
        clients.append(client)
        client.connect_async(broker, 1883)
        client.loop_start()
        if not ready.wait(timeout):
            raise TimeoutError('connection or SUBACK timeout')
        if error:
            raise RuntimeError(error[0])
        return client, received

    try:
        publisher, first_received = subscriber(b'first')
        stage = 'publish_receive'
        info = publisher.publish(topic, b'first', qos=1, retain=True)
        info.wait_for_publish(timeout)
        if not info.is_published() or not first_received.wait(timeout):
            raise TimeoutError('publish or roundtrip timeout')
        stage = 'retained_delivery'
        late, retained_received = subscriber(b'first', retained=True)
        if not retained_received.wait(timeout):
            raise TimeoutError('retained message not delivered to late subscriber')
        stage = 'retained_refresh'
        info = publisher.publish(topic, b'second', qos=1, retain=True)
        info.wait_for_publish(timeout)
        if not info.is_published():
            raise TimeoutError('refresh publish timeout')
        latest, refreshed_received = subscriber(b'second', retained=True)
        if not refreshed_received.wait(timeout):
            raise TimeoutError('updated retained message not delivered')
        result['usable'] = True
        result['stage'] = 'complete'
    except Exception as error:
        result.update(stage=stage, error=f'{type(error).__name__}: {error}')
    finally:
        # Remove our probe even if the retained-delivery checks failed.
        if clients and clients[0].is_connected():
            try:
                clients[0].publish(topic, b'', qos=1, retain=True).wait_for_publish(1)
            except Exception:
                pass
        for client in clients:
            client.disconnect()
            client.loop_stop()
        result['seconds'] = round(time.monotonic() - started, 3)
    return result


def snapshot(node):
    welcome, upstream = node.latest_welcome or {}, node.upstream
    return dict(observed_at=time.time(), instance=node.clientb_id,
                publisher_id=node.publisher_id, is_relay=node.is_relay,
                connected=bool(node.path_to_clientc_found and upstream and not node.stop_event.is_set()),
                parent_id=welcome.get('publisher_id'),
                selection_id=node.selection_id,
                broker=upstream[0] if upstream else None,
                controller_session=welcome.get('controller_session'),
                welcome_issued_at=welcome.get('issued_at'), sequence=welcome.get('sequence'),
                ready_at=node.ready_at, first_confirmed_at=node.first_confirmed_at,
                discovery_started_at=node.discovery_started_at,
                status_enabled=node.status_enabled,
                recent_welcomes=list(node.recent_welcomes),
                status_queue_depth=node.status_queue.qsize(),
                pending_status_origins=len(node.status_pending),
                active_status_jobs=len(node.status_jobs),
                active_forward_jobs=sum(not job.done() for job in node.forward_jobs.copy().values()),
                forward_workers=node.relay_workers or len(node.relay_channels),
                metrics=node.metrics.snapshot(),
                relay_topics=[dict(broker=broker, topic=channel['topic'],
                                   candidate_index=channel.get('candidate_index'))
                              for broker, channel in node.relay_channels.copy().items()])


def worker(config_path, role, number):
    config = read_json(config_path)
    logging.basicConfig(level=logging.WARNING)
    # Separate processes preserve the application's original import layout.
    sys.path.insert(0, str(ROOT / ('clientb' if role == 'client' else 'clientc')))
    metrics = Recorder(Path(config['run_dir']) / ('controller.events.jsonl' if role == 'controller'
                        else f'client-{number}.events.jsonl'),
                       identity='MASTER' if role == 'controller' else str(number))
    metrics.record('process_started')
    if not config.get('verbose'):
        logging.disable(logging.INFO)
    if role == 'controller':
        from clientc import start_clientc
        lock = threading.Lock()
        def observe(broker, data):
            event = dict(received_at=time.time(), broker=broker, data=data)
            metrics.record('controller_ack', broker=broker, origin=data.get('subscriber_id'),
                           sequence=data.get('sequence'), publisher_id=data.get('selected_publisher_id'))
            with lock:
                with open(config['ack_file'], 'a') as output:
                    output.write(json.dumps(event) + '\n')
        try:
            start_clientc(config['seed'], config['controller_brokers_file'], observe,
                          topic_count=config['topic_count'], options=dict(
                              metrics=metrics, welcome_interval=config['welcome_interval'],
                              publisher_timeout=config['publisher_timeout'],
                              mqtt_timeout=config['mqtt_timeout'], connect_attempts=config['connect_attempts'],
                              retry_delay=config['retry_delay'],
                              status_enabled=config.get('traffic_mode','bidirectional')=='bidirectional'))
        finally:
            metrics.close()
        return
    from clientb import clientb
    node = clientb(number, config['seed'], config['relay_probability'],
                   topic_count=config['topic_count'], relay_broker_fraction=config['relay_broker_fraction'],
                   publisher_timeout=config['publisher_timeout'], discovery_wait=config['discovery_wait'],
                   mqtt_timeout=config['mqtt_timeout'], connect_attempts=config['connect_attempts'],
                   retry_delay=config['retry_delay'], relay_workers=config['relay_workers'], metrics=metrics,
                   known_topics_file=config.get('known_topics_file'),
                   status_enabled=config.get('traffic_mode','bidirectional')=='bidirectional')
    def request_stop(signum, frame):
        node.stop_event.set()
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    stopped = threading.Event()
    state_file = Path(config['run_dir']) / f'client-{number}.json'
    def report():
        while not stopped.is_set():
            write_json(state_file, snapshot(node))
            stopped.wait(1)
    reporter = threading.Thread(target=report, daemon=True)
    reporter.start()
    try:
        node.start(Path(config['brokers_file']).read_text().splitlines())
    except KeyboardInterrupt:
        pass
    finally:
        node.stop()
        stopped.set()
        reporter.join(2)
        write_json(state_file, snapshot(node))
        metrics.close()


def load_acknowledgments(path, offset, acknowledgments):
    try:
        with Path(path).open() as stream:
            stream.seek(offset)
            while True:
                position = stream.tell()
                line = stream.readline()
                if not line:
                    return stream.tell()
                if not line.endswith('\n'):
                    return position
                try:
                    event = json.loads(line)
                    data = event['data']
                    subscriber = data['subscriber_id']
                    previous = acknowledgments.get(subscriber, {})
                    before = previous.get('data', {})
                    # Independent forwarding paths may deliver an old ACK late.
                    # It must not replace proof for a more recent selection.
                    if (isinstance(data.get('issued_at'), (int,float))
                            and isinstance(before.get('issued_at'), (int,float))
                            and data['issued_at'] <= before['issued_at']):
                        continue
                    same_selection = (before.get('controller_session') == data.get('controller_session')
                                      and before.get('selected_publisher_id') == data.get('selected_publisher_id')
                                      and before.get('selected_broker') == data.get('selected_broker')
                                      and before.get('selection_id') == data.get('selection_id'))
                    updates = previous.get('updates', 0) if same_selection else 0
                    if not same_selection or before.get('sequence') != data.get('sequence'):
                        updates += 1
                    event['updates'] = updates
                    acknowledgments[subscriber] = event
                except (ValueError, KeyError, TypeError):
                    continue
    except FileNotFoundError:
        return offset


def stop_processes(processes, grace=5):
    for process in processes:
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
    deadline = time.monotonic() + grace
    for process in processes:
        try:
            process.wait(max(.01, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            process.terminate()
    for process in processes:
        try:
            process.wait(2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def clear_retained(address):
    import paho.mqtt.client as mqtt
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect_timeout = 2
    connected = threading.Event()
    client.on_connect = lambda client, userdata, flags, reason, properties: (
        connected.set() if not reason.is_failure else None)
    broker, topic = address
    try:
        client.connect_async(broker, 1883)
        client.loop_start()
        if not connected.wait(2):
            return dict(broker=broker, topic=topic, cleared=False)
        message = client.publish(topic, b'', qos=1, retain=True)
        message.wait_for_publish(2)
        return dict(broker=broker, topic=topic, cleared=message.is_published())
    except Exception as error:
        return dict(broker=broker, topic=topic, cleared=False, error=str(error))
    finally:
        client.disconnect()
        client.loop_stop()


def run(args):
    brokers = list(dict.fromkeys(line.strip() for line in args.brokers_file.read_text().splitlines()
                                if line.strip() and not line.lstrip().startswith('#')))
    if not brokers:
        raise ValueError('Empty broker list')
    sample_seed = args.sample_seed if args.sample_seed is not None else secrets.randbits(64)
    random.Random(sample_seed).shuffle(brokers)
    selected = brokers[:args.broker_limit]
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    destination = (args.output / run_id).resolve()
    run_dir = (args.runtime_root / run_id).resolve()
    run_dir.mkdir(parents=True)
    seed = secrets.token_hex(32)
    config = dict(protocol_version='overlay-v2', run_id=run_id, run_dir=str(run_dir), seed=seed,
                  requested_clients=args.clients, requested_brokers=args.broker_limit,
                  relay_probability=args.relay_probability, sampled_brokers=selected,
                  stable_seconds=args.stable_seconds, timeout=args.timeout,
                  sample_seed=sample_seed, topic_count=args.topic_count,
                  discovery_mode=args.discovery_mode,
                  traffic_mode=args.traffic_mode,
                  validation_scope='clientc_to_clients' if args.traffic_mode=='publish-only' else 'bidirectional',
                  status_messages_enabled=args.traffic_mode=='bidirectional',
                  required_new_welcomes_in_stable_window=2 if args.traffic_mode=='publish-only' else None,
                  relay_broker_fraction=args.relay_broker_fraction, welcome_interval=args.welcome_interval,
                  publisher_timeout=args.publisher_timeout, discovery_wait=args.discovery_wait,
                  mqtt_timeout=args.mqtt_timeout, connect_attempts=args.connect_attempts,
                  retry_delay=args.retry_delay, relay_workers=args.relay_workers, verbose=args.verbose,
                  observation_interval=.5, resource_interval=args.resource_interval,
                  checkpoint_interval=args.checkpoint_interval,
                  expected_relays=args.clients*args.relay_probability,
                  expected_relay_broker_pairs=args.clients*args.relay_probability
                      *max(1, int(len(selected)*args.relay_broker_fraction)),
                  cpu_count=os.cpu_count())
    config['software'] = dict(python=sys.version, platform=platform.platform(),
                               packages={name: version(name) for name in ['paho-mqtt','cryptography','requests']})
    source_files = [ROOT/name for name in ['run_experiment.py','mqtt_protocol.py','overlay_channels.py',
                                           'overlay_transport.py','overlay_metrics.py','overlay_report.py']]
    source_files += sorted((ROOT/'clientb').glob('*.py')) + sorted((ROOT/'clientc').glob('*.py'))
    config['source_sha256'] = {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
                               for path in source_files}
    write_json(run_dir / 'config.json', config)
    def archive():
        archive_results(run_dir, destination)

    print(f'Results: {destination}', flush=True)
    print(f'Runtime files: {run_dir}', flush=True)
    print(f'Expected relays: {config["expected_relays"]:g}; expected relay/broker pairs: '
          f'{config["expected_relay_broker_pairs"]:g}; topic candidates per broker: {args.topic_count}', flush=True)
    print(f'Discovery mode: {args.discovery_mode}', flush=True)
    print(f'Traffic mode: {args.traffic_mode}; validation: {config["validation_scope"]}', flush=True)
    if args.dry_run:
        print(f'Dry run: {args.clients} clientb; {len(selected)} broker candidates. No connections made.')
        archive()
        return 0
    for draw in range(1, 5):
        validation = validate_candidate_window(seed, selected, args.topic_count)
        if validation['unique']:
            break
        seed = secrets.token_hex(32)
    else:
        raise RuntimeError('Unable to generate distinct TGA candidate windows')
    config.update(seed=seed, topic_window_validation=validation, topic_seed_draws=draw)
    write_json(run_dir/'config.json', config)
    archive()
    print(f'Checking {len(selected)} broker candidates (at most {args.probe_workers} concurrently)...', flush=True)
    probe_started = time.monotonic()
    with ThreadPoolExecutor(max_workers=args.probe_workers) as pool:
        checks = (list(pool.map(lambda broker: probe_broker(broker, args.probe_timeout), selected))
                  if not args.skip_preflight else [])
    write_json(run_dir / 'broker_checks.json', checks)
    usable = [item['broker'] for item in checks if item['usable']] if checks else selected
    print(f'Compatible with publish/subscribe/retained: {len(usable)}/{len(selected)}', flush=True)
    report = dict(protocol_version='overlay-v2', outcome='no_usable_brokers', requested_clients=args.clients,
                  discovery_mode=args.discovery_mode,
                  traffic_mode=args.traffic_mode, validation_scope=config['validation_scope'],
                  status_messages_enabled=config['status_messages_enabled'],
                  required_new_welcomes_in_stable_window=config['required_new_welcomes_in_stable_window'],
                  sampled_brokers=len(selected), usable_brokers=len(usable),
                  preflight_seconds=round(time.monotonic()-probe_started, 3),
                  preflight_performed=not args.skip_preflight,
                  broker_checks=checks, run_dir=str(destination), runtime_dir=str(run_dir))
    if not usable:
        write_json(run_dir / 'report.json', report)
        archive()
        return 2
    brokers_file = run_dir / 'brokers.txt'
    admitted = usable if args.exclude_unusable else selected
    brokers_file.write_text('\n'.join(admitted) + '\n')
    # With a restricted controller, prefer the quickest successful probe as anchor.
    ordered_usable = ([item['broker'] for item in sorted(checks, key=lambda item: item['seconds'])
                       if item['usable']] if checks else admitted)
    root_brokers = ordered_usable[:args.controller_brokers] if args.controller_brokers else admitted
    controller_file = run_dir / 'controller-brokers.txt'
    controller_file.write_text('\n'.join(root_brokers) + '\n')
    config.update(brokers_file=str(brokers_file), controller_brokers_file=str(controller_file),
                  ack_file=str(run_dir / 'controller-acks.jsonl'), usable_brokers=usable,
                  admitted_brokers=admitted, launched_at=time.time())
    if args.discovery_mode == 'known-topics':
        config['known_topics_file'] = str(run_dir/'known_topics_manifest.json')
        print('Preparing fixed known-topic lists from independent publisher choices...', flush=True)
    config_path = run_dir / 'config.json'
    write_json(config_path, config)
    processes, logs = [], []
    acknowledgments, offset = {}, 0
    started = time.monotonic()
    evidence, samples, milestones = {}, [], {}
    next_resource = next_checkpoint = 0
    timeline_file = (run_dir/'timeline.csv').open('w', newline='')
    timeline = csv.DictWriter(timeline_file, fieldnames=['elapsed_seconds','connected','direct',
                                 'indirect','connected_relays','max_hops','stable_seconds','recently_updated'])
    timeline.writeheader()
    stable_since = None
    result = dict(connected=0, total=args.clients, pending={}, paths={}, direct=0, indirect=0)
    outcome = 'timeout'
    known_topics_ready = False
    next_progress = 0
    try:
        for role, number in [('controller', 0)] + [('client', n) for n in range(1, args.clients + 1)]:
            name = 'controller' if role == 'controller' else f'client-{number}'
            cwd = run_dir / name
            cwd.mkdir()
            log = (run_dir / f'{name}.log').open('w')
            logs.append(log)
            command = [sys.executable, str(Path(__file__).resolve()), '--worker', role,
                       '--config', str(config_path), '--instance', str(number)]
            processes.append(subprocess.Popen(command, cwd=cwd, stdout=log, stderr=subprocess.STDOUT,
                                              start_new_session=True))
        while time.monotonic() - started < args.timeout:
            if any(process.poll() is not None for process in processes):
                outcome = 'worker_exited'
                break
            states = {str(n): read_json(run_dir / f'client-{n}.json') for n in range(1, args.clients + 1)}
            if args.discovery_mode == 'known-topics' and not known_topics_ready:
                mapping = read_json(run_dir/'controller/dir/tga/brokers_command_topic_mapping.json')
                manifest = build_known_topic_manifest(seed, admitted, root_brokers, mapping,
                                                     states, args.clients, args.topic_count)
                if manifest is not None:
                    write_json(config['known_topics_file'], manifest)
                    rows = [dict(broker=b, planned_publishers=manifest['planned_publishers_per_broker'][b],
                                 distinct_known_topics=len(v), full_window=args.topic_count,
                                 skipped_unused_topics=args.topic_count-len(v))
                            for b, v in manifest['candidate_indices'].items()]
                    write_csv(run_dir/'known_topics.csv', rows)
                    report['known_topics'] = dict(preparation_seconds=round(time.monotonic()-started, 3),
                                                 brokers=rows)
                    known_topics_ready = True
                    print('Known-topic lists ready; candidates per broker: '
                          + str({b: len(v) for b, v in manifest['candidate_indices'].items()}), flush=True)
            if args.traffic_mode == 'bidirectional':
                offset = load_acknowledgments(config['ack_file'], offset, acknowledgments)
            result = check_convergence(states, acknowledgments, args.clients,
                                       publisher_timeout=args.publisher_timeout,
                                       ack_max_age=args.publisher_timeout,
                                       state_max_age=max(10, 3*args.resource_interval),
                                       require_acks=args.traffic_mode=='bidirectional')
            now = time.time()
            updates = None
            if args.traffic_mode == 'publish-only':
                updates = check_welcome_updates(states,result['paths'],now,args.stable_seconds)
                result.update({k:v for k,v in updates.items() if k!='updated_nodes'})
            loss_observed = observe_nodes(evidence, states, result, config['launched_at'], now,
                                          args.stable_seconds,
                                          stable_eligible=updates['updated_nodes'] if updates else None)
            elapsed = time.monotonic()-started
            for percent in [50, 90, 99, 100]:
                if result['connected'] >= math.ceil(args.clients*percent/100):
                    milestones.setdefault(str(percent), elapsed)
            ready = result['all_connected'] and (not args.require_relay or result['indirect'] > 0)
            if loss_observed:
                stable_since = None
            if ready:
                stable_since = stable_since if stable_since is not None else time.monotonic()
                if (time.monotonic() - stable_since >= args.stable_seconds
                        and (updates is None or updates['recently_updated']==args.clients)):
                    outcome = 'converged'
                    break
            else:
                stable_since = None
            timeline.writerow(dict(elapsed_seconds=round(elapsed,3), connected=result['connected'],
                              direct=result['direct'], indirect=result['indirect'],
                              connected_relays=sum(bool(states[n].get('is_relay')) for n in result['paths']),
                              max_hops=max((len(p)-1 for p in result['paths'].values()), default=0),
                              stable_seconds=round(time.monotonic()-stable_since,3) if stable_since else 0,
                              recently_updated=result.get('recently_updated')))
            timeline_file.flush()
            if elapsed >= next_resource:
                sample = resources(processes)
                sample['active_clientb_mqtt_connections_observed'] = sum(
                    state.get('metrics', {}).get('active_mqtt_connections', 0) for state in states.values())
                if samples and sample['cpu_seconds'] is not None and samples[-1]['cpu_seconds'] is not None:
                    sample['cpu_percent_one_core'] = max(0, 100*(sample['cpu_seconds']-samples[-1]['cpu_seconds'])
                                                         /max(.001, sample['at']-samples[-1]['at']))
                samples.append(sample)
                write_csv(run_dir/'resources.csv', samples)
                next_resource = elapsed+args.resource_interval
                write_json(run_dir/'progress.json', dict(elapsed_seconds=elapsed, convergence=result,
                           resources=sample, milestones=milestones))
            if elapsed >= next_checkpoint:
                archive()
                next_checkpoint = elapsed+args.checkpoint_interval
            if time.monotonic() >= next_progress:
                stable = time.monotonic() - stable_since if stable_since is not None else 0
                label = 'Connected by welcomes' if args.traffic_mode=='publish-only' else 'Connected and ACKed'
                pending = Counter(result['pending'].values())
                update_text = ''
                if updates is not None:
                    update_text = f"new_updates={updates['recently_updated']}/{args.clients}; "
                    if updates['welcome_updates_pending']:
                        pending['waiting_for_welcome_updates'] = len(updates['welcome_updates_pending'])
                print(f"{label}: {result['connected']}/{args.clients}; "
                      f"direct={result['direct']}, indirect={result['indirect']}; stable={stable:.0f}s; "
                      f"{update_text}pending={dict(pending)}", flush=True)
                next_progress = time.monotonic() + 5
            time.sleep(.5)
    except KeyboardInterrupt:
        outcome = 'interrupted'
    except Exception as error:
        outcome = 'runner_error'
        report['runner_error'] = dict(type=type(error).__name__, message=str(error))
        raise
    finally:
        measurement_end_at = time.time()
        # Capture the evidence before shutdown changes the client snapshots.
        states = {str(n): read_json(run_dir / f'client-{n}.json') for n in range(1, args.clients + 1)}
        report.update(outcome=outcome, seconds=round(time.monotonic() - started, 2),
                      convergence=result, states=states, controller_acks=acknowledgments,
                      require_relay=args.require_relay,
                      launched_at=config['launched_at'], measurement_end_at=measurement_end_at,
                      coverage_milestones_seconds=milestones, per_client_evidence=evidence,
                      relay_requirement_met=result['indirect'] > 0,
                      worker_exit_codes_before_stop=[process.poll() for process in processes])
        write_json(run_dir / 'report.json', report)
        stop_processes(processes, grace=args.mqtt_timeout+5)
        for log in logs:
            log.close()
        timeline_file.close()
        report['metrics'] = build_tables(run_dir, states, evidence, result, config['launched_at'],
                                        samples, args.stable_seconds, measurement_end_at)
        # Persist completed protocol evidence before the separate cleanup phase.
        write_json(run_dir/'report.json', report)
        archive()
        addresses = set()
        mapping = read_json(run_dir / 'controller/dir/tga/brokers_command_topic_mapping.json')
        addresses.update((broker, data['topic']) for broker, data in mapping.items())
        for state in states.values():
            addresses.update((item['broker'], item['topic']) for item in state.get('relay_topics', []))
        print(f'Stopped all processes; removing {len(addresses)} experiment retained topics...', flush=True)
        with ThreadPoolExecutor(max_workers=args.probe_workers) as pool:
            report['retained_cleanup'] = list(pool.map(clear_retained, sorted(addresses)))
        report['worker_exit_codes_after_stop'] = [process.poll() for process in processes]
        write_json(run_dir / 'report.json', report)
        archive()
    print(f"Outcome: {outcome}; connected={result['connected']}/{args.clients}; "
          f"direct={result['direct']}, indirect={result['indirect']}", flush=True)
    print(f"Report: {destination / 'report.json'}", flush=True)
    return 0 if outcome == 'converged' else 2


def main():
    def interrupt(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupt)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clients', type=int, default=50)
    parser.add_argument('--broker-limit', type=int, default=20)
    parser.add_argument('--brokers-file', type=Path, default=ROOT / 'clientb/dir/public_mqtt_brokers.txt')
    parser.add_argument('--controller-brokers', type=int, default=0,
                        help='Number of usable brokers used by clientc; 0 means all')
    parser.add_argument('--relay-probability', type=float, default=.2)
    parser.add_argument('--relay-broker-fraction', type=float, default=.5)
    parser.add_argument('--topic-count', type=int, default=1000)
    parser.add_argument('--discovery-mode', choices=['full','known-topics'], default='full',
                        help='Full TGA discovery or diagnostic discovery restricted to all planned publisher topics')
    parser.add_argument('--traffic-mode', choices=['bidirectional','publish-only'], default='bidirectional',
                        help='Keep status/ACK verification (default), or test only periodic welcome propagation')
    parser.add_argument('--welcome-interval', type=float, default=5)
    parser.add_argument('--publisher-timeout', type=float, default=60)
    parser.add_argument('--discovery-wait', type=float, default=2)
    parser.add_argument('--mqtt-timeout', type=float, default=10)
    parser.add_argument('--connect-attempts', type=int, default=5)
    parser.add_argument('--retry-delay', type=float, default=10)
    parser.add_argument('--relay-workers', type=int, default=0,
                        help='0: independent forward worker per selected broker (default); positive: explicit shared cap')
    parser.add_argument('--stable-seconds', type=float, default=60)
    parser.add_argument('--timeout', type=float, default=3600)
    parser.add_argument('--sample-seed', type=int, help='Default: a fresh random sampling seed per experiment')
    parser.add_argument('--skip-preflight', action='store_true')
    parser.add_argument('--exclude-unusable', action='store_true', help='Explicitly filter the sampled broker list')
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--resource-interval', type=float, default=2)
    parser.add_argument('--checkpoint-interval', type=float, default=30)
    parser.add_argument('--probe-workers', type=int, default=4)
    parser.add_argument('--probe-timeout', type=float, default=5)
    parser.add_argument('--require-relay', action='store_true', help='Require at least one indirect path')
    parser.add_argument('--output', type=Path, default=ROOT / 'experiment_runs')
    parser.add_argument('--runtime-root', type=Path,
                        default=Path(tempfile.gettempdir()) / 'mqtt-experiment-runs',
                        help='Fast local directory for live state/logs; results are copied to --output')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--worker', choices=['client', 'controller'], help=argparse.SUPPRESS)
    parser.add_argument('--config', type=Path, help=argparse.SUPPRESS)
    parser.add_argument('--instance', type=int, default=0, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        worker(args.config, args.worker, args.instance)
        return 0
    if (min(args.clients, args.broker_limit, args.probe_workers, args.probe_timeout,
            args.stable_seconds, args.timeout, args.topic_count, args.welcome_interval,
            args.publisher_timeout, args.discovery_wait, args.mqtt_timeout, args.connect_attempts,
            args.resource_interval, args.checkpoint_interval) <= 0 or args.controller_brokers < 0 or args.relay_workers < 0
            or not 0 <= args.relay_probability <= 1 or not 0 < args.relay_broker_fraction <= 1
            or not math.isfinite(args.retry_delay) or args.retry_delay < 0):
        parser.error('Counts and timeouts must be positive; relay probability must be between 0 and 1')
    if not all(math.isfinite(value) for value in [args.welcome_interval,args.publisher_timeout,
                args.discovery_wait,args.mqtt_timeout,args.stable_seconds,args.timeout,
                args.resource_interval,args.checkpoint_interval,args.probe_timeout]):
        parser.error('Timeouts and intervals must be finite')
    if args.publisher_timeout <= 2*args.welcome_interval:
        parser.error('--publisher-timeout must exceed twice --welcome-interval to allow confirmation')
    if args.traffic_mode=='publish-only' and args.stable_seconds <= args.welcome_interval:
        parser.error('publish-only needs --stable-seconds greater than --welcome-interval for two new receipts')
    if args.require_relay and args.relay_probability == 0:
        parser.error('--require-relay needs a nonzero relay probability')
    return run(args)


if __name__ == '__main__':
    sys.exit(main())
