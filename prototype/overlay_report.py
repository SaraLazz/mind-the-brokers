"""Read-only experiment observer, resource samples, and per-node result tables."""
from collections import Counter, defaultdict
import csv
import json
import os
from pathlib import Path
import statistics
import time


def write_csv(path, rows):
    if not rows:
        Path(path).write_text('')
        return
    columns = list(dict.fromkeys(k for row in rows for k in row))
    with Path(path).open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def resources(processes):
    """Linux /proc also works inside Docker Desktop's Linux container."""
    rss = threads = fds = sockets = ticks = alive = 0
    for pid in [os.getpid(), *[p.pid for p in processes if p.poll() is None]]:
        try:
            status = (Path('/proc')/str(pid)/'status').read_text()
            fields = {a: b.strip().split()[0] for line in status.splitlines() if ':' in line
                      for a, b in [line.split(':', 1)]}
            rss += int(fields.get('VmRSS', 0))*1024
            threads += int(fields.get('Threads', 0))
            stat = (Path('/proc')/str(pid)/'stat').read_text().rsplit(')', 1)[1].split()
            ticks += int(stat[11])+int(stat[12])
            for fd in (Path('/proc')/str(pid)/'fd').iterdir():
                fds += 1
                try:
                    sockets += os.readlink(fd).startswith('socket:')
                except OSError:
                    pass
            alive += 1
        except (OSError, ValueError, IndexError):
            continue
    sample = dict(at=time.time(), processes=alive, rss_bytes=rss, threads=threads,
                  file_descriptors=fds, socket_descriptors=sockets,
                  cpu_seconds=ticks/os.sysconf('SC_CLK_TCK') if alive else None)
    for name, filename in [('container_memory_bytes', 'memory.current'),
                           ('container_memory_limit', 'memory.max')]:
        try:
            raw=(Path('/sys/fs/cgroup')/filename).read_text().strip()
            sample[name]=int(raw) if raw.isdigit() else raw
        except OSError:
            pass
    try:
        sample['container_cpu_quota'] = Path('/sys/fs/cgroup/cpu.max').read_text().strip()
        sample['container_pids'] = int(Path('/sys/fs/cgroup/pids.current').read_text().strip())
    except (OSError, ValueError):
        pass
    try:
        for line in Path('/sys/fs/cgroup/memory.events').read_text().splitlines():
            key,value=line.split()
            sample['memory_'+key]=int(value)
    except OSError:
        pass
    return sample


def describe(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return dict(n=0, median=None, p95=None, maximum=None)
    return dict(n=len(values), median=statistics.median(values),
                p95=values[min(len(values)-1, int(.95*len(values)))], maximum=values[-1])


def observe_nodes(evidence, states, result, started_at, now, stable_seconds, stable_eligible=None):
    any_loss = False
    for number, state in states.items():
        item = evidence.setdefault(number, dict(first_valid_at=None, stable_since=None,
                                                first_stable_at=None, valid_samples=0))
        valid = number in result['paths']
        losses = state.get('metrics', {}).get('counts', {}).get('path_lost', 0)
        if item.get('last_path_losses', losses) != losses:
            item['stable_since'] = None
            any_loss = True
        item['last_path_losses'] = losses
        if valid:
            item['valid_samples'] += 1
            if item['first_valid_at'] is None:
                item['first_valid_at'] = now
            if item['stable_since'] is None:
                item['stable_since'] = now
            if (now-item['stable_since'] >= stable_seconds and item['first_stable_at'] is None
                    and (stable_eligible is None or number in stable_eligible)):
                item['first_stable_at'] = now
                item['first_stable_window_start_at'] = (item['stable_since'] if stable_eligible is None
                                                       else now-stable_seconds)
        else:
            item['stable_since'] = None
    return any_loss


def build_tables(folder, states, evidence, result, launched_at, samples, stable_seconds, cutoff_at=None):
    totals, broker_counts = Counter(), defaultdict(Counter)
    errors, nodes = [], []
    for name, state in sorted(states.items(), key=lambda x: int(x[0])):
        ev = evidence.get(name, {})
        first = ev.get('first_valid_at')
        stable = ev.get('first_stable_at')
        path = result.get('paths', {}).get(name)
        counters = state.get('metrics', {}).get('counts', {})
        nodes.append(dict(client=int(name), is_relay=state.get('is_relay'),
                          traffic_mode='bidirectional' if state.get('status_enabled',True) else 'publish-only',
                          valid_at_end=path is not None,
                          first_valid_seconds=first-launched_at if first else None,
                          first_valid_from_ready_seconds=first-state['ready_at']
                              if first and state.get('ready_at') else None,
                          discovery_start_seconds=state['discovery_started_at']-launched_at
                              if state.get('discovery_started_at') else None,
                          first_valid_from_discovery_seconds=first-state['discovery_started_at']
                              if first and state.get('discovery_started_at') else None,
                          first_stable_confirmed_seconds=stable-launched_at if stable else None,
                          first_stable_window_start_seconds=ev['first_stable_window_start_at']-launched_at
                              if ev.get('first_stable_window_start_at') else None,
                          hops=len(path)-1 if path else None,
                          parent=state.get('parent_id'), broker=state.get('broker'),
                          topic_attempts=counters.get('topic_attempt', 0),
                          distinct_topics=state.get('metrics', {}).get('distinct_topics', 0),
                          observed_publishers=state.get('metrics', {}).get('observed_publishers', 0),
                          rejected_publishers=state.get('metrics', {}).get('distinct_rejected_publishers', 0),
                          parent_selections=counters.get('parent_selected', 0),
                          status_queue_depth_at_end=state.get('status_queue_depth'),
                          pending_status_origins_at_end=state.get('pending_status_origins'),
                          active_forward_jobs_at_end=state.get('active_forward_jobs'),
                          forward_workers=state.get('forward_workers'),
                          transport_errors=counters.get('transport_error', 0)))
    gaps, ages = [], []
    received_gaps, forward_gaps, status_ages = [], [], []
    message_types = Counter()
    application_bytes = Counter()
    discovery_counts, publisher_discards = Counter(), Counter()
    broker_topics, broker_publishers, broker_rejections = defaultdict(set), defaultdict(set), defaultdict(set)
    publisher_roles = {s.get('publisher_id'): bool(s.get('is_relay')) for s in states.values()}
    last_relay_publish, last_controller_publish = {}, {}
    try:
        active_timeout=json.loads((Path(folder)/'config.json').read_text())['publisher_timeout']
    except (OSError, KeyError, ValueError):
        active_timeout=20
    before_first = defaultdict(Counter)
    before_topics, before_discarded_topics, before_publishers = defaultdict(set), defaultdict(set), defaultdict(set)
    # Includes controller events, and preserves the distinction between queued
    # publications, acknowledgements, and observed application receptions.
    for file in sorted(Path(folder).glob('*.events.jsonl')):
        with file.open() as stream:
            for line in stream:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if cutoff_at is not None and event['at'] > cutoff_at:
                    continue
                kind = event['kind']; totals[kind] += 1
                if kind == 'application_publish_attempt':
                    message_types['publish_attempt:'+str(event.get('message_type'))] += 1
                    application_bytes['publish_attempt_bytes'] += event.get('bytes', 0)
                elif kind == 'application_publish' and event.get('ok'):
                    message_types['publish_confirmed:'+str(event.get('message_type'))] += 1
                    if event['node']=='MASTER' and event.get('message_type')=='CMD':
                        last_controller_publish[event.get('broker')]=event['at']
                elif kind == 'application_receive':
                    application_bytes['received_bytes'] += event.get('bytes', 0)
                first = evidence.get(event['node'], {}).get('first_valid_at')
                if first is None or event['at'] <= first:
                    before_first[event['node']][kind] += 1
                    if kind == 'topic_attempt':
                        before_topics[event['node']].add((event.get('broker'),event['topic']))
                    if kind == 'topic_rejected':
                        before_discarded_topics[event['node']].add((event.get('broker'),event['topic']))
                    if kind == 'publisher_rejected':
                        before_publishers[event['node']].add((event.get('broker'),event['publisher_id']))
                broker = event.get('broker')
                if broker:
                    broker_counts[broker][kind] += 1
                if kind == 'topic_attempt':
                    broker_topics[broker].add(event['topic'])
                if kind == 'candidate_seen':
                    broker_publishers[broker].add(event['publisher_id'])
                if kind == 'relay_forward' and event.get('welcome_age', active_timeout) < active_timeout:
                    last_relay_publish[broker,event['node']]=event['at']
                if kind == 'publisher_rejected':
                    broker_rejections[broker].add(event['publisher_id'])
                    publisher_discards[broker, event['node'], event['publisher_id'], event['reason']] += 1
                if kind == 'topic_rejected':
                    discovery_counts[broker, event['node'], event.get('reason')] += 1
                if kind == 'transport_error':
                    errors.append({k: event.get(k) for k in
                                   ['at','node','broker','purpose','phase','attempt','topic','error']})
                if kind == 'welcome_accepted' and event.get('update_gap') is not None:
                    received_gaps.append(event['update_gap'])
                if kind == 'relay_forward' and event.get('update_gap') is not None:
                    forward_gaps.append(event['update_gap'])
                if kind == 'ack_forward' and event.get('status_age') is not None:
                    status_ages.append(event['status_age'])
                if kind in ('welcome_accepted', 'relay_forward'):
                    if event.get('update_gap') is not None: gaps.append(event['update_gap'])
                    if event.get('welcome_age') is not None: ages.append(event['welcome_age'])
    broker_rows = []
    for broker in sorted(broker_counts):
        row = dict(broker=broker, distinct_topics=len(broker_topics[broker]),
                   distinct_observed_publishers=len(broker_publishers[broker]),
                   distinct_rejected_publishers=len(broker_rejections[broker]),
                   observed_relay_publishers=sum(publisher_roles.get(p,False) for p in broker_publishers[broker]),
                   controller_observed='MASTER' in broker_publishers[broker],
                   relays_with_recent_acknowledged_publication=sum(b==broker and
                        (cutoff_at or time.time())-at < active_timeout for (b,n),at in last_relay_publish.items()),
                   controller_acknowledged_publication_recent=(cutoff_at or time.time())
                        -last_controller_publish.get(broker,0)<active_timeout)
        row.update(broker_counts[broker]);broker_rows.append(row)
    for node in nodes:
        counts = before_first[str(node['client'])]
        node['distinct_topics_before_first_valid'] = len(before_topics[str(node['client'])])
        node['distinct_discarded_topics_before_first_valid'] = len(before_discarded_topics[str(node['client'])])
        node['distinct_rejected_publishers_before_first_valid'] = len(before_publishers[str(node['client'])])
        for kind in ['topic_attempt','topic_rejected','publisher_rejected',
                     'application_receive','application_publish_attempt']:
            node[kind+'_before_first_valid'] = counts[kind]
    write_csv(Path(folder)/'clients.csv', nodes)
    write_csv(Path(folder)/'brokers.csv', broker_rows)
    write_csv(Path(folder)/'connection_errors.csv', errors)
    write_csv(Path(folder)/'topic_discards.csv', [dict(broker=b,node=n,reason=r,count=c)
              for (b,n,r),c in sorted(discovery_counts.items())])
    write_csv(Path(folder)/'publisher_discards.csv', [dict(broker=b,node=n,publisher=p,reason=r,count=c)
              for (b,n,p,r),c in sorted(publisher_discards.items())])
    write_csv(Path(folder)/'resources.csv', samples)
    return dict(application_and_transport_event_counts=dict(totals),
                application_message_types=dict(message_types), application_bytes=dict(application_bytes),
                first_valid_seconds=describe([n['first_valid_seconds'] for n in nodes]),
                first_stable_confirmed_seconds=describe([n['first_stable_confirmed_seconds'] for n in nodes]),
                hello_update_gap_seconds=describe(gaps), hello_age_seconds=describe(ages),
                welcome_received_gap_seconds=describe(received_gaps),
                relay_forward_gap_seconds=describe(forward_gaps),
                forwarded_ack_age_seconds=describe(status_ages),
                actual_relays=sum(bool(n['is_relay']) for n in nodes),
                reached_at_least_once=sum(n['first_valid_seconds'] is not None for n in nodes),
                hops=dict(Counter(n['hops'] for n in nodes if n['hops'] is not None)),
                peak_rss_bytes=max((s['rss_bytes'] for s in samples), default=0),
                peak_socket_descriptors=max((s['socket_descriptors'] for s in samples), default=0),
                peak_threads=max((s['threads'] for s in samples), default=0),
                stable_window_seconds=stable_seconds)
