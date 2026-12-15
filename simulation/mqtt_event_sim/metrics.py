"""Metrics on observed selections; no broker-wide publisher election."""
from collections import Counter, defaultdict
import random
import statistics
import math

from .collisions import sharing_probability


def describe(values):
    values = list(values)
    if not values:
        return {"n": 0, "mean": None, "median": None, "sample_std": None, "min": None, "max": None}
    return {"n": len(values), "mean": statistics.mean(values),
            "median": statistics.median(values), "sample_std": statistics.stdev(values) if len(values)>1 else None,
            "min": min(values), "max": max(values)}


def path_hops(parents, origin="origin"):
    """Resolve all paths in O(vertices + edges), including cycles and missing parents."""
    cache = {origin: 0}
    cycles = set()
    for start in parents:
        if start in cache:
            continue
        chain, positions = [], {}
        node = start
        while node not in cache and node in parents and node not in positions:
            positions[node] = len(chain)
            chain.append(node)
            node = parents[node]
        if node in positions:
            cycles.update(chain[positions[node]:])
            distance = None
        else:
            distance = cache.get(node)
        for member in reversed(chain):
            distance = None if distance is None else distance + 1
            cache[member] = distance
    return {node: cache.get(node) for node in parents}, sorted(cycles)


def intersection_metrics(sets, seed):
    """Full announcement-candidate sets only. Greedy is an upper bound, not an optimum."""
    if not sets:
        return {}
    sets = [set(s) for s in sets]
    target = set.intersection(*sets)
    universe = set.union(*sets) - target
    covered, remaining, greedy = set(), list(range(len(sets))), []
    while covered != universe:
        best = max(remaining, key=lambda i: len((universe-sets[i])-covered))
        gain = (universe-sets[best])-covered
        if not gain:
            raise AssertionError("The complement sets should cover the universe")
        covered.update(gain)
        greedy.append(best)
        remaining.remove(best)
    # At least one observed broker is needed even if every individual set is a singleton.
    if not greedy:
        greedy = [0]
    order = list(range(len(sets)))
    random.Random(seed).shuffle(order)
    result, random_count = None, 0
    for i in order:
        random_count += 1
        result = sets[i].copy() if result is None else result & sets[i]
        if result == target:
            break
    return {"scope": "full_configured_candidate_sets_without_discard_pruning",
            "intersection": sorted(target), "candidate_set_sizes": describe(map(len, sets)),
            "greedy_brokers_upper_bound": len(greedy), "random_brokers": random_count}


def collect(sim):
    parents = sim.current_parents()
    hops, cycles = path_hops(parents)
    by_broker = {b: defaultdict(int) for b in sim.brokers}
    served = defaultdict(set)
    clients = []
    for node, client in sim.clients.items():
        parent = parents.get(node)
        if parent is not None and hops.get(node) is not None:
            by_broker[client.spec.broker][parent] += 1
            served[parent].add(client.spec.broker)
        clients.append({"client": node, "relay": client.spec.relay, "broker": client.spec.broker,
                        "publisher": parent, "hops": hops.get(node), "attempts": client.attempts,
                        "retained_publisher": client.retained_publisher,
                        "status_publisher": parent,
                        "phase": client.phase, "selected_topic": client.topic, "started_at": client.started_at,
                        "last_accepted_at": client.last_accepted, "last_issued_at": client.last_issued_at,
                        "last_sequence": client.last_sequence,
                        "empty_topics": client.empty_topics, "publisher_rejections": client.publisher_rejections,
                        "distinct_rejected_publishers": len(client.rejected_publishers),
                        "first_valid_at": client.first_valid_at,
                        "attempts_at_first_valid": client.attempts_at_first_valid})
        if sim.config.terminal_leaves:
            clients[-1].update(leaf_settled=client.leaf_settled,
                               leaf_settled_at=client.leaf_settled_at)
    active_relays = [len(bs) for p, bs in served.items() if p != "origin"]
    topic_counts = {b: Counter({sim.topology.origin_channels[b]: 1}) for b in sim.brokers}
    for spec in sim.topology.clients:
        for broker, topic in spec.channels.items():
            topic_counts[broker][topic] += 1
    collisions = {}
    for broker, counts in topic_counts.items():
        total = sum(counts.values())
        shared = sum(n for n in counts.values() if n > 1)
        collisions[str(broker)] = {"publishers": total, "occupied_topics": len(counts),
            "publishers_sharing_topic": shared, "sharing_fraction": shared / total,
            "expected_sharing_fraction": sharing_probability(total, sim.config.topics)}
    design = (math.ceil(sim.config.clients * sim.config.relay_probability)
              if sim.config.design_relay_count is None else sim.config.design_relay_count)
    return {
        "outcome": "converged" if sim.converged else "not_converged",
        "stop_reason": sim.loop.stop_reason, "virtual_time": sim.loop.now,
        "convergence_time": sim.convergence_time, "events_executed": sim.loop.executed,
        "clients": clients, "connected_clients": sum(h is not None for h in hops.values()),
        "cycle_nodes": cycles, "relay_count": sum(c.spec.relay for c in sim.clients.values()),
        "publisher_counts_per_broker": {str(b): len(ps) for b, ps in by_broker.items()},
        "publisher_subscribers_per_broker": {str(b): dict(ps) for b, ps in by_broker.items()},
        "distinct_active_publishers": len(served),
        "active_publisher_broker_pairs": sum(len(bs) for bs in served.values()),
        "c1_active_relays_brokers_served": describe(active_relays),
        "c2_origin_brokers_served": len(served.get("origin", set())),
        "c3_publisher_rejections_per_client": describe(c.publisher_rejections for c in sim.clients.values()),
        "candidate_attempts_at_first_valid": describe(c.attempts_at_first_valid for c in sim.clients.values()
                                                       if c.attempts_at_first_valid is not None),
        "c4_hops_per_connected_client": describe(h for h in hops.values() if h is not None),
        "direct_clients": sum(h == 1 for h in hops.values()),
        "indirect_clients": sum(h is not None and h > 1 for h in hops.values()),
        "publisher_count_histogram": dict(sorted(Counter(len(ps) for ps in by_broker.values()).items())),
        "candidate_intersection": intersection_metrics(sim.candidate_sets(), sim.config.seed ^ 781),
        "topic_collisions": collisions,
        "topic_sizing": {"topics": sim.config.topics, "target": sim.config.collision_target,
            "design_relay_count": design, "design_publishers_per_broker_upper_bound": design + 1,
            "design_expected_sharing_fraction": sharing_probability(design + 1, sim.config.topics),
            "basis": "shared_design_budget_not_realized_relay_count"},
        "first_valid_path_time": describe(c.first_valid_at for c in sim.clients.values()
                                          if c.first_valid_at is not None),
        "client_setup_duration": describe(c.first_valid_at - c.started_at for c in sim.clients.values()
                                          if c.first_valid_at is not None),
        "counters": dict(sim.counters),
    }
