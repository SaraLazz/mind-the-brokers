"""Application-event model of retained pub/sub channels with local discovery.

Topics and messages are abstract identifiers. This module never opens sockets,
executes commands, imports the previous simulator, or implements a TGA.
"""
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from array import array
from bisect import bisect_left, bisect_right
import math
import random
from functools import partial

from .engine import BACKEND, EventGroup, EventLoop, plan_deliveries
from .metrics import collect, path_hops
from .collisions import minimum_topics


@dataclass(slots=True)
class Config:
    clients: int = 100
    brokers: int = 10
    relay_probability: float = 0.5
    relay_broker_fraction: float = 0.5
    topics: int = 500
    seed: int = 1
    welcome_interval: float = 10.0
    discovery_timeout: float = 2.0
    publisher_timeout: float = 120.0
    mqtt_timeout: float = 10.0
    retry_delay: float = 10.0
    connect_attempts: int = 5
    confirmations: int = 2
    stability_window: float = 60.0
    observation_interval: float = 0.5
    max_time: float = 3600.0
    max_events: int = 5_000_000
    announcement_mode: str = "welcome_only"
    require_retained: bool = True
    collision_target: float | None = None
    design_relay_count: int | None = None
    cache_observations: bool = True
    aggregate_empty_topics: bool = False
    terminal_leaves: bool = True
    puback_deadlines: bool = True
    # Independent operation failures are an explicit optional approximation.
    connect_failure: float = 0.0
    subscribe_failure: float = 0.0
    unsubscribe_failure: float = 0.0
    publish_failure: float = 0.0

    def __post_init__(self):
        for key in ("clients", "brokers", "topics", "connect_attempts", "confirmations", "max_events"):
            value = getattr(self, key)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{key} must be a positive integer")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        for key in ("relay_probability", "relay_broker_fraction", "connect_failure", "subscribe_failure", "unsubscribe_failure", "publish_failure"):
            value = getattr(self, key)
            if isinstance(value, bool) or not math.isfinite(value) or not 0 <= value <= 1:
                raise ValueError(f"{key} must lie in [0,1]")
        for key in ("welcome_interval", "discovery_timeout", "publisher_timeout", "mqtt_timeout",
                    "observation_interval", "max_time"):
            value = getattr(self, key)
            if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{key} must be finite and positive")
        for key in ("retry_delay", "stability_window"):
            value = getattr(self, key)
            if isinstance(value, bool) or not math.isfinite(value) or value < 0:
                raise ValueError(f"{key} must be finite and nonnegative")
        if self.announcement_mode not in ("welcome_only", "bootstrap"):
            raise ValueError("announcement_mode must be welcome_only or bootstrap")
        for key in ("require_retained", "cache_observations", "aggregate_empty_topics", "terminal_leaves", "puback_deadlines"):
            if not isinstance(getattr(self, key), bool):
                raise ValueError(f"{key} must be boolean")
        if self.design_relay_count is not None and (isinstance(self.design_relay_count, bool)
                or not isinstance(self.design_relay_count, int) or self.design_relay_count < 0):
            raise ValueError("design_relay_count must be a nonnegative integer")
        if self.collision_target is not None:
            design = (math.ceil(self.clients * self.relay_probability)
                      if self.design_relay_count is None else self.design_relay_count)
            self.topics = max(self.topics, minimum_topics(design + 1, self.collision_target))


@dataclass(slots=True)
class ClientSpec:
    node: str
    broker: int
    relay: bool
    channels: dict = field(default_factory=dict)
    start_at: float | None = None


@dataclass(slots=True)
class Topology:
    clients: list
    origin_channels: dict
    origin_start_at: float | None = None

    @classmethod
    def generate(cls, config):
        rng = random.Random(config.seed)
        clients = []
        brokers = list(range(config.brokers))
        for i in range(config.clients):
            relay = rng.random() < config.relay_probability
            broker = rng.choice(brokers)
            channels = {}
            if relay:
                selected = rng.sample(brokers, math.ceil(config.relay_broker_fraction*config.brokers))
                channels = {b: rng.randrange(config.topics) for b in selected if b != broker}
            clients.append(ClientSpec(f"client-{i}", broker, relay, channels))
        return cls(clients, {b: rng.randrange(config.topics) for b in brokers})

    def validate(self, config):
        if len(self.clients) != config.clients or len({c.node for c in self.clients}) != config.clients:
            raise ValueError("Topology must contain exactly the requested number of distinct clients")
        if set(self.origin_channels) != set(range(config.brokers)):
            raise ValueError("The origin must have one channel at each broker")
        for spec in self.clients:
            if not spec.node or spec.node == "origin" or spec.broker not in self.origin_channels:
                raise ValueError("Invalid client identity or upstream broker")
            if spec.channels and not spec.relay:
                raise ValueError("Only forwarding clients may have downstream channels")
            if spec.broker in spec.channels:
                raise ValueError("A forwarding client cannot publish at its upstream physical broker")
            if spec.start_at is not None and (not math.isfinite(spec.start_at) or spec.start_at < 0):
                raise ValueError("Invalid explicit client start time")
            for b, topic in spec.channels.items():
                if b not in self.origin_channels or not isinstance(topic, int) or not 0 <= topic < config.topics:
                    raise ValueError("Invalid downstream channel")
        if any(not isinstance(t, int) or not 0 <= t < config.topics for t in self.origin_channels.values()):
            raise ValueError("Invalid origin channel")
        if self.origin_start_at is not None and (not math.isfinite(self.origin_start_at) or self.origin_start_at < 0):
            raise ValueError("Invalid origin start time")


@dataclass(frozen=True, slots=True)
class Message:
    publisher: str
    sequence: int
    issued_at: float
    kind: str = "welcome"


@dataclass(slots=True)
class Broker:
    retained: dict = field(default_factory=dict)
    listeners: dict = field(default_factory=lambda: defaultdict(dict))


@dataclass(slots=True)
class Connection:
    connected: bool = False
    connecting: bool = False
    waiters: list = field(default_factory=list)


@dataclass(slots=True)
class Client:
    spec: ClientSpec
    started_at: float | None = None
    generation: int = 0
    next_topic: int = 0
    topic: int | None = None
    phase: str = "not_started"
    buffer: list = field(default_factory=list)
    candidate: str | None = None
    retained_publisher: str | None = None
    empty_span: object = None
    parent: str | None = None
    last_sequence: int = -1
    welcome_count: int = 0
    last_accepted: float | None = None
    last_issued_at: float | None = None
    timer: object = None
    timer_deadline: float | None = None
    timer_generation: int | None = None
    timer_reason: str | None = None
    timer_sequence: int | None = None
    attempts: int = 0
    empty_topics: int = 0
    publisher_rejections: int = 0
    rejected_publishers: set = field(default_factory=set)
    first_valid_at: float | None = None
    attempts_at_first_valid: int | None = None
    forward_busy: set = field(default_factory=set)
    forward_pending: dict = field(default_factory=dict)
    forward_ack: dict | None = None
    leaf_settled: bool = False
    leaf_settled_at: float | None = None
    leaf_events: object = None


class Simulator:
    def __init__(self, config, timings, topology=None, trace=None, progress=None, should_stop=None):
        self.config, self.timings = config, timings
        self.topology = topology or Topology.generate(config)
        self.topology.validate(config)
        self.loop = EventLoop()
        self.rng = random.Random(config.seed ^ 0xD311)
        self.failure_rng = random.Random(config.seed ^ 0xFA11)
        # Resolve broker overrides once. Constants do not need a sampling call;
        # empirical/uniform distributions retain their original RNG draws.
        self._delay_sources = {}
        for broker in (None, *range(config.brokers)):
            overrides = timings.overrides.get(str(broker), {})
            sources = self._delay_sources[broker] = {}
            for name, default in timings.delays.items():
                distribution = overrides.get(name, default)
                if distribution.uniform is not None:
                    sources[name] = partial(self.rng.uniform, *distribution.uniform)
                elif len(distribution.samples) == 1:
                    sources[name] = distribution.samples[0]
                else:
                    sources[name] = partial(self.rng.choice, distribution.samples)
        network_delays = ("connect", "subscribe_ack", "unsubscribe_ack", "publish_ack",
                          "retained_delivery", "live_delivery", "forward_queue")
        positive_network = all(
            (d.uniform[0] if d.uniform is not None else min(d.samples)) > 0
            for broker in range(config.brokers)
            for name in network_delays
            for d in (timings.overrides.get(str(broker), {}).get(name, timings.delays[name]),))
        self._network_after = self.loop.after if positive_network else self._after
        self._instant_checks = all(self._delay_sources[b]["message_check"] == 0
                                   for b in range(config.brokers))
        self._batch_deliveries = {}
        if config.terminal_leaves and plan_deliveries is not None:
            for broker in range(config.brokers):
                distribution = timings.overrides.get(str(broker), {}).get("live_delivery", timings.delays["live_delivery"])
                if distribution.uniform is None and min(distribution.samples) > 0:
                    self._batch_deliveries[broker] = partial(plan_deliveries, distribution.samples,
                        self.rng.getrandbits, len(distribution.samples).bit_length())
        self.brokers = {b: Broker() for b in range(config.brokers)}
        self.clients = {spec.node: Client(spec) for spec in self.topology.clients}
        # Tracing keeps explicit ACK events and their original timestamps.
        self._defer_pubacks = config.puback_deadlines and trace is None
        self._bootstrap_acks = []
        self._pubacks_deferred = self._pubacks_materialized = 0
        if self._defer_pubacks:
            for client in self.clients.values():
                if client.spec.relay:
                    client.forward_ack = {}
        self.connections = {}
        self.counters = Counter()
        self.trace = trace
        self.progress = progress
        self.should_stop = should_stop
        self.timeline = []
        self.sequence = 0
        self.origin_enabled = True
        self.converged = False
        self.convergence_time = None
        self.stable_since = None
        self._ran = False
        self._graph_revision = 0
        self._observation_cache = None
        self._observed_parents = dict.fromkeys(self.clients)
        self._observed_hops = dict.fromkeys(self.clients)
        self._children = defaultdict(set)
        self._connected = self._direct = 0
        self._next_freshness_check = math.inf
        self.aggregate_empty = config.aggregate_empty_topics and trace is None and self._safe_to_aggregate()
        self._occupied_topics = {}
        if self.aggregate_empty:
            occupied = {b: {topic} for b, topic in self.topology.origin_channels.items()}
            for spec in self.topology.clients:
                for broker, topic in spec.channels.items():
                    occupied[broker].add(topic)
            self._occupied_topics = {b: sorted(topics) for b, topics in occupied.items()}

    def _safe_to_aggregate(self):
        if any((self.config.connect_failure, self.config.subscribe_failure,
                self.config.unsubscribe_failure, self.config.publish_failure)):
            return False
        for broker in self.brokers:
            for name in ("subscribe_ack", "unsubscribe_ack"):
                d = self.timings.overrides.get(str(broker), {}).get(name, self.timings.delays[name])
                low, high = d.uniform if d.uniform is not None else (min(d.samples), max(d.samples))
                if low <= 0 or high > self.config.mqtt_timeout:
                    return False
            d = self.timings.overrides.get(str(broker), {}).get(
                "next_topic_prepare", self.timings.delays["next_topic_prepare"])
            if d.uniform is not None or d.samples != (0.0,):
                return False
        return True

    def delay(self, name, broker=None):
        source = self._delay_sources[broker][name]
        return source() if callable(source) else source

    def _after(self, delay, callback, *args):
        # Instantaneous model work runs in the current callback, without an
        # Event object, heap insertion or subsequent event-loop dispatch.
        if delay == 0:
            callback(*args)
            return None
        return self.loop.after(delay, callback, *args)

    def _at(self, when, callback, *args):
        if when == self.loop.now:
            callback(*args)
            return None
        return self.loop.at(when, callback, *args)

    def record(self, event, **data):
        self.counters[event] += 1
        if event in ("parent_selected", "path_lost"):
            self._graph_revision += 1
            client = self.clients[data["node"]]
            self._update_observed_parent(client.spec.node, None if event == "path_lost" else client.parent)
            if client.parent is not None:
                self._next_freshness_check = min(self._next_freshness_check,
                    min(client.last_accepted, client.last_issued_at) + self.config.publisher_timeout)
        if self.trace:
            self.trace({"time": self.loop.now, "event": event, **data})

    def run(self):
        if self._ran:
            raise RuntimeError("Create a fresh Simulator for each run")
        self._ran = True
        origin_start = self.topology.origin_start_at
        origin_start = self.delay("origin_start") if origin_start is None else origin_start
        # Draw all initial offsets before executing any instantaneous startup
        # work, so network draws cannot change the sampled startup offsets.
        starts = []
        for client in self.clients.values():
            start = client.spec.start_at
            starts.append((self.delay("client_start") if start is None else start, client))
        self._at(origin_start, self._origin_start)
        for start, client in starts:
            self._at(start, self._client_start, client)
        del starts
        self._observe()
        self.loop.run(self.config.max_time, self.config.max_events)
        self._flush_puback_deadlines()
        for client in self.clients.values():
            if client.empty_span is not None:
                self._commit_empty_span(client, self.loop.now)
        result = collect(self)
        result.update(config=asdict(self.config), timing_profile=self.timings.describe(),
                      model_version=f"application-events-v7-puback-deadlines-{BACKEND}", timeline=self.timeline,
                      empty_topic_aggregation_used=self.aggregate_empty)
        if self.config.terminal_leaves:
            result["leaf_behavior"] = "terminal_after_rooted_confirmation"
            result["settled_leaves"] = sum(c.leaf_settled for c in self.clients.values())
        if self.config.puback_deadlines:
            result.update(puback_deadlines_used=self._defer_pubacks,
                          puback_events_deferred=self._pubacks_deferred,
                          puback_events_materialized=self._pubacks_materialized)
        return result

    def _connection(self, node, broker, done):
        key = (node, broker)
        connection = self.connections.get(key)
        if connection is None:
            connection = self.connections[key] = Connection()
        if connection.connected:
            done(True)
            return
        connection.waiters.append(done)
        if not connection.connecting:
            connection.connecting = True
            self._connect_attempt(node, broker, connection, 1)

    def _connect_attempt(self, node, broker, connection, attempt):
        if self.trace:
            self.record("connect_start", node=node, broker=broker, attempt=attempt)
        else:
            self.counters['connect_start'] += 1
        fail = self.failure_rng.random() < self.config.connect_failure
        sampled = self.delay("connect", broker)
        fail = fail or sampled > self.config.mqtt_timeout
        delay = self.config.mqtt_timeout if fail else sampled
        self._network_after(delay, self._connect_end, node, broker, connection, attempt, fail)

    def _connect_end(self, node, broker, connection, attempt, fail):
        self.record("connect_failure" if fail else "connect_ready", node=node, broker=broker)
        if fail and attempt < self.config.connect_attempts:
            self._after(self.config.retry_delay, self._connect_attempt, node, broker, connection, attempt+1)
            return
        connection.connected = not fail
        connection.connecting = False
        waiters, connection.waiters = connection.waiters, []
        for callback in waiters:
            callback(not fail)

    def _origin_start(self):
        if self.trace:
            self.record("origin_ready")
        else:
            self.counters['origin_ready'] += 1
        for broker, topic in self.topology.origin_channels.items():
            if self.config.announcement_mode == "bootstrap":
                self._publish("origin", broker, topic, Message("origin", -1, self.loop.now, "announcement"), None)
            self._origin_cycle(broker, topic)

    def _origin_cycle(self, broker, topic):
        if not self.origin_enabled:
            return
        started = self.loop.now
        self.sequence += 1
        message = Message("origin", self.sequence, started)
        if self.trace:
            self.record("welcome_created", node="origin", broker=broker, sequence=message.sequence)
        else:
            self.counters['welcome_created'] += 1
        if self._delay_sources[broker]['origin_build'] == 0:
            self._origin_send(broker, topic, started, message)
        else:
            self._after(self.delay("origin_build", broker), self._origin_send, broker, topic, started, message)

    def _origin_send(self, broker, topic, started, message):
        if not self.origin_enabled:
            return
        def done(ok):
            if self.origin_enabled:
                self._at(max(self.loop.now, started+self.config.welcome_interval), self._origin_cycle, broker, topic)
        self._publish("origin", broker, topic, message, done)

    def _publish(self, node, broker, topic, message, done, deferred_client=None):
        if self.trace:
            self.record("publish_requested", node=node, broker=broker, topic=topic, sequence=message.sequence)
        else:
            self.counters['publish_requested'] += 1
        def connected(ok):
            if not ok:
                if deferred_client is not None:
                    self._forward_done(deferred_client, broker, message.sequence, False)
                elif done is not None:
                    done(False)
                return
            # A queued forwarding job may have become stale during connection setup.
            if message.kind == "welcome" and node != "origin":
                client = self.clients[node]
                if not client.parent or self.loop.now-message.issued_at > self.config.publisher_timeout:
                    if self.trace:
                        self.record("forward_dropped", node=node, broker=broker, sequence=message.sequence)
                    else:
                        self.counters['forward_dropped'] += 1
                    if deferred_client is not None:
                        self._forward_done(deferred_client, broker, message.sequence, False)
                    elif done is not None:
                        done(False)
                    return
            self._send_publication(node, broker, topic, message, done, deferred_client)
        self._connection(node, broker, connected)

    def _send_publication(self, node, broker, topic, message, done, deferred_client=None):
        if self.trace:
            self.record("publish_send", node=node, broker=broker, topic=topic, sequence=message.sequence)
        else:
            self.counters['publish_send'] += 1
        dropped = self.failure_rng.random() < self.config.publish_failure
        sampled = self.delay("publish_ack", broker)
        fail = dropped or sampled > self.config.mqtt_timeout
        if not dropped:
            # Logical broker visibility at send is an explicit application-model abstraction.
            previous = self.brokers[broker].retained.get(topic)
            if previous is not None and previous.publisher != message.publisher:
                if self.trace:
                    self.record("retained_overwritten_by_other_publisher", node=node,
                                broker=broker, topic=topic, previous_publisher=previous.publisher)
                else:
                    self.counters['retained_overwritten_by_other_publisher'] += 1
            self.brokers[broker].retained[topic] = message
            listeners = self.brokers[broker].listeners[topic]
            batch = self._batch_deliveries.get(broker)
            if batch is not None and listeners:
                deliveries, tail = batch(listeners)
                for skipped, subscriber, generation, delivery in deliveries:
                    if skipped:
                        self.loop.reserve_sequences(skipped)
                        self.counters["leaf_deliveries_omitted"] += skipped
                    client = self.clients[subscriber]
                    if not client.spec.relay:
                        self._leaf_delivery_after(delivery, client, generation, message, False)
                    else:
                        self._network_after(delivery, self._receive, client, generation, message, False)
                if tail:
                    self.loop.reserve_sequences(tail)
                    self.counters["leaf_deliveries_omitted"] += tail
            else:
                for subscriber, generation in tuple(listeners.items()):
                    delivery = self.delay("live_delivery", broker)
                    if generation is None:
                        if delivery > 0:
                            self.loop.reserve_sequence()
                        self.counters["leaf_deliveries_omitted"] += 1
                        continue
                    client = self.clients[subscriber]
                    if self.config.terminal_leaves and not client.spec.relay:
                        self._leaf_delivery_after(delivery, client, generation, message, False)
                    else:
                        self._network_after(delivery, self._receive, client, generation, message, False)
        delay = self.config.mqtt_timeout if fail else sampled
        if self._defer_pubacks and delay > 0 and done is None:
            if deferred_client is None:
                self._bootstrap_acks.append((self.loop.now + delay, self.loop.reserve_sequence(), fail))
                self._pubacks_deferred += 1
                return
            if broker not in deferred_client.forward_pending:
                deferred_client.forward_ack[broker] = (
                    self.loop.now + delay, self.loop.reserve_sequence(), fail, topic, message.sequence)
                self._pubacks_deferred += 1
                return
        def finish():
            self.record("publish_failure" if fail else "publish_ack", node=node, broker=broker,
                        topic=topic, sequence=message.sequence)
            if deferred_client is not None:
                self._forward_done(deferred_client, broker, message.sequence, not fail)
            elif done is not None:
                done(not fail)
        self._network_after(delay, finish)

    def _ack_precedes_current_event(self, deadline, sequence):
        return (deadline < self.loop.now or
                (deadline == self.loop.now and sequence < self.loop.current_sequence))

    def _complete_forward_ack(self, client, broker, ack):
        _, _, failed, topic, sequence = ack
        self.record("publish_failure" if failed else "publish_ack", node=client.spec.node,
                    broker=broker, topic=topic, sequence=sequence)
        self._forward_done(client, broker, sequence, not failed)

    def _resolve_forward_ack(self, client, broker):
        ack = client.forward_ack.pop(broker, None)
        if ack is None:
            return
        deadline, sequence = ack[:2]
        if self._ack_precedes_current_event(deadline, sequence):
            # No intervening enqueue: the original ACK could only clear busy.
            failed = ack[2]
            self.counters["publish_failure" if failed else "publish_ack"] += 1
            self.counters["forward_failed" if failed else "forward_done"] += 1
            client.forward_busy.discard(broker)
        else:
            # Work arrived before the ACK. Restore precisely its original FIFO
            # position; queue-delay sampling still occurs at ACK time.
            self.loop.at(deadline, self._complete_forward_ack, client, broker, ack,
                         _sequence=sequence)
            self._pubacks_materialized += 1

    def _flush_puback_deadlines(self):
        if not self._defer_pubacks:
            return
        inclusive = self.loop.stop_reason in ("time_limit", "empty_queue")
        def completed(ack):
            return ((inclusive and ack[0] <= self.loop.now) or
                    self._ack_precedes_current_event(ack[0], ack[1]))
        waiting = []
        for ack in self._bootstrap_acks:
            if completed(ack):
                self.counters["publish_failure" if ack[2] else "publish_ack"] += 1
            else:
                waiting.append(ack)
        self._bootstrap_acks = waiting
        for client in self.clients.values():
            if client.forward_ack:
                for broker, ack in list(client.forward_ack.items()):
                    if completed(ack):
                        del client.forward_ack[broker]
                        if broker in client.forward_pending:
                            raise AssertionError("A pending forwarding job must materialize its PUBACK")
                        failed = ack[2]
                        self.counters["publish_failure" if failed else "publish_ack"] += 1
                        self.counters["forward_failed" if failed else "forward_done"] += 1
                        client.forward_busy.discard(broker)

    def _client_start(self, client):
        client.started_at = self.loop.now
        if self.trace:
            self.record("discovery_start", node=client.spec.node, broker=client.spec.broker)
        else:
            self.counters['discovery_start'] += 1
        if self.config.announcement_mode == "bootstrap":
            for broker, topic in client.spec.channels.items():
                self._publish(client.spec.node, broker, topic,
                              Message(client.spec.node, -1, self.loop.now, "announcement"), None)
        if self._delay_sources[client.spec.broker]['first_topic_prepare'] == 0:
            self._attempt(client)
        else:
            self._after(self.delay("first_topic_prepare", client.spec.broker), self._attempt, client)

    def _attempt(self, client):
        client.generation += 1
        generation = client.generation
        client.topic, client.next_topic = client.next_topic, (client.next_topic+1) % self.config.topics
        client.phase, client.buffer, client.candidate = "connecting", [], None
        client.retained_publisher = None
        client.last_sequence, client.welcome_count = -1, 0
        client.attempts += 1
        if self.trace:
            self.record("topic_attempt", node=client.spec.node, broker=client.spec.broker, topic=client.topic)
        else:
            self.counters['topic_attempt'] += 1
        def connected(ok):
            if client.generation != generation:
                return
            if not ok:
                self._finish_attempt(client, "connection_failed")
                return
            if self.aggregate_empty and self._aggregate_empty_span(client, generation):
                return
            self._subscribe(client, generation)
        self._connection(client.spec.node, client.spec.broker, connected)

    def _aggregate_empty_span(self, client, generation):
        broker, start = client.spec.broker, client.topic
        occupied = self._occupied_topics[broker]
        index = bisect_left(occupied, start)
        end = occupied[index] if index < len(occupied) else self.config.topics
        count = end - start
        if count < 2:
            return False
        boundaries = array('d')
        elapsed = 0.0
        for _ in range(count):
            elapsed += self.delay("subscribe_ack", broker)
            boundaries.append(elapsed)
            elapsed += self.config.discovery_timeout
            boundaries.append(elapsed)
            elapsed += self.delay("unsubscribe_ack", broker)
            boundaries.append(elapsed)
        client.empty_span = (self.loop.now, start, count, boundaries)
        client.phase = "empty_span"
        def finished():
            if client.generation == generation and client.empty_span is not None:
                self._commit_empty_span(client, self.loop.now, complete=True)
                self._prepare_next(client)
        self.loop.after(elapsed, finished)
        return True

    def _commit_empty_span(self, client, now, complete=False):
        began, start, count, boundaries = client.empty_span
        phases = len(boundaries) if complete else bisect_right(boundaries, now - began)
        starts = min(count, phases // 3 + 1)
        acked, expired, unacked = (phases + 2) // 3, (phases + 1) // 3, phases // 3
        client.attempts += starts - 1
        client.empty_topics += expired
        client.generation += starts - 1
        client.topic = start + starts - 1
        client.next_topic = (start + starts) % self.config.topics
        for event, amount in (("topic_attempt", starts - 1), ("subscribe_send", starts),
                ("subscribe_ack", acked), ("timer_started", acked), ("timer_expired", expired),
                ("topic_rejected", expired), ("unsubscribe_send", expired), ("unsubscribe_ack", unacked)):
            self.counters[event] += amount
        client.empty_span = None
        client.phase = "preparing" if phases == len(boundaries) else (
            "subscribing", "searching", "unsubscribing")[phases % 3]
        if self.trace:
            self.record("empty_topics_aggregated", node=client.spec.node,
                        completed=unacked, topics_started=starts)
        else:
            self.counters['empty_topics_aggregated'] += 1

    def _subscribe(self, client, generation):
        broker, topic = client.spec.broker, client.topic
        client.phase = "subscribing"
        if self.trace:
            self.record("subscribe_send", node=client.spec.node, broker=broker, topic=topic)
        else:
            self.counters['subscribe_send'] += 1
        dropped = self.failure_rng.random() < self.config.subscribe_failure
        sampled = self.delay("subscribe_ack", broker)
        fail = dropped or sampled > self.config.mqtt_timeout
        if not dropped:
            self.brokers[broker].listeners[topic][client.spec.node] = generation
            message = self.brokers[broker].retained.get(topic)
            if message is not None:
                delivery = self.delay("retained_delivery", broker)
                if self.config.terminal_leaves and not client.spec.relay:
                    self._leaf_delivery_after(delivery, client, generation, message, True)
                else:
                    self._network_after(delivery, self._receive, client, generation, message, True)
        delay = self.config.mqtt_timeout if fail else sampled
        def ack():
            if client.generation != generation or client.phase != "subscribing":
                return
            if fail:
                if self.trace:
                    self.record("subscribe_failure", node=client.spec.node, broker=broker, topic=topic)
                else:
                    self.counters['subscribe_failure'] += 1
                self._finish_attempt(client, "subscription_failed")
                return
            client.phase = "searching"
            if self.trace:
                self.record("subscribe_ack", node=client.spec.node, broker=broker, topic=topic)
            else:
                self.counters['subscribe_ack'] += 1
            self._timer(client, generation, self.config.discovery_timeout, "no_message")
            buffered, client.buffer = client.buffer, []
            for message, retained, received_at in buffered:
                if self._instant_checks:
                    self._check_message(client, generation, message, retained)
                else:
                    self._queue_check(client, generation, message, retained, received_at)
        self._network_after(delay, ack)

    def _leaf_delivery_after(self, delay, client, generation, message, retained):
        if client.leaf_settled:
            return
        if delay == 0:
            self._receive(client, generation, message, retained)
            return
        if client.leaf_events is None:
            client.leaf_events = EventGroup()
        self.loop.after(delay, self._receive, client, generation, message, retained,
                        _group=client.leaf_events)

    def _receive(self, client, generation, message, retained):
        if client.leaf_settled:
            return
        if generation != client.generation or client.phase not in ("subscribing", "searching", "selected"):
            return
        if self.trace:
            self.record("message_received", node=client.spec.node, publisher=message.publisher,
                        sequence=message.sequence, retained=retained)
        else:
            self.counters['message_received'] += 1
        if client.phase == "subscribing":
            client.buffer.append((message, retained, self.loop.now))
        elif self._instant_checks:
            self._check_message(client, generation, message, retained)
        else:
            self._queue_check(client, generation, message, retained, self.loop.now)

    def _queue_check(self, client, generation, message, retained, received_at):
        if client.leaf_settled:
            return
        # message_check measures receive -> decision, including local queueing.
        # An early retained delivery must not have its SUBACK wait counted twice.
        source = self._delay_sources[client.spec.broker]["message_check"]
        if source == 0:
            self._check_message(client, generation, message, retained)
            return
        checked_at = max(self.loop.now, received_at+self.delay("message_check", client.spec.broker))
        if checked_at == self.loop.now:
            self._check_message(client, generation, message, retained)
        elif self.config.terminal_leaves and not client.spec.relay:
            if client.leaf_events is None:
                client.leaf_events = EventGroup()
            self.loop.at(checked_at, self._check_message, client, generation, message, retained,
                         _group=client.leaf_events)
        else:
            self._at(checked_at, self._check_message, client, generation, message, retained)

    def _check_message(self, client, generation, message, retained):
        if client.leaf_settled:
            return
        if generation != client.generation or client.phase not in ("searching", "selected"):
            return
        if client.candidate is None and self.config.require_retained and not retained:
            if self.trace:
                self.record("live_ignored_before_retained", node=client.spec.node,
                            publisher=message.publisher)
            else:
                self.counters['live_ignored_before_retained'] += 1
            return
        if message.publisher == client.spec.node:
            if not client.candidate:
                client.candidate = message.publisher
                self._finish_attempt(client, "own_publisher")
            return
        if client.candidate and client.candidate != message.publisher:
            if self.trace:
                self.record("other_publisher_ignored", node=client.spec.node, publisher=message.publisher)
            else:
                self.counters['other_publisher_ignored'] += 1
            return
        if message.kind == "welcome" and self.loop.now-message.issued_at > self.config.publisher_timeout:
            if not client.candidate:
                client.candidate = message.publisher
                self._finish_attempt(client, "expired_welcome")
            return
        if client.candidate is None:
            client.candidate = message.publisher
            if retained:
                client.retained_publisher = message.publisher
            if self.trace:
                self.record("candidate_seen", node=client.spec.node, publisher=message.publisher)
            else:
                self.counters['candidate_seen'] += 1
            self._timer(client, generation, self.config.publisher_timeout, "no_new_welcome")
        if message.kind == "announcement":
            return
        if message.sequence <= client.last_sequence:
            return
        client.last_sequence = message.sequence
        client.welcome_count += 1
        remaining_age = max(0, message.issued_at+self.config.publisher_timeout-self.loop.now)
        self._timer(client, generation, remaining_age, "welcome_expired")
        # A message delivered exactly at its expiry has no remaining lifetime.
        # Immediate expiry may already have advanced discovery to a new attempt.
        if client.generation != generation or client.phase not in ("searching", "selected"):
            return
        if client.welcome_count < self.config.confirmations:
            return
        client.last_accepted = self.loop.now
        client.last_issued_at = message.issued_at
        if self.trace:
            self.record("welcome_accepted", node=client.spec.node, publisher=message.publisher, sequence=message.sequence)
        else:
            self.counters['welcome_accepted'] += 1
        if client.parent != message.publisher:
            client.parent, client.phase = message.publisher, "selected"
            self.stable_since = None
            self.record("parent_selected", node=client.spec.node, publisher=message.publisher)
            if self.trace:
                self.record("status_channel_bound", node=client.spec.node,
                            broker=client.spec.broker, publisher=message.publisher)
            else:
                self.counters['status_channel_bound'] += 1
        elif self._observed_parents[client.spec.node] != client.parent:
            self._update_observed_parent(client.spec.node, client.parent)
            self._next_freshness_check = min(self._next_freshness_check,
                min(client.last_accepted, client.last_issued_at) + self.config.publisher_timeout)
        if client.first_valid_at is None and self._has_root_path(client.spec.node):
            client.first_valid_at = self.loop.now
            client.attempts_at_first_valid = client.attempts
        if (self.config.terminal_leaves and not client.spec.relay
                and client.first_valid_at is not None):
            self._settle_leaf(client)
        if client.spec.relay:
            forwarded = Message(client.spec.node, message.sequence, message.issued_at)
            for broker in client.spec.channels:
                self._enqueue_forward(client, broker, forwarded)

    def _settle_leaf(self, client):
        if client.leaf_settled:
            return
        client.leaf_settled = True
        client.leaf_settled_at = self.loop.now
        self._cancel_timer(client)
        if client.leaf_events is not None:
            client.leaf_events.cancel()
        client.buffer.clear()
        # This is a passive subscription, not an MQTT unsubscribe.
        self.brokers[client.spec.broker].listeners[client.topic][client.spec.node] = None
        self.record("leaf_settled", node=client.spec.node, publisher=client.parent)

    def _timer(self, client, generation, duration, reason):
        if client.leaf_settled:
            return
        deadline = self.loop.now + duration
        pending = client.timer
        same_generation = client.timer_generation == generation
        if self.trace:
            self.record("timer_started", node=client.spec.node, deadline=deadline, reason=reason)
        else:
            self.counters['timer_started'] += 1
        client.timer_deadline = deadline
        client.timer_generation = generation
        client.timer_reason = reason
        # Reserving an integer is not scheduling an event. It preserves the
        # previous model's FIFO tie order at the actual expiration deadline.
        client.timer_sequence = self.loop.reserve_sequence() if duration > 0 else None
        if (duration > 0 and same_generation and pending is not None
                and pending.queued and not pending.cancelled and pending.at < deadline):
            return
        if pending is not None:
            pending.cancel()
        client.timer = None
        if duration == 0:
            self._timer_due(client, generation)
        else:
            client.timer = self.loop.at(deadline, self._timer_due, client, generation,
                                       _sequence=client.timer_sequence)

    def _timer_due(self, client, generation):
        if client.leaf_settled:
            return
        if client.generation != generation or client.timer_generation != generation:
            return
        client.timer = None
        if client.phase not in ("searching", "selected"):
            self._cancel_timer(client)
            return
        if self.loop.now < client.timer_deadline:
            client.timer = self.loop.at(client.timer_deadline, self._timer_due, client, generation,
                                       _sequence=client.timer_sequence)
            return
        reason = client.timer_reason
        self._cancel_timer(client)
        if self.trace:
            self.record("timer_expired", node=client.spec.node, reason=reason)
        else:
            self.counters['timer_expired'] += 1
        self._finish_attempt(client, reason)

    def _cancel_timer(self, client):
        if client.timer is not None:
            client.timer.cancel()
        client.timer = None
        client.timer_deadline = None
        client.timer_generation = None
        client.timer_reason = None
        client.timer_sequence = None

    def _finish_attempt(self, client, reason):
        if client.leaf_settled:
            return
        if client.phase in ("unsubscribing", "preparing"):
            return
        self._cancel_timer(client)
        if client.parent:
            self.record("path_lost", node=client.spec.node, reason=reason)
            client.parent, client.last_accepted, client.last_issued_at = None, None, None
            self.stable_since = None
        if reason == "no_message":
            client.empty_topics += 1
        if client.candidate:
            client.publisher_rejections += 1
            client.rejected_publishers.add(client.candidate)
        broker, topic = client.spec.broker, client.topic
        installed = self.brokers[broker].listeners[topic].pop(client.spec.node, None) is not None
        if self.trace:
            self.record("topic_rejected", node=client.spec.node, broker=broker, topic=topic, reason=reason)
        else:
            self.counters['topic_rejected'] += 1
        client.phase = "unsubscribing"
        generation = client.generation
        if installed:
            if self.trace:
                self.record("unsubscribe_send", node=client.spec.node, broker=broker, topic=topic)
            else:
                self.counters['unsubscribe_send'] += 1
            sampled = self.delay("unsubscribe_ack", broker)
            failed = self.failure_rng.random() < self.config.unsubscribe_failure or sampled > self.config.mqtt_timeout
            def done():
                if client.generation == generation:
                    self.record("unsubscribe_failure" if failed else "unsubscribe_ack",
                                node=client.spec.node, broker=broker, topic=topic)
                    if failed:
                        self.connections[(client.spec.node,broker)].connected = False
                    self._prepare_next(client)
            self._network_after(self.config.mqtt_timeout if failed else sampled, done)
        else:
            self._prepare_next(client)

    def _prepare_next(self, client):
        client.phase, client.buffer = "preparing", []
        if self._delay_sources[client.spec.broker]['next_topic_prepare'] == 0:
            self._attempt(client)
        else:
            self._after(self.delay("next_topic_prepare", client.spec.broker), self._attempt, client)

    def _enqueue_forward(self, client, broker, message):
        if client.forward_ack:
            self._resolve_forward_ack(client, broker)
        # One outstanding job per destination. Pending welcomes are coalesced to the latest.
        if broker in client.forward_pending:
            if self.trace:
                self.record("forward_coalesced", node=client.spec.node, broker=broker)
            else:
                self.counters['forward_coalesced'] += 1
        client.forward_pending[broker] = message
        if self.trace:
            self.record("forward_enqueued", node=client.spec.node, broker=broker, sequence=message.sequence)
        else:
            self.counters['forward_enqueued'] += 1
        if broker not in client.forward_busy:
            client.forward_busy.add(broker)
            self._network_after(self.delay("forward_queue", broker), self._forward_start, client, broker)

    def _forward_start(self, client, broker):
        message = client.forward_pending.pop(broker, None)
        if message is None:
            client.forward_busy.discard(broker)
            return
        if self.trace:
            self.record("forward_started", node=client.spec.node, broker=broker, sequence=message.sequence)
        else:
            self.counters['forward_started'] += 1
        if self._delay_sources[broker]['forward_prepare'] == 0:
            self._forward_send(client, broker, message)
        else:
            self._after(self.delay("forward_prepare", broker), self._forward_send, client, broker, message)

    def _forward_send(self, client, broker, message):
        if self._defer_pubacks:
            self._publish(client.spec.node, broker, client.spec.channels[broker], message,
                          None, deferred_client=client)
            return
        def done(ok):
            self._forward_done(client, broker, message.sequence, ok)
        self._publish(client.spec.node, broker, client.spec.channels[broker], message, done)

    def _forward_done(self, client, broker, sequence, ok):
        self.record("forward_done" if ok else "forward_failed", node=client.spec.node,
                    broker=broker, sequence=sequence)
        if broker in client.forward_pending:
            self._network_after(self.delay("forward_queue", broker), self._forward_start, client, broker)
        else:
            client.forward_busy.discard(broker)

    def current_parents(self):
        now = self.loop.now
        return {node: client.parent if client.leaf_settled or (client.last_accepted is not None and client.last_issued_at is not None
                and now-client.last_accepted <= self.config.publisher_timeout
                and now-client.last_issued_at <= self.config.publisher_timeout) else None
                for node, client in self.clients.items()}

    def _has_root_path(self, node):
        if self.loop.now < self._next_freshness_check:
            return self._observed_hops.get(node) is not None
        seen = set()
        while node != "origin":
            if node in seen or node not in self.clients:
                return False
            seen.add(node)
            client = self.clients[node]
            if client.parent is None or client.last_accepted is None:
                return False
            if not client.leaf_settled and self.loop.now-client.last_accepted > self.config.publisher_timeout:
                return False
            if not client.leaf_settled and (client.last_issued_at is None or self.loop.now-client.last_issued_at > self.config.publisher_timeout):
                return False
            node = client.parent
        return True

    def _update_observed_parent(self, node, parent):
        previous = self._observed_parents[node]
        if previous == parent:
            return
        if previous is not None:
            self._children[previous].discard(node)
        self._observed_parents[node] = parent
        if parent is not None:
            self._children[parent].add(node)
        affected, seen = [node], {node}
        for member in affected:
            for child in self._children.get(member, ()):
                if child not in seen:
                    seen.add(child)
                    affected.append(child)
        distance = (1 if parent == "origin" else
                    None if parent is None or parent in seen else
                    self._observed_hops[parent])
        if parent != "origin" and distance is not None:
            distance += 1
        for member in affected:
            previous_distance = self._observed_hops[member]
            if member == node:
                value = distance
            else:
                upstream = self._observed_parents[member]
                parent_distance = self._observed_hops.get(upstream)
                value = None if distance is None or parent_distance is None else parent_distance + 1
            self._observed_hops[member] = value
            self._connected += (value is not None) - (previous_distance is not None)
            self._direct += (value == 1) - (previous_distance == 1)

    def _observe(self):
        if self.should_stop is not None and self.should_stop():
            self.loop.stop("interrupted")
            return
        if self.config.cache_observations:
            if self.loop.now >= self._next_freshness_check:
                parents = self.current_parents()
                for node, parent in parents.items():
                    self._update_observed_parent(node, parent)
                self._next_freshness_check = min((
                    min(c.last_accepted, c.last_issued_at) + self.config.publisher_timeout
                    for c in self.clients.values() if c.parent is not None
                    and not c.leaf_settled
                    and c.last_accepted is not None and c.last_issued_at is not None
                    and parents[c.spec.node] is not None), default=math.inf)
            # Counts are maintained below by _update_observed_parent.
            connected, direct = self._connected, self._direct
            indirect = connected - direct
            cycles = ()
            self._observation_cache = (self._graph_revision, self._next_freshness_check,
                                       connected, direct, indirect, cycles)
            return self._record_observation(connected, direct, indirect, cycles)
        cached = self._observation_cache
        if (not self.config.cache_observations or cached is None
                or cached[0] != self._graph_revision or self.loop.now > cached[1]):
            parents = self.current_parents()
            hops, cycles = path_hops(parents)
            connected = sum(h is not None for h in hops.values())
            direct = sum(h == 1 for h in hops.values())
            indirect = sum(h is not None and h > 1 for h in hops.values())
            deadline = min((min(c.last_accepted, c.last_issued_at) + self.config.publisher_timeout
                            for c in self.clients.values() if c.parent is not None
                            and not c.leaf_settled
                            and c.last_accepted is not None and c.last_issued_at is not None),
                           default=math.inf)
            cached = (self._graph_revision, deadline, connected, direct, indirect, cycles)
            self._observation_cache = cached
        _, _, connected, direct, indirect, cycles = cached
        self._record_observation(connected, direct, indirect, cycles)

    def _record_observation(self, connected, direct, indirect, cycles):
        if connected == self.config.clients and not cycles:
            if self.stable_since is None:
                self.stable_since = self.loop.now
            if self.loop.now-self.stable_since >= self.config.stability_window:
                self.converged, self.convergence_time = True, self.loop.now
        else:
            self.stable_since = None
        self.timeline.append({"time": self.loop.now, "connected": connected,
                              "direct": direct,
                              "indirect": indirect,
                              "stable_for": 0 if self.stable_since is None else self.loop.now-self.stable_since})
        if self.progress is not None:
            self.progress(self.timeline[-1], self.loop.executed)
        if self.converged:
            self.loop.stop("converged")
        else:
            self.loop.after(self.config.observation_interval, self._observe)

    def candidate_sets(self):
        candidates = [{"origin"} for _ in self.brokers]
        for spec in self.topology.clients:
            for broker in spec.channels:
                candidates[broker].add(spec.node)
        return candidates
