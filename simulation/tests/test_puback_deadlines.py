"""Deferred PUBACKs must preserve protocol state, RNG and same-time ordering."""
from copy import deepcopy
from dataclasses import asdict
import random
import unittest

from mqtt_event_sim.engine import EventLoop, PythonEventLoop
from mqtt_event_sim.model import ClientSpec, Config, Connection, Message, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, TimingProfile


def semantic_result(result):
    result = deepcopy(result)
    for key in ("model_version", "events_executed", "puback_deadlines_used",
                "puback_events_deferred", "puback_events_materialized"):
        result.pop(key, None)
    result["config"].pop("puback_deadlines", None)
    return result


def profile(**overrides):
    delays = {key: {"constant": 0, "provenance": "synthetic_test"} for key in DELAYS}
    for key, value in overrides.items():
        delays[key] = {"constant": value, "provenance": "synthetic_test"}
    return TimingProfile({"status": "synthetic", "delays": delays})


class PubackDeadlineTests(unittest.TestCase):
    def fixture(self, enabled, ack=1, queue=.125, prepare=0, fail=0, timeout=10):
        cfg = Config(clients=1, brokers=2, topics=1, puback_deadlines=enabled,
                     publish_failure=fail, mqtt_timeout=timeout)
        topology = Topology([ClientSpec("relay", 0, True, {1: 0}, start_at=0)], {0: 0, 1: 0})
        sim = Simulator(cfg, profile(publish_ack=ack, forward_queue=queue,
                                    forward_prepare=prepare), topology)
        client = sim.clients["relay"]
        client.parent, client.phase = "origin", "selected"
        sim.connections[("relay", 1)] = Connection(connected=True)
        sends = []
        original = sim._send_publication
        def send(*args, **kwargs):
            sends.append((sim.loop.now, args[3].sequence))
            return original(*args, **kwargs)
        sim._send_publication = send
        return sim, client, sends

    def finish(self, sim, client, sends, until=6):
        sim.loop.at(until, lambda: None)
        sim.loop.run(until)
        sim._flush_puback_deadlines()
        return (sends, dict(sim.counters), set(client.forward_busy),
                dict(client.forward_pending), sim.rng.getstate(), sim.failure_rng.getstate())

    def enqueue(self, sim, client, when, sequence):
        sim.loop.at(when, sim._enqueue_forward, client, 1, Message("relay", sequence, when))

    def test_loop_exposes_current_fifo_sequence_on_both_backends(self):
        for engine in (EventLoop, PythonEventLoop):
            loop, seen = engine(), []
            a = loop.at(1, lambda: seen.append(loop.current_sequence))
            b = loop.at(1, lambda: seen.append(loop.current_sequence))
            loop.run(2)
            self.assertEqual(seen, [a.sequence, b.sequence])

    def test_idle_ack_needs_no_event_and_later_enqueue_releases_busy(self):
        results = []
        for enabled in (False, True):
            sim, client, sends = self.fixture(enabled)
            self.enqueue(sim, client, 0, 1)
            self.enqueue(sim, client, 2, 2)
            results.append(self.finish(sim, client, sends))
            if enabled:
                self.assertEqual(sim._pubacks_deferred, 2)
                self.assertEqual(sim._pubacks_materialized, 0)
                self.assertEqual(sim.loop.executed, 5)  # 2 enqueues + 2 queue wakes + sentinel
        self.assertEqual(*results)

    def test_arrival_before_ack_restores_event_and_preserves_queue_time(self):
        results = []
        for enabled in (False, True):
            sim, client, sends = self.fixture(enabled)
            self.enqueue(sim, client, 0, 1)
            self.enqueue(sim, client, .5, 2)
            results.append(self.finish(sim, client, sends))
            if enabled:
                self.assertEqual(sim._pubacks_materialized, 1)
            self.assertEqual(sends, [(.125, 1), (1.25, 2)])
        self.assertEqual(*results)

    def test_equal_time_arrival_before_and_after_reserved_ack_order(self):
        for arrival_first in (False, True):
            results = []
            for enabled in (False, True):
                sim, client, sends = self.fixture(enabled)
                self.enqueue(sim, client, 0, 1)
                if arrival_first:
                    self.enqueue(sim, client, 1.125, 2)
                else:
                    sim.loop.at(.5, self.enqueue, sim, client, 1.125, 2)
                results.append(self.finish(sim, client, sends))
                if enabled:
                    self.assertEqual(sim._pubacks_materialized, int(arrival_first))
            self.assertEqual(*results)

    def test_pending_work_before_send_keeps_explicit_ack(self):
        results = []
        for enabled in (False, True):
            sim, client, sends = self.fixture(enabled, prepare=.5)
            self.enqueue(sim, client, 0, 1)
            self.enqueue(sim, client, .3, 2)
            results.append(self.finish(sim, client, sends))
            self.assertEqual(sends, [(.625, 1), (2.25, 2)])
        self.assertEqual(*results)

    def test_coalescing_failures_and_zero_delays_match(self):
        for args in ({"ack": 0, "queue": 0}, {"ack": 2, "queue": .125},
                     {"ack": 2, "timeout": .5}, {"ack": .25, "fail": 1}):
            with self.subTest(args=args):
                results = []
                for enabled in (False, True):
                    sim, client, sends = self.fixture(enabled, **args)
                    for index, when in enumerate((0, .2, .3, .4, 3)):
                        self.enqueue(sim, client, when, index + 1)
                    results.append(self.finish(sim, client, sends))
                self.assertEqual(*results)

    def test_stop_at_ack_deadline_counts_only_acks_preceding_stop(self):
        for stop_first in (False, True):
            results = []
            for enabled in (False, True):
                sim, client, sends = self.fixture(enabled)
                if stop_first:
                    sim.loop.at(1.125, sim.loop.stop, "test_stop")
                self.enqueue(sim, client, 0, 1)
                if not stop_first:
                    sim.loop.at(.5, sim.loop.at, 1.125, sim.loop.stop, "test_stop")
                sim.loop.run(5)
                sim._flush_puback_deadlines()
                results.append((dict(sim.counters), set(client.forward_busy)))
                self.assertEqual(sim.counters.get("publish_ack", 0), int(not stop_first))
            self.assertEqual(*results)

    def test_time_horizon_flushes_completed_bootstrap_but_not_future_acks(self):
        for enabled in (False, True):
            sim, client, sends = self.fixture(enabled)
            sim._send_publication("origin", 0, 0, Message("origin", -1, 0, "announcement"), None)
            sim.loop.at(.5, sim._send_publication, "origin", 0, 0,
                        Message("origin", -1, .5, "announcement"), None)
            sim.loop.at(2, lambda: None)
            sim.loop.run(1)
            sim._flush_puback_deadlines()
            self.assertEqual(sim.counters.get("publish_ack", 0), 1)
            self.assertEqual(sim.brokers[0].retained[0].issued_at, .5)

    def test_trace_uses_explicit_ack_events_with_original_timestamps(self):
        results, traces = [], []
        for enabled in (False, True):
            trace = []; traces.append(trace)
            cfg = Config(clients=5, brokers=2, topics=3, max_time=20,
                         stability_window=1, puback_deadlines=enabled,
                         announcement_mode="bootstrap")
            sim = Simulator(cfg, profile(publish_ack=.25, forward_queue=.01), trace=trace.append)
            results.append(sim.run())
            self.assertEqual(sim._pubacks_deferred, 0)
        self.assertEqual(semantic_result(results[0]), semantic_result(results[1]))
        self.assertEqual(results[0]["events_executed"], results[1]["events_executed"])
        self.assertEqual(*traces)

    def test_random_scenarios_match_full_results_rng_and_final_forwarding_state(self):
        for seed in range(180):
            with self.subTest(seed=seed):
                rng = random.Random(seed)
                cfg = Config(clients=rng.randint(2, 15), brokers=rng.randint(1, 4),
                             topics=rng.randint(1, 10), relay_probability=rng.choice([0, .25, .8, 1]),
                             seed=seed, max_time=9, max_events=200000,
                             welcome_interval=rng.choice([.13, .5, 1]),
                             discovery_timeout=.25, publisher_timeout=rng.choice([.7, 3, 120]),
                             mqtt_timeout=rng.choice([.25, 2]), stability_window=.7,
                             observation_interval=.125, terminal_leaves=bool(seed % 2),
                             announcement_mode=rng.choice(["bootstrap", "welcome_only"]),
                             publish_failure=.15 if seed % 7 == 0 else 0,
                             connect_failure=.1 if seed % 11 == 0 else 0)
                data = {"status": "synthetic", "delays": {key: {
                    "samples": [.013, .031, .049], "provenance": "synthetic_test"} for key in DELAYS}}
                data["delays"]["client_start"] = {"uniform": [0, 1], "provenance": "synthetic_test"}
                data["delays"]["publish_ack"] = {"samples": [0, .08, .4, 1.2], "provenance": "synthetic_test"}
                for key in ("origin_build", "first_topic_prepare", "next_topic_prepare", "message_check", "forward_prepare"):
                    if seed % 3:
                        data["delays"][key] = {"constant": 0, "provenance": "synthetic_test"}
                sims, results = [], []
                for enabled in (False, True):
                    values = asdict(cfg); values["puback_deadlines"] = enabled
                    sim = Simulator(Config(**values), TimingProfile(data))
                    if seed % 5 == 0:
                        sim.loop.at(3, setattr, sim, "origin_enabled", False)
                    sims.append(sim); results.append(sim.run())
                self.assertEqual(semantic_result(results[0]), semantic_result(results[1]))
                self.assertEqual(sims[0].rng.getstate(), sims[1].rng.getstate())
                self.assertEqual(sims[0].failure_rng.getstate(), sims[1].failure_rng.getstate())
                self.assertLessEqual(results[1]["events_executed"], results[0]["events_executed"])
                for node in sims[0].clients:
                    a, b = sims[0].clients[node], sims[1].clients[node]
                    self.assertEqual(a.forward_busy, b.forward_busy, node)
                    self.assertEqual(a.forward_pending, b.forward_pending, node)


if __name__ == "__main__":
    unittest.main()
