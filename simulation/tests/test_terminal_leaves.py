"""Confirmed non-relays have no further delivery/check/timeout events."""
from dataclasses import asdict
import unittest

from mqtt_event_sim.engine import EventGroup, EventLoop
from mqtt_event_sim.model import ClientSpec, Config, Message, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, TimingProfile, simplified_overlay_profile


def timings(check=0):
    data = simplified_overlay_profile({"status": "synthetic", "delays": {
        key: {"constant": .02, "provenance": "synthetic_test"} for key in DELAYS}})
    data["delays"]["message_check"] = {"constant": check, "provenance": "synthetic_test"}
    return TimingProfile(data)


class TerminalLeafTests(unittest.TestCase):
    def manual_leaf(self, check=0):
        cfg = Config(clients=1, brokers=1, topics=1, confirmations=1, terminal_leaves=True)
        sim = Simulator(cfg, timings(check))
        leaf = next(iter(sim.clients.values()))
        leaf.spec.relay = False
        leaf.generation, leaf.phase, leaf.topic = 1, "searching", 0
        return sim, leaf

    def test_event_group_cancels_pending_callbacks_without_executing_them(self):
        loop, seen, group = EventLoop(), [], EventGroup()
        loop.after(1, seen.append, "cancelled", _group=group)
        loop.after(2, seen.append, "normal")
        group.cancel()
        loop.run(3)
        self.assertEqual(seen, ["normal"])
        self.assertEqual(loop.executed, 1)

    def test_confirmation_cancels_inflight_receipts_and_timer(self):
        sim, leaf = self.manual_leaf()
        for delay in (1, 2, 3):
            sim._leaf_delivery_after(delay, leaf, 1, Message("origin", int(delay), 0), True)
        sim.loop.run(10)
        self.assertTrue(leaf.leaf_settled)
        self.assertEqual(leaf.leaf_settled_at, 1)
        self.assertEqual(sim.loop.executed, 1)
        self.assertEqual(sim.counters["message_received"], 1)
        self.assertEqual(sim.counters["welcome_accepted"], 1)
        self.assertIsNone(leaf.timer)
        self.assertTrue(leaf.leaf_events.cancelled)

    def test_confirmation_cancels_inflight_noninstant_checks(self):
        sim, leaf = self.manual_leaf(check=.5)
        sim._leaf_delivery_after(.1, leaf, 1, Message("origin", 1, 0), True)
        sim._leaf_delivery_after(.2, leaf, 1, Message("origin", 2, 0), True)
        sim.loop.run(10)
        self.assertTrue(leaf.leaf_settled)
        self.assertAlmostEqual(leaf.leaf_settled_at, .6)
        self.assertEqual(sim.counters["welcome_accepted"], 1)
        self.assertEqual(sim.loop.executed, 3)  # Two receipts and the first check.

    def test_no_new_check_is_queued_for_buffered_message_after_settlement(self):
        sim, leaf = self.manual_leaf(check=.5)
        sim._check_message(leaf, 1, Message("origin", 1, 0), True)
        self.assertTrue(leaf.leaf_settled)
        pending = len(sim.loop.queue)
        sim._queue_check(leaf, 1, Message("origin", 2, 0), False, 1)
        self.assertEqual(len(sim.loop.queue), pending)

    def test_fresh_welcomes_without_root_path_do_not_make_leaf_terminal(self):
        cfg = Config(clients=2, brokers=2, topics=1, confirmations=2)
        topology = Topology([ClientSpec("relay", 1, True, {0: 0}),
                             ClientSpec("leaf", 0, False)], {0: 0, 1: 0})
        sim = Simulator(cfg, timings(), topology)
        leaf, relay = sim.clients["leaf"], sim.clients["relay"]
        leaf.generation, leaf.phase, leaf.topic = 1, "searching", 0
        sim._check_message(leaf, 1, Message("relay", 1, 0), True)
        self.assertFalse(leaf.leaf_settled)
        sim._check_message(leaf, 1, Message("relay", 2, 0), False)
        self.assertEqual(leaf.parent, "relay")
        self.assertFalse(leaf.leaf_settled)
        relay.parent, relay.phase, relay.last_accepted, relay.last_issued_at = "origin", "selected", 0, 0
        sim.record("parent_selected", node="relay", publisher="origin")
        sim._check_message(leaf, 1, Message("relay", 3, 0), False)
        self.assertTrue(leaf.leaf_settled)
        self.assertEqual(leaf.first_valid_at, leaf.leaf_settled_at)

    def test_no_scheduled_leaf_callback_runs_after_settlement(self):
        cfg = Config(clients=3, brokers=2, topics=3, confirmations=2,
                     welcome_interval=1, discovery_timeout=.3, publisher_timeout=5,
                     stability_window=12, max_time=40, announcement_mode="bootstrap")
        topology = Topology([ClientSpec("relay", 1, True, {0: 0}, start_at=0),
                             ClientSpec("early", 0, False, start_at=0),
                             ClientSpec("late", 0, False, start_at=12)], {0: 2, 1: 0})
        events = []
        sim = Simulator(cfg, timings(), topology, trace=events.append)
        original_at, original_after = sim.loop.at, sim.loop.after

        def guarded(callback, values):
            recipients = [v for v in values if hasattr(v, "leaf_settled")]
            def execute(*args):
                for client in recipients:
                    self.assertFalse(client.leaf_settled, callback.__name__)
                return callback(*args)
            return execute

        def at(when, callback, *args, **kwargs):
            return original_at(when, guarded(callback, args), *args, **kwargs)

        def after(delay, callback, *args, **kwargs):
            return original_after(delay, guarded(callback, args), *args, **kwargs)

        sim.loop.at, sim.loop.after, sim._network_after = at, after, after
        result = sim.run()
        self.assertEqual(result["outcome"], "converged")
        self.assertEqual(result["settled_leaves"], 2)
        early = sim.clients["early"]
        self.assertGreater(sim.loop.now - early.last_issued_at, cfg.publisher_timeout)
        self.assertIsNone(sim.brokers[0].listeners[early.topic]["early"])
        self.assertTrue(sim.connections[("early", 0)].connected)
        self.assertFalse(sim.clients["relay"].leaf_settled)
        self.assertTrue(any(e["event"] == "welcome_accepted" and e.get("node") == "relay"
                            and e["time"] > early.leaf_settled_at + 10 for e in events))

    def test_relay_path_loss_invalidates_descendants_without_leaf_events(self):
        cfg = Config(clients=2, brokers=2, topics=3, confirmations=1,
                     welcome_interval=1, discovery_timeout=.3, publisher_timeout=3,
                     stability_window=100, max_time=12, announcement_mode="bootstrap")
        topology = Topology([ClientSpec("relay", 1, True, {0: 0}, start_at=0),
                             ClientSpec("leaf", 0, False, start_at=0)], {0: 2, 1: 0})
        events = []
        sim = Simulator(cfg, timings(), topology, trace=events.append)
        sim.loop.at(4, setattr, sim, "origin_enabled", False)
        result = sim.run()
        self.assertTrue(sim.clients["leaf"].leaf_settled)
        self.assertGreater(result["counters"].get("path_lost", 0), 0)
        self.assertEqual(result["connected_clients"], 0)
        self.assertEqual(sim.clients["leaf"].parent, "relay")
        self.assertFalse(any(e.get("node") == "leaf" and e["time"] > sim.clients["leaf"].leaf_settled_at
                             for e in events))

    def test_static_paths_and_random_streams_match_with_terminal_leaves_on_or_off(self):
        for seed in range(10):
            with self.subTest(seed=seed):
                cfg = Config(clients=25, brokers=4, topics=30, seed=seed,
                             relay_probability=.3, relay_broker_fraction=.75,
                             welcome_interval=1, discovery_timeout=.3, publisher_timeout=120,
                             stability_window=3, max_time=180, announcement_mode="bootstrap")
                sims, results = [], []
                for enabled in (False, True):
                    values = asdict(cfg); values["terminal_leaves"] = enabled
                    empirical = simplified_overlay_profile({"status": "synthetic", "delays": {
                        key: {"samples": [.013, .031, .049], "provenance": "synthetic_test"}
                        for key in DELAYS}})
                    sim = Simulator(Config(**values), TimingProfile(empirical))
                    sims.append(sim); results.append(sim.run())
                for field in ("outcome", "convergence_time", "connected_clients", "publisher_counts_per_broker",
                              "publisher_subscribers_per_broker", "c1_active_relays_brokers_served",
                              "c2_origin_brokers_served", "c3_publisher_rejections_per_client",
                              "c4_hops_per_connected_client", "first_valid_path_time", "candidate_attempts_at_first_valid"):
                    self.assertEqual(results[0][field], results[1][field], field)
                projection = lambda r: [(c["client"], c["publisher"], c["hops"], c["attempts"],
                                        c["first_valid_at"], c["attempts_at_first_valid"]) for c in r["clients"]]
                self.assertEqual(projection(results[0]), projection(results[1]))
                self.assertEqual(sims[0].rng.getstate(), sims[1].rng.getstate())
                self.assertEqual(sims[0].failure_rng.getstate(), sims[1].failure_rng.getstate())
                self.assertLess(results[1]["events_executed"], results[0]["events_executed"])


if __name__ == "__main__":
    unittest.main()
