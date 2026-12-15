"""Instantaneous model work must never enter the future-event heap."""
import random
import unittest

from mqtt_event_sim.model import ClientSpec, Config, Message, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, TimingProfile, simplified_overlay_profile


def profile(value=0.2):
    return simplified_overlay_profile({"status": "synthetic", "delays": {
        key: {"constant": value, "provenance": "synthetic_test"} for key in DELAYS}})


class InlineInstantaneousTests(unittest.TestCase):
    def future_only(self, sim):
        original = sim.loop.at
        original_after = sim.loop.after
        scheduled = []

        def at(when, callback, *args, **kwargs):
            self.assertGreater(when, sim.loop.now, callback.__name__)
            scheduled.append(callback.__name__)
            return original(when, callback, *args, **kwargs)

        sim.loop.at = at
        def after(delay, callback, *args, **kwargs):
            self.assertGreater(delay, 0, callback.__name__)
            scheduled.append(callback.__name__)
            return original_after(delay, callback, *args, **kwargs)
        sim.loop.after = after
        # The model may bind the validated network scheduler at construction.
        if sim._network_after == original_after:
            sim._network_after = after
        return scheduled

    def test_omitted_phases_do_not_enqueue_events_but_network_and_queue_do(self):
        cfg = Config(clients=3, brokers=2, topics=3, stability_window=1, max_time=50)
        topology = Topology([
            ClientSpec("relay", 1, True, {0: 0}, start_at=0),
            ClientSpec("late", 0, False, start_at=11),
            ClientSpec("searcher", 0, False, start_at=0),
        ], {0: 2, 1: 0}, origin_start_at=0)
        sim = Simulator(cfg, TimingProfile(profile()), topology)
        scheduled = self.future_only(sim)
        result = sim.run()
        self.assertEqual(result["outcome"], "converged")
        self.assertTrue({"_connect_end", "_receive", "_forward_start", "ack", "_timer_due"}
                        <= set(scheduled))
        self.assertFalse({"_origin_start", "_origin_send", "_attempt", "_check_message",
                          "_forward_send"} & set(scheduled))
        parents = {c["client"]: c["publisher"] for c in result["clients"]}
        self.assertEqual(parents["late"], "relay")

    def test_zero_network_samples_are_also_executed_directly(self):
        cfg = Config(clients=1, brokers=1, topics=1, stability_window=1, max_time=20)
        topology = Topology([ClientSpec("c", 0, False, start_at=0)], {0: 0}, origin_start_at=0)
        sim = Simulator(cfg, TimingProfile(profile(0)), topology)
        scheduled = self.future_only(sim)
        self.assertEqual(sim.run()["outcome"], "converged")
        self.assertNotIn("_receive", scheduled)
        self.assertNotIn("_connect_end", scheduled)

    def test_network_draws_cannot_change_initial_uniform_offsets(self):
        data = profile()
        data["delays"]["connect"] = {"samples": [0.1, 0.2, 0.3], "provenance": "synthetic_test"}
        timings = TimingProfile(data)
        cfg = Config(clients=8, brokers=1, topics=1, seed=19, max_time=30, stability_window=1)
        rng = random.Random(cfg.seed ^ 0xD311)
        timings.draw("origin_start", rng)
        expected = [timings.draw("client_start", rng) for _ in range(cfg.clients)]
        sim = Simulator(cfg, timings)
        sim.run()
        self.assertEqual([c.started_at for c in sim.clients.values()], expected)

    def test_compiled_timing_sources_preserve_draws_and_rng_state(self):
        data = profile()
        data["delays"]["connect"] = {"samples": [0.1, 0.2, 0.3], "provenance": "synthetic_test"}
        # A repeated sample array and a degenerate uniform still consume RNG.
        data["brokers"] = {"0": {
            "connect": {"samples": [0.2, 0.2], "provenance": "synthetic_test"},
            "subscribe_ack": {"uniform": [0.4, 0.4], "provenance": "synthetic_test"}}}
        timings = TimingProfile(data)
        cfg = Config(clients=1, brokers=2, topics=1)
        sim = Simulator(cfg, timings)
        reference = random.Random(cfg.seed ^ 0xD311)
        for _ in range(5):
            for broker in (None, 0, 1):
                for name in DELAYS:
                    self.assertEqual(sim.delay(name, broker), timings.draw(name, reference, broker))
        self.assertEqual(sim.rng.getstate(), reference.getstate())

    def test_expiry_at_current_time_does_not_select_or_forward_stale_message(self):
        sim = Simulator(Config(clients=1, brokers=1, topics=1, confirmations=1), TimingProfile(profile()))
        client = next(iter(sim.clients.values()))
        client.generation, client.phase, client.topic = 1, "searching", 0
        sim.brokers[0].listeners[0][client.spec.node] = 1
        self.future_only(sim)
        sim._queue_check(client, 1, Message("origin", 1, -sim.config.publisher_timeout), True, 0)
        self.assertEqual(client.phase, "unsubscribing")
        self.assertIsNone(client.parent)
        self.assertEqual(sim.counters["welcome_accepted"], 0)
        self.assertEqual(sim.counters["timer_expired"], 1)

    def test_immediate_expiry_cannot_overwrite_new_timer_handle(self):
        sim = Simulator(Config(clients=1, brokers=1, topics=1), TimingProfile(profile()))
        client = next(iter(sim.clients.values()))
        client.generation, client.phase = 1, "searching"
        sim._finish_attempt = lambda c, reason: sim._timer(c, 1, 1, "replacement")
        sim._timer(client, 1, 0, "immediate")
        self.assertIsNotNone(client.timer)
        self.assertEqual(client.timer.at, 1)
        self.assertFalse(client.timer.cancelled)


if __name__ == "__main__":
    unittest.main()
