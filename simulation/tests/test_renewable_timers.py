"""Compare deferred timers with the previous cancel-and-reinsert algorithm."""
from copy import deepcopy
import unittest

from mqtt_event_sim.model import Config, Simulator
from mqtt_event_sim.timing import DELAYS, TimingProfile, simplified_overlay_profile


def timings():
    data = simplified_overlay_profile({"status": "synthetic", "delays": {
        name: {"samples": [0.013, 0.031, 0.049], "provenance": "synthetic_test"}
        for name in DELAYS}})
    return TimingProfile(data)


class EagerTimersSimulator(Simulator):
    """Reference implementation used by version 0.3.0."""

    def _timer(self, client, generation, duration, reason):
        if client.timer:
            client.timer.cancel()
        self.record("timer_started", node=client.spec.node,
                    deadline=self.loop.now + duration, reason=reason)

        def expired():
            if client.generation == generation and client.phase in ("searching", "selected"):
                self.record("timer_expired", node=client.spec.node, reason=reason)
                self._finish_attempt(client, reason)

        if duration == 0:
            client.timer = None
            expired()
        else:
            client.timer = self._after(duration, expired)


class RenewableTimerTests(unittest.TestCase):
    def fixture(self, simulator=Simulator):
        sim = simulator(Config(clients=1, brokers=1, topics=1), timings())
        client = next(iter(sim.clients.values()))
        client.generation, client.phase, client.topic = 1, "searching", 0
        expired = []
        sim._finish_attempt = lambda c, reason: expired.append((sim.loop.now, reason))
        return sim, client, expired

    def test_twelve_renewals_need_only_two_heap_insertions(self):
        sim, client, expired = self.fixture()
        inserted = []
        original = sim.loop.at

        def at(when, callback, *args, **kwargs):
            if callback.__name__ == "_timer_due":
                inserted.append(when)
            return original(when, callback, *args, **kwargs)

        sim.loop.at = at
        sim._timer(client, 1, 120, "initial")
        first = client.timer

        def renew():
            sim._timer(client, 1, 120, "latest")
            self.assertIs(client.timer, first)

        for when in range(10, 120, 10):
            sim.loop.at(when, renew)
        sim.loop.run(229)
        self.assertEqual(expired, [])
        self.assertEqual(inserted, [120, 230])
        self.assertEqual(sim.loop.cancelled_pending, 0)
        sim.loop.run(231)
        self.assertEqual(expired, [(230, "latest")])
        self.assertIsNone(client.timer)
        self.assertIsNone(client.timer_deadline)
        self.assertEqual(sim.counters["timer_started"], 12)
        self.assertEqual(sim.counters["timer_expired"], 1)

    def test_deadline_before_pending_wake_is_scheduled_earlier(self):
        sim, client, expired = self.fixture()
        sim._timer(client, 1, 120, "initial")
        initial = client.timer
        sim.loop.at(10, sim._timer, client, 1, 40, "earlier")
        sim.loop.run(49)
        self.assertTrue(initial.cancelled)
        self.assertEqual(client.timer.at, 50)
        self.assertEqual(expired, [])
        sim.loop.run(130)
        self.assertEqual(expired, [(50, "earlier")])

    def test_shortened_deadline_after_pending_wake_can_keep_the_event(self):
        sim, client, expired = self.fixture()
        sim._timer(client, 1, 120, "initial")
        initial = client.timer
        sim.loop.at(10, sim._timer, client, 1, 220, "extended")
        sim.loop.at(20, sim._timer, client, 1, 130, "shortened")
        sim.loop.run(119)
        self.assertIs(client.timer, initial)
        self.assertEqual(client.timer_deadline, 150)
        sim.loop.run(240)
        self.assertEqual(expired, [(150, "shortened")])

    def test_cancelled_attempt_cannot_expire_later(self):
        sim, client, expired = self.fixture()
        sim._timer(client, 1, 10, "old")
        old = client.timer
        sim._cancel_timer(client)
        self.assertTrue(old.cancelled)
        self.assertIsNone(client.timer_generation)
        self.assertIsNone(client.timer_sequence)
        sim.loop.run(20)
        self.assertEqual(expired, [])

    def test_stale_generation_cannot_clear_new_timer(self):
        sim, client, expired = self.fixture()
        sim._timer(client, 1, 10, "old")
        client.generation = 2
        sim._timer(client, 2, 20, "new")
        current = client.timer
        sim._timer_due(client, 1)
        self.assertIs(client.timer, current)
        self.assertEqual(client.timer_deadline, 20)
        sim.loop.run(30)
        self.assertEqual(expired, [(20, "new")])

    def tie_scenario(self, simulator, other_first=False, equal_deadline=False):
        sim, client, events = self.fixture(simulator)
        sim._timer(client, 1, 20, "initial")
        end = 20 if equal_deadline else 50
        if other_first:
            sim.loop.at(end, events.append, "other")
        sim.loop.at(5, sim._timer, client, 1, end - 5, "renewed")
        if not other_first:
            sim.loop.at(10, sim.loop.at, end, events.append, "other")
        sim.loop.run(60)
        return events

    def test_deferred_insertion_preserves_both_FIFO_tie_orders(self):
        for other_first in (False, True):
            with self.subTest(other_first=other_first):
                old = self.tie_scenario(EagerTimersSimulator, other_first)
                new = self.tie_scenario(Simulator, other_first)
                self.assertEqual(new, old)
                self.assertEqual(new.index("other"), 0 if other_first else 1)

    def test_same_deadline_renewal_preserves_FIFO_order(self):
        for other_first in (False, True):
            with self.subTest(other_first=other_first):
                self.assertEqual(self.tie_scenario(Simulator, other_first, True),
                                 self.tie_scenario(EagerTimersSimulator, other_first, True))

    def test_complete_traces_and_results_match_previous_timers(self):
        for seed in range(20):
            with self.subTest(seed=seed):
                cfg = Config(clients=12, brokers=3, topics=8, relay_probability=0.45,
                             relay_broker_fraction=0.75, seed=seed, welcome_interval=0.71,
                             discovery_timeout=0.23, publisher_timeout=2.9,
                             stability_window=0.6, observation_interval=0.1, max_time=25,
                             announcement_mode="bootstrap", aggregate_empty_topics=bool(seed % 2),
                             subscribe_failure=0.03 if seed % 3 == 0 else 0)
                old_trace, new_trace = [], []
                old_sim = EagerTimersSimulator(deepcopy(cfg), timings(), trace=old_trace.append)
                new_sim = Simulator(deepcopy(cfg), timings(), trace=new_trace.append)
                if seed % 4 == 0:
                    for sim in (old_sim, new_sim):
                        sim.loop.at(15, setattr, sim, "origin_enabled", False)
                old, new = old_sim.run(), new_sim.run()
                old.pop("events_executed")
                new.pop("events_executed")
                self.assertEqual(new, old)
                self.assertEqual(new_trace, old_trace)
                self.assertEqual(new_sim.rng.getstate(), old_sim.rng.getstate())
                self.assertEqual(new_sim.failure_rng.getstate(), old_sim.failure_rng.getstate())

    def test_complete_results_match_with_empty_topic_aggregation(self):
        for seed in range(10):
            with self.subTest(seed=seed):
                cfg = Config(clients=20, brokers=3, topics=80, relay_probability=0.25,
                             relay_broker_fraction=0.75, seed=seed, welcome_interval=0.71,
                             discovery_timeout=0.23, publisher_timeout=2.9,
                             stability_window=0.6, observation_interval=0.1, max_time=50,
                             announcement_mode="bootstrap", aggregate_empty_topics=True)
                old_sim = EagerTimersSimulator(deepcopy(cfg), timings())
                new_sim = Simulator(deepcopy(cfg), timings())
                old, new = old_sim.run(), new_sim.run()
                self.assertTrue(new["empty_topic_aggregation_used"])
                old.pop("events_executed")
                new.pop("events_executed")
                self.assertEqual(new, old)
                self.assertEqual(new_sim.rng.getstate(), old_sim.rng.getstate())


if __name__ == "__main__":
    unittest.main()
