"""Scheduling checks for the explicitly assumed U(0,10) client starts."""
from dataclasses import asdict
import math
from pathlib import Path
import random
import unittest

from mqtt_event_sim.model import Config, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, Distribution, TimingProfile


def profile():
    delays = {key: {"constant": 0.01, "provenance": "synthetic_test"}
              for key in DELAYS}
    delays["origin_start"]["constant"] = 0
    delays["client_start"] = {"uniform": [0, 10],
                              "provenance": "synthetic_assumption: independent U(0,10) start"}
    return {"status": "synthetic", "delays": delays}


class StartupTests(unittest.TestCase):
    def test_uniform_validation(self):
        for bounds in ([], [0], [0, 1, 2], [-1, 10], [10, 0],
                       [0, math.inf], [0, math.nan], [False, 10], [0, "10"]):
            with self.subTest(bounds=bounds), self.assertRaises(ValueError):
                Distribution.parse({"uniform": bounds, "provenance": "synthetic_test"})
        with self.assertRaises(ValueError):
            Distribution.parse({"uniform": [0, 10], "samples": [1],
                                "provenance": "synthetic_test"})

    def test_uniform_is_reproducible_and_described_as_an_assumption(self):
        timing = TimingProfile(profile())
        first, second = random.Random(42), random.Random(42)
        values = [timing.draw("client_start", first) for _ in range(100)]
        self.assertEqual(values, [timing.draw("client_start", second) for _ in range(100)])
        self.assertTrue(all(0 <= value <= 10 for value in values))
        self.assertGreater(len(set(values)), 1)
        description = timing.describe()["delays"]["client_start"]
        self.assertEqual(description["distribution"], "uniform")
        self.assertEqual((description["minimum"], description["maximum"]), (0, 10))
        data = profile()
        data["status"] = "empirical"
        with self.assertRaises(ValueError):
            TimingProfile(data)

    def test_client_starts_once_at_its_sampled_time_and_timers_remain_local(self):
        cfg = Config(clients=20, brokers=2, topics=100, relay_probability=0.5,
                     discovery_timeout=2, max_time=20, stability_window=60)
        events = []
        simulation = Simulator(cfg, TimingProfile(profile()), trace=events.append)
        topology = asdict(simulation.topology)
        result = simulation.run()
        starts = [e for e in events if e["event"] == "discovery_start"]
        reference = random.Random(cfg.seed ^ 0xD311)
        expected = [reference.uniform(0, 10) for _ in range(cfg.clients)]
        actual = {e["node"]: e["time"] for e in starts}
        self.assertEqual(len(starts), cfg.clients)
        for client, sampled in zip(simulation.clients, expected):
            self.assertEqual(actual[client], sampled)
        self.assertEqual(topology, asdict(Topology.generate(cfg)))
        self.assertTrue(any(c.spec.relay for c in simulation.clients.values()))
        self.assertTrue(any(not c.spec.relay for c in simulation.clients.values()))
        for event in events:
            if event["event"] == "timer_started" and event["reason"] == "no_message":
                self.assertAlmostEqual(event["deadline"] - event["time"], cfg.discovery_timeout)
        self.assertEqual(result["timing_profile"]["delays"]["client_start"]["distribution"], "uniform")

    def test_checked_in_scenario_uses_the_requested_window(self):
        root = Path(__file__).resolve().parents[1]
        timing = TimingProfile.load(root / "profiles/overlay-uniform-start-0-10.json")
        self.assertEqual(timing.delays["client_start"].uniform, (0, 10))
        self.assertEqual(timing.status, "mixed")


if __name__ == "__main__":
    unittest.main()
