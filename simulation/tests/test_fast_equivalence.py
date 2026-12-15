"""Independent differential checks against the untouched 0.4.0 simulator."""
from dataclasses import asdict
import importlib
import importlib.util
import json
from pathlib import Path
import random
import sys
import unittest

from mqtt_event_sim.metrics import path_hops
from mqtt_event_sim.model import Config, Simulator
from mqtt_event_sim.timing import DELAYS, TimingProfile, simplified_overlay_profile


REFERENCE = Path(__file__).resolve().parents[2] / "mqtt-event-simulator/mqtt_event_sim"
if REFERENCE.exists() and "_mqtt_reference" not in sys.modules:
    spec = importlib.util.spec_from_file_location("_mqtt_reference", REFERENCE / "__init__.py",
                                                submodule_search_locations=[str(REFERENCE)])
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)


def data():
    return simplified_overlay_profile({"status": "synthetic", "delays": {
        name: {"samples": [0.013, 0.031, 0.049], "provenance": "synthetic_test"}
        for name in DELAYS}})


class FastEquivalenceTests(unittest.TestCase):
    def test_incremental_paths_match_full_graph_with_cycles_and_disconnections(self):
        sim = Simulator(Config(clients=40, brokers=2), TimingProfile(data()))
        nodes = list(sim.clients)
        rng = random.Random(593)
        for step in range(2000):
            node, parent = rng.choice(nodes), rng.choice([None, "origin", *nodes])
            sim._update_observed_parent(node, parent)
            expected, _ = path_hops(sim._observed_parents)
            self.assertEqual(sim._observed_hops, expected, step)
            self.assertEqual(sim._connected, sum(v is not None for v in expected.values()), step)
            self.assertEqual(sim._direct, sum(v == 1 for v in expected.values()), step)

    @unittest.skipUnless(REFERENCE.exists(), "Reference workspace required for differential tests")
    def test_random_scenarios_preserve_results_traces_and_rng(self):
        reference_model = importlib.import_module("_mqtt_reference.model")
        reference_timing = importlib.import_module("_mqtt_reference.timing")
        for seed in range(160):
            with self.subTest(seed=seed):
                rng = random.Random(seed)
                values = dict(clients=rng.randint(2, 24), brokers=rng.randint(1, 4),
                              topics=rng.randint(1, 35), relay_probability=rng.choice([0, .25, .7, 1]),
                              relay_broker_fraction=rng.choice([.5, .75, 1]), seed=seed,
                              welcome_interval=rng.choice([.25, .71, 1, 2]),
                              discovery_timeout=rng.choice([.23, .5, 2]),
                              publisher_timeout=rng.choice([1.1, 2.9, 5, 120]),
                              stability_window=.6, observation_interval=rng.choice([.1, .25, .5]),
                              max_time=25, announcement_mode=rng.choice(["bootstrap", "welcome_only"]),
                              aggregate_empty_topics=bool(seed % 2), cache_observations=bool(seed % 5),
                              subscribe_failure=.03 if seed % 7 == 0 else 0,
                              publish_failure=.03 if seed % 11 == 0 else 0)
                timing_data = data()
                if seed % 13 == 0:
                    timing_data["delays"]["message_check"] = {
                        "samples": [0, .01, .04], "provenance": "synthetic_test"}
                if seed % 17 == 0:
                    timing_data["delays"]["live_delivery"] = {
                        "samples": [0, .013, .031], "provenance": "synthetic_test"}
                traces = [[], []] if seed % 3 == 0 else [None, None]
                sims = [reference_model.Simulator(reference_model.Config(**values),
                            reference_timing.TimingProfile(timing_data),
                            trace=None if traces[0] is None else traces[0].append),
                        Simulator(Config(**values, terminal_leaves=False, puback_deadlines=False), TimingProfile(timing_data),
                            trace=None if traces[1] is None else traces[1].append)]
                if seed % 4 == 0:
                    for sim in sims:
                        sim.loop.at(15, setattr, sim, "origin_enabled", False)
                results = [sim.run() for sim in sims]
                for result in results:
                    result.pop("model_version")
                    result["config"].pop("terminal_leaves", None)
                    result["config"].pop("puback_deadlines", None)
                if results[0] != results[1]:
                    different = [key for key in results[0] if results[0][key] != results[1][key]]
                    self.fail(f"seed={seed}; differing result fields={different}")
                self.assertEqual(traces[0], traces[1])
                self.assertEqual(sims[0].rng.getstate(), sims[1].rng.getstate())
                self.assertEqual(sims[0].failure_rng.getstate(), sims[1].failure_rng.getstate())


if __name__ == "__main__":
    unittest.main()
