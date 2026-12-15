"""Checks of the agreed network/queue abstraction and its actual event order."""
from copy import deepcopy
import json
from pathlib import Path
import random
import unittest

from mqtt_event_sim.cli import DEFAULT_CONFIG, DEFAULT_TIMING
from mqtt_event_sim.model import ClientSpec, Config, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, TimingProfile, simplified_overlay_profile


def source_profile():
    return {"status": "synthetic", "delays": {
        key: {"constant": 0.2, "provenance": "synthetic_test"} for key in DELAYS},
        "brokers": {"0": {key: {"constant": 0.2, "provenance": "synthetic_test"}
                          for key in DELAYS}}}


class SimplifiedTests(unittest.TestCase):
    def test_empirical_inputs_preserved_and_no_broker_can_reactivate_local_delays(self):
        source = source_profile()
        before = deepcopy(source)
        simplified = simplified_overlay_profile(source)
        self.assertEqual(source, before)
        active = {"connect", "subscribe_ack", "unsubscribe_ack", "publish_ack",
                  "retained_delivery", "live_delivery", "forward_queue"}
        omitted = {"origin_start", "first_topic_prepare", "next_topic_prepare",
                   "message_check", "origin_build", "forward_prepare"}
        self.assertEqual(set(simplified["brokers"]["0"]), active)
        for key in active:
            self.assertEqual(simplified["delays"][key], source["delays"][key])
            self.assertEqual(simplified["brokers"]["0"][key], source["brokers"]["0"][key])
        timing = TimingProfile(simplified)
        for broker in (None, 0, 1):
            for key in omitted:
                self.assertEqual(timing.draw(key, random.Random(1), broker), 0)
        self.assertEqual(timing.delays["client_start"].uniform, (0, 10))

    def test_default_scenario_matches_overlay_protocol_settings(self):
        root = Path(__file__).resolve().parents[1]
        report = json.loads((root / "verification/legacy-derived-20/calibration_report.json").read_text())
        params = report["configured_parameters"]
        cfg = Config(**json.loads(DEFAULT_CONFIG.read_text()))
        defaults = Config()
        for key, source in (("welcome_interval", "welcome_interval"),
                            ("discovery_timeout", "discovery_wait"),
                            ("publisher_timeout", "publisher_timeout"),
                            ("mqtt_timeout", "mqtt_timeout"),
                            ("retry_delay", "retry_delay"),
                            ("connect_attempts", "connect_attempts")):
            self.assertEqual(params[source], [getattr(cfg, key)])
            self.assertEqual(getattr(defaults, key), getattr(cfg, key))
        base = json.loads((root / "verification/legacy-derived-20/timing_profile.json").read_text())
        expected = simplified_overlay_profile(base)
        actual = json.loads(DEFAULT_TIMING.read_text())
        self.assertEqual(actual["delays"], expected["delays"])
        self.assertEqual(actual["brokers"], expected["brokers"])
        TimingProfile(actual)

    def test_local_work_is_instantaneous_but_queue_delivery_and_protocol_waits_remain(self):
        cfg = Config(clients=3, brokers=2, topics=3, welcome_interval=10,
                     discovery_timeout=2, publisher_timeout=120, confirmations=2,
                     stability_window=1, observation_interval=0.1, max_time=50)
        topology = Topology([
            ClientSpec("relay", 1, True, {0: 0}, start_at=0.1),
            ClientSpec("late", 0, False, start_at=11),
            ClientSpec("searcher", 0, False, start_at=0.2),
        ], {0: 2, 1: 0})
        events = []
        result = Simulator(cfg, TimingProfile(simplified_overlay_profile(source_profile())),
                           topology, events.append).run()
        self.assertEqual(result["outcome"], "converged")
        self.assertEqual(next(e["time"] for e in events if e["event"] == "origin_ready"), 0)
        starts, first, queued, job_starts, publications = {}, set(), {}, {}, {}
        checks = {"queue": 0, "forward": 0, "live": 0, "next": 0, "timeout": 0}
        last_unsub = {}
        for e in events:
            name, node = e["event"], e.get("node")
            if name == "discovery_start": starts[node] = e["time"]
            elif name == "topic_attempt":
                if node not in first:
                    self.assertEqual(e["time"], starts[node]); first.add(node)
                elif node in last_unsub:
                    self.assertEqual(e["time"], last_unsub.pop(node)); checks["next"] += 1
            elif name == "unsubscribe_ack": last_unsub[node] = e["time"]
            elif name == "forward_enqueued": queued[(node, e["broker"])] = e["time"]
            elif name == "forward_started":
                key = node, e["broker"]
                self.assertAlmostEqual(e["time"] - queued[key], 0.2)
                job_starts[key] = e["time"]; checks["queue"] += 1
            elif name == "publish_requested" and node == "relay":
                self.assertEqual(e["time"], job_starts[(node, e["broker"])])
                checks["forward"] += 1
            elif name == "publish_send": publications[(node, e["sequence"])] = e["time"]
            elif name == "message_received" and not e["retained"]:
                self.assertAlmostEqual(e["time"] - publications[(e["publisher"], e["sequence"])], 0.2)
                checks["live"] += 1
            elif name == "timer_started" and e["reason"] == "no_message":
                self.assertAlmostEqual(e["deadline"] - e["time"], 2)
                checks["timeout"] += 1
        self.assertTrue(all(checks.values()), checks)
        parent = {c["client"]: c["publisher"] for c in result["clients"]}
        self.assertEqual(parent["late"], "relay")


if __name__ == "__main__":
    unittest.main()
