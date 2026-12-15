"""Native queue ownership, callbacks and cancellation cleanup."""
import gc
import json
import os
import random
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import weakref

from mqtt_event_sim.engine import BACKEND, EventLoop
from mqtt_event_sim.model import Config, Simulator
from test_inline_instantaneous import profile
from mqtt_event_sim.timing import TimingProfile


@unittest.skipUnless(BACKEND == "native", "Optional native engine is not active")
class NativeEngineTests(unittest.TestCase):
    def test_event_owner_callback_cycles_are_collected(self):
        loop = EventLoop()
        reference = weakref.ref(loop)
        loop.after(100, lambda target=loop: target.now)
        del loop
        gc.collect()
        self.assertIsNone(reference())

    def test_simulator_cycles_are_collected_after_repeated_runs(self):
        references = []
        for seed in range(30):
            sim = Simulator(Config(clients=4, brokers=2, topics=3, seed=seed,
                                   max_time=20, stability_window=1), TimingProfile(profile()))
            sim.run()
            references.append(weakref.ref(sim))
            del sim
        gc.collect()
        self.assertTrue(all(reference() is None for reference in references))

    def test_callback_exception_leaves_queue_usable(self):
        loop, seen = EventLoop(), []
        def fail():
            raise ValueError("expected callback failure")
        loop.at(1, fail)
        loop.at(2, seen.append, "later")
        with self.assertRaisesRegex(ValueError, "expected callback failure"):
            loop.run(3)
        self.assertEqual(loop.now, 1)
        self.assertEqual(loop.executed, 1)
        loop.run(3)
        self.assertEqual(seen, ["later"])

    def test_compaction_finalizer_can_schedule_an_event(self):
        loop, seen = EventLoop(), []
        class OnDelete:
            def __init__(self, owner):
                self.owner = owner
            def __del__(self):
                self.owner.at(1, seen.append, "created")
        event = loop.at(100, lambda item: None, OnDelete(loop))
        event.cancel()
        del event
        for index in range(12000):
            loop.at(101 + index, lambda: None).cancel()
        loop.at(1, seen.append, "original")
        loop.run(20000)
        self.assertEqual(seen, ["original", "created"])
        self.assertEqual(loop.cancelled_pending, 0)

    def test_keyword_scheduling_and_reserved_order(self):
        loop, seen = EventLoop(), []
        order = loop.reserve_sequence()
        loop.at(when=2, callback=lambda: seen.append("later"))
        loop.at(2, seen.append, "reserved", _sequence=order)
        loop.after(delay=1, callback=lambda: seen.append("first"))
        loop.run(until=3, max_events=10)
        self.assertEqual(seen, ["first", "reserved", "later"])

    def test_campaign_records_native_code_and_rejects_backend_switch(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            command = [sys.executable, str(root / "run.py"), "paper", "--clients", "3",
                       "--runs-per-configuration", "1", "--output", directory, "--plan-only"]
            planned = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(planned.returncode, 0, planned.stderr)
            spec = json.loads((Path(directory) / "campaign_spec.json").read_text())
            self.assertEqual(spec["engine_backend"], "native")
            self.assertIn("native_engine.cpp", spec["source_sha256"])
            self.assertTrue(any(name.startswith("_native_engine") for name in spec["source_sha256"]))
            env = dict(os.environ, MQTT_SIM_PYTHON_ENGINE="1")
            refused = subprocess.run(command + ["--resume"], env=env, capture_output=True, text=True)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn("Resume refused", refused.stderr)

    def test_batched_delivery_draws_match_random_choice_and_keep_recipient_order(self):
        from mqtt_event_sim._native_engine import _plan_deliveries
        listeners = {"a": None, "b": 3, "c": None, "d": 5, "e": None, "f": None}
        for size in (1, 2, 3, 16, 2000):
            with self.subTest(size=size):
                samples = tuple(float(i + 1) for i in range(size))
                fast, reference = random.Random(71), random.Random(71)
                expected, skipped = [], 0
                for subscriber, generation in listeners.items():
                    value = samples[0] if size == 1 else reference.choice(samples)
                    if generation is None:
                        skipped += 1
                    else:
                        expected.append((skipped, subscriber, generation, value))
                        skipped = 0
                self.assertEqual(_plan_deliveries(samples, fast.getrandbits, size.bit_length(), listeners),
                                 (expected, skipped))
                self.assertEqual(fast.getstate(), reference.getstate())


if __name__ == "__main__":
    unittest.main()
