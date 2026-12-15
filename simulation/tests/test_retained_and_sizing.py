from dataclasses import asdict
import math
import random
import unittest

from mqtt_event_sim.collisions import minimum_topics, sharing_probability
from mqtt_event_sim.model import Config, ClientSpec, Message, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, TimingProfile


def timing():
    return TimingProfile({"status": "synthetic", "delays": {
        key: {"constant": 0 if key in ("client_start", "origin_start") else 0.01,
              "provenance": "synthetic_test"} for key in DELAYS}})


class SizingTests(unittest.TestCase):
    def test_minimal_window_matches_probability_and_known_examples(self):
        for publishers, expected in ((1, 1), (51, 476), (1001, 9492), (2001, 18983)):
            n = minimum_topics(publishers, .1)
            self.assertEqual(n, expected)
            self.assertLessEqual(sharing_probability(publishers, n), .1)
            if n > 1:
                self.assertGreater(sharing_probability(publishers, n - 1), .1)

    def test_sizing_is_decided_before_realized_roles_and_uses_common_budget(self):
        cfg = Config(clients=100000, relay_probability=.02, collision_target=.1, topics=500)
        self.assertEqual(cfg.topics, 18983)
        other = Config(clients=100000, relay_probability=.02, collision_target=.1,
                       design_relay_count=2500, topics=500)
        self.assertGreater(other.topics, cfg.topics)
        with self.assertRaises(ValueError): Config(collision_target=0)
        with self.assertRaises(ValueError): Config(collision_target=math.nan)
        with self.assertRaises(ValueError): Config(design_relay_count=-1)


class RetainedBindingTests(unittest.TestCase):
    def simulator(self):
        cfg = Config(clients=1, brokers=1, topics=1, confirmations=1, stability_window=10)
        sim = Simulator(cfg, timing(), Topology([ClientSpec("c", 0, False)], {0: 0}))
        c = sim.clients['c']
        c.generation, c.phase, c.topic, c.started_at = 1, 'searching', 0, 0
        return sim, c

    def test_live_arriving_before_retained_cannot_choose_a_different_status_publisher(self):
        sim, c = self.simulator()
        sim._check_message(c, 1, Message('other', 1, 0), False)
        self.assertIsNone(c.candidate)
        sim._check_message(c, 1, Message('origin', -1, 0, 'announcement'), True)
        self.assertEqual(c.retained_publisher, 'origin')
        self.assertIsNone(c.parent)
        sim._check_message(c, 1, Message('other', 2, 0), False)
        self.assertIsNone(c.parent)
        sim._check_message(c, 1, Message('origin', 3, 0), False)
        self.assertEqual(c.parent, 'origin')

    def test_later_retained_overwrite_does_not_rebind_an_existing_subscriber(self):
        sim, c = self.simulator()
        sim._check_message(c, 1, Message('origin', 1, 0), True)
        sim._send_publication('other', 0, 0, Message('other', 2, 0), lambda ok: None)
        sim._check_message(c, 1, Message('other', 2, 0), False)
        self.assertEqual(sim.brokers[0].retained[0].publisher, 'other')
        self.assertEqual(c.parent, c.retained_publisher)
        self.assertEqual(c.parent, 'origin')

    def test_observer_cache_matches_uncached_dynamics_including_expiration(self):
        cfg = Config(clients=20, brokers=4, topics=10, relay_probability=.5,
                     confirmations=1, stability_window=100, max_time=20,
                     publisher_timeout=4, welcome_interval=1)
        results = []
        for cache in (False, True):
            values = asdict(cfg);values['cache_observations'] = cache
            sim = Simulator(Config(**values), timing())
            sim.loop.at(8, lambda s=sim: setattr(s, 'origin_enabled', False))
            result = sim.run()
            result.pop('config')
            results.append(result)
        self.assertEqual(results[0], results[1])

    def test_cooperative_stop_is_not_reported_as_convergence(self):
        progress=[]
        sim=Simulator(Config(clients=1,brokers=1,topics=10,max_time=10),timing(),
            progress=lambda row,events:progress.append(row['time']),
            should_stop=lambda:sim.loop.now>=.5)
        result=sim.run()
        self.assertEqual(result['stop_reason'],'interrupted')
        self.assertEqual(result['outcome'],'not_converged')
        self.assertIsNone(result['convergence_time'])
        self.assertTrue(progress)


if __name__ == '__main__':
    unittest.main()
