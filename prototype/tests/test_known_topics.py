"""Diagnostic discovery uses fixed publisher choices, never live routing hints."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from overlay_channels import read_known_topic_indices
from run_experiment import build_known_topic_manifest


class KnownTopicTests(unittest.TestCase):
    def setUp(self):
        self.seed = 'fresh-campaign-seed'
        self.mapping = {'A': {'candidate_index': 8}}
        self.states = {
            '1': dict(ready_at=1, is_relay=True, connected=False,
                      relay_topics=[dict(broker='A', candidate_index=2),
                                    dict(broker='B', candidate_index=7)]),
            '2': dict(ready_at=1, is_relay=True, connected=False,
                      relay_topics=[dict(broker='A', candidate_index=2)]),
            '3': dict(ready_at=1, is_relay=False, connected=False, relay_topics=[]),
        }

    def build(self, mapping=None, states=None):
        return build_known_topic_manifest(self.seed, ['A','B'], ['A'],
                                         self.mapping if mapping is None else mapping,
                                         self.states if states is None else states, 3, 10)

    def test_waits_for_all_plans_and_the_controller_mapping(self):
        self.assertIsNone(self.build(mapping={}))
        self.assertIsNone(self.build(states={'1': self.states['1']}))
        self.states['3']['ready_at'] = None
        self.assertIsNone(self.build())

    def test_inactive_relay_topics_are_sorted_and_collisions_deduplicated(self):
        manifest = self.build()
        self.assertEqual(manifest['candidate_indices'], {'A':[2,8], 'B':[7]})
        self.assertEqual(manifest['planned_publishers_per_broker'], {'A':3, 'B':1})
        self.assertNotIn('connected', json.dumps(manifest))
        self.assertNotIn('parent_id', json.dumps(manifest))

    def test_manifest_reader_waits_then_accepts_same_window(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'known_topics.json'
            self.assertIsNone(read_known_topic_indices(path, self.seed, ['A'], 10))
            path.write_text(json.dumps(self.build()))
            self.assertEqual(read_known_topic_indices(path, self.seed, ['A','B'], 10),
                             {'A':[2,8], 'B':[7]})
            with self.assertRaises(ValueError):
                read_known_topic_indices(path, 'different-seed', ['A'], 10)
            with self.assertRaises(ValueError):
                read_known_topic_indices(path, self.seed, ['A'], 500)

    def test_rejects_invalid_or_locally_reordered_indices(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'known_topics.json'
            for indices in [[8,2], [2,2], [-1], [10], [True], ['2'], None]:
                with self.subTest(indices=indices):
                    manifest = copy.deepcopy(self.build())
                    manifest['candidate_indices']['A'] = indices
                    path.write_text(json.dumps(manifest))
                    with self.assertRaises(ValueError):
                        read_known_topic_indices(path, self.seed, ['A'], 10)

    def test_broker_without_publishers_has_an_empty_list(self):
        manifest = build_known_topic_manifest(self.seed, ['A','B'], ['A'], self.mapping,
                    {'1':dict(ready_at=1,is_relay=False,relay_topics=[])}, 1, 10)
        self.assertEqual(manifest['candidate_indices']['B'], [])
        self.assertEqual(manifest['planned_publishers_per_broker']['B'], 0)
