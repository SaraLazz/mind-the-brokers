from contextlib import redirect_stdout, redirect_stderr
from dataclasses import asdict
from pathlib import Path
import io
import json
import tempfile
import unittest

from mqtt_event_sim.campaign import ROOT, jobs_for, campaign_lock
from mqtt_event_sim.cli import main
from mqtt_event_sim.model import Config
from mqtt_event_sim.timing import DELAYS


class CampaignTests(unittest.TestCase):
    def fixture(self, folder):
        folder = Path(folder)
        timing = {"status": "synthetic", "delays": {key: {
            "constant": 0 if key in ("client_start", "origin_start", "first_topic_prepare",
                                       "next_topic_prepare", "message_check", "origin_build",
                                       "forward_prepare") else .001,
            "provenance": "synthetic_test"} for key in DELAYS}}
        timing['delays']['client_start'] = {'uniform':[0,1],'provenance':'synthetic_test'}
        (folder/'timing.json').write_text(json.dumps(timing))
        cfg = Config(clients=10, brokers=3, topics=3, discovery_timeout=.05,
                     welcome_interval=.2, publisher_timeout=5, stability_window=.3,
                     observation_interval=.1, max_time=15, max_events=100000)
        (folder/'config.json').write_text(json.dumps(asdict(cfg)))
        plan = {'clients_excluding_controller':10,'brokers':3,
            'relay_percent_values':[20,50],'selected_broker_percent_values':[50,100],
            'runs_per_configuration':2,'base_seed':8100,'minimum_topics':3,'collision_target':.1,
            'timing_profile':str(folder/'timing.json'),'base_config':str(folder/'config.json'),
            'time_limits':{'max_time_seconds':15,'max_events':100000}}
        (folder/'plan.json').write_text(json.dumps(plan))
        return ['paper','--plan',str(folder/'plan.json'),'--output',str(folder/'out')]

    def call(self, args):
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            return main(args)

    def test_paper_grid_probabilities_seeds_and_sizing(self):
        plan = json.loads((ROOT/'campaigns/paper-grid-plan.json').read_text())
        base = json.loads((ROOT/'examples/overlay-simplified.json').read_text())
        jobs = jobs_for(plan, base)
        self.assertEqual(len(jobs),12100)
        self.assertEqual(len({j['config']['seed'] for j in jobs}),12100)
        self.assertEqual(jobs[0]['config']['relay_probability'],.0005)
        self.assertEqual(jobs[-1]['config']['relay_probability'],.02)
        self.assertEqual(jobs[0]['config']['topics'],500)
        self.assertEqual(jobs[-1]['config']['topics'],18983)
        self.assertTrue(all(j['config']['clients']==100000 and j['config']['brokers']==100 for j in jobs))

    def test_resume_atomic_results_process_spawn_and_parameter_rejection(self):
        with tempfile.TemporaryDirectory() as folder:
            args = self.fixture(folder)
            out = Path(folder)/'out'
            self.assertEqual(self.call(args+['--limit','1','--save-client-details']),0)
            first = out/'config-0000/run-0001.json'
            original = first.read_bytes()
            self.assertTrue((out/'config-0000/run-0001-details/clients.csv').is_file())
            self.assertEqual(self.call(args+['--resume','--limit','1']),0)
            self.assertEqual(json.loads((out/'campaign.json').read_text())['completed'],2)
            self.assertEqual(first.read_bytes(),original)
            self.assertEqual(self.call(args+['--resume','--workers','2']),0)
            report = json.loads((out/'campaign.json').read_text())
            self.assertEqual(report['completed'],8)
            self.assertTrue(report['complete'])
            self.assertEqual(self.call(args+['--resume']),0)
            self.assertEqual(first.read_bytes(),original)
            with self.assertRaises(SystemExit): self.call(args+['--resume','--clients','11'])
            saved = json.loads(original);saved['row']['c2']=999
            first.write_text(json.dumps(saved))
            with self.assertRaises(SystemExit): self.call(args+['--resume'])

    def test_lock_releases_and_plan_only_does_not_run(self):
        with tempfile.TemporaryDirectory() as folder:
            args = self.fixture(folder)
            out = Path(folder)/'out';out.mkdir()
            with campaign_lock(out):
                with self.assertRaises(ValueError):
                    with campaign_lock(out): pass
            self.assertEqual(self.call(args+['--plan-only']),0)
            self.assertTrue((out/'configurations.csv').is_file())
            self.assertFalse(list(out.glob('config-*/run-*.json')))


if __name__ == '__main__':
    unittest.main()
