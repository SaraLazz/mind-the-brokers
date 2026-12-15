import json
from pathlib import Path
import tempfile
import unittest

from overlay_metrics import Recorder
from overlay_report import observe_nodes, build_tables


class MeasurementTests(unittest.TestCase):
    def test_publish_only_stability_requires_receipt_progress_in_the_window(self):
        evidence={};states={'1':{}};result={'paths':{'1':['node','MASTER']}}
        observe_nodes(evidence,states,result,0,1,60,stable_eligible=[])
        observe_nodes(evidence,states,result,0,62,60,stable_eligible=[])
        self.assertIsNone(evidence['1']['first_stable_at'])
        observe_nodes(evidence,states,result,0,80,60,stable_eligible=['1'])
        self.assertEqual(evidence['1']['first_stable_at'],80)
        self.assertEqual(evidence['1']['first_stable_window_start_at'],20)

    def test_brief_path_loss_between_snapshots_resets_stability(self):
        evidence={};state={'1':{'metrics':{'counts':{'path_lost':0}}}}
        result={'paths':{'1':['n','MASTER']}}
        observe_nodes(evidence,state,result,0,1,5)
        state['1']['metrics']['counts']['path_lost']=1
        self.assertTrue(observe_nodes(evidence,state,result,0,5,5))
        observe_nodes(evidence,state,result,0,7,5)
        self.assertIsNone(evidence['1']['first_stable_at'])

    def test_stable_window_resets_on_path_loss(self):
        evidence={};states={'1':{}}
        for at,paths in [(10,{'1':['n','MASTER']}),(13,{}),(14,{'1':['n','MASTER']}),
                         (18,{'1':['n','MASTER']}),(20,{'1':['n','MASTER']})]:
            observe_nodes(evidence,states,{'paths':paths},0,at,5)
        self.assertEqual(evidence['1']['first_valid_at'],10)
        self.assertEqual(evidence['1']['first_stable_at'],20)

    def test_shutdown_events_are_excluded_and_missing_clients_are_not_imputed(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            records=[dict(node='1',kind='topic_attempt',broker='B',topic='/a',at=2),
                     dict(node='1',kind='transport_error',broker='B',phase='connect',error='timeout',at=3),
                     dict(node='1',kind='topic_attempt',broker='B',topic='/b',at=12)]
            (root/'client-1.events.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            states={'1':dict(ready_at=1,is_relay=False),'2':dict(ready_at=1,is_relay=True)}
            evidence={'1':dict(first_valid_at=5,first_stable_at=8)}
            result=build_tables(root,states,evidence,{'paths':{'1':['n','MASTER']}},0,[],3,10)
            self.assertEqual(result['reached_at_least_once'],1)
            self.assertEqual(result['application_and_transport_event_counts']['topic_attempt'],1)
            self.assertTrue((root/'clients.csv').is_file())
            self.assertIn('timeout',(root/'connection_errors.csv').read_text())

    def test_publisher_counts_exclude_own_transmissions(self):
        recorder=Recorder()
        recorder.record('application_publish',broker='B',publisher_id='self')
        recorder.record('candidate_seen',broker='B',publisher_id='parent')
        recorder.record('publisher_rejected',broker='B',publisher_id='parent')
        self.assertEqual(recorder.snapshot()['observed_publishers'],1)
        self.assertEqual(recorder.snapshot()['distinct_rejected_publishers'],1)
