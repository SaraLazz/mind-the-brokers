from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest

from mqtt_event_sim.cli import main
from mqtt_event_sim.legacy import LegacyCalibration, calibrate_legacy
from mqtt_event_sim.timing import DELAYS, TimingProfile


def fixture(path,with_payload_timestamp=True):
    path.mkdir(parents=True)
    cfg={'status_messages_enabled':False,'discovery_mode':'full','launched_at':1000,
         'run_id':path.name,'welcome_interval':10,'discovery_wait':2,'publisher_timeout':120,
         'mqtt_timeout':10,'retry_delay':10,'connect_attempts':1,'requested_clients':1,
         'requested_brokers':2,'relay_probability':1,'topic_count':2,'source_sha256':{}}
    state={'publisher_id':'relay-1'}
    if with_payload_timestamp:
        state.update(sequence=3,welcome_issued_at=1003.49)
    (path/'config.json').write_text(json.dumps(cfg))
    (path/'report.json').write_text(json.dumps({'states':{'1':state}}))
    def event(kind,t,broker=None,topic=None,**data):
        return dict(kind=kind,elapsed=t,at=1000+t,broker=broker,topic=topic,**data)
    root=[event('node_ready',.1),event('connection_attempt',.11,'b0',purpose=None),
          event('connection_success',.21,'b0',purpose=None)]
    for seq,t in ((1,.3),(2,2.1),(3,3.5)):
        root.extend([
            event('application_publish_attempt',t,'b0','t1',message_type='CMD',sequence=seq),
            event('publish_queued',t+.01,'b0','t1'),
            event('publish_ack',t+.03,'b0','t1'),
            event('application_publish',t+.03,'b0','t1',message_type='CMD',sequence=seq,ok=True)])
    client=[event('discovery_started',.1),event('topic_attempt',.12,'b0','t0'),
            event('connection_attempt',.13,'b0',purpose=None),
            event('connection_success',.23,'b0',purpose=None),
            event('subscribe_ack',.24,'b0','t0'),
            event('topic_rejected',2.24,'b0','t0',reason='no_message'),
            event('unsubscribe_ack',2.26,'b0','t0'),
            event('topic_attempt',2.30,'b0','t1'),event('subscribe_ack',2.32,'b0','t1'),
            event('application_receive',2.34,'b0','t1',retained=True),
            event('candidate_seen',2.35,'b0','t1',publisher_id='MASTER'),
            event('connection_attempt',2.8,'b1',purpose='welcome_publish'),
            event('connection_success',2.9,'b1',purpose='welcome_publish'),
            event('application_receive',3.55,'b0','t1',retained=False),
            event('candidate_seen',3.56,'b0','t1',publisher_id='MASTER'),
            event('welcome_accepted',3.57,'b0',publisher_id='MASTER',sequence=3,welcome_age=.08),
            event('relay_forward_started',3.60,'b1',queued_seconds=.02),
            event('application_publish_attempt',3.63,'b1','tr',message_type='CMD',sequence=3),
            event('publish_queued',3.64,'b1','tr'),event('publish_ack',3.66,'b1','tr'),
            event('application_publish',3.66,'b1','tr',message_type='CMD',sequence=3,ok=True)]
    for name,rows in (('controller.events.jsonl',root),('client-1.events.jsonl',client)):
        (path/name).write_text(''.join(json.dumps(r)+'\n' for r in rows))
    return root,client


class LegacyTests(unittest.TestCase):
    def test_all_delays_derived_without_synthetic_fallback(self):
        with tempfile.TemporaryDirectory() as folder:
            run=Path(folder)/'run'
            fixture(run)
            report,profile=calibrate_legacy(run)
            self.assertTrue(report['complete'])
            self.assertEqual(set(profile['delays']),set(DELAYS))
            self.assertEqual(profile['status'],'mixed')
            loaded=TimingProfile(profile)
            self.assertIn('notes',loaded.describe())
            expected={'client_start':.1,'origin_start':.1,'first_topic_prepare':.02,
                      'next_topic_prepare':.04,'connect':.1,'subscribe_ack':.02,
                      'unsubscribe_ack':.02,'publish_ack':.03,'retained_delivery':.04,
                      'live_delivery':.05,'origin_build':.01,'forward_queue':.03,'forward_prepare':.03}
            for key,value in expected.items():
                self.assertAlmostEqual(report['sample_statistics'][key]['mean'],value,places=10,msg=key)
            self.assertEqual(profile['broker_index_map'],{'0':'b0'})
            self.assertTrue(all('synthetic' not in d['provenance'] for d in profile['delays'].values()))

    def test_first_connect_is_not_folded_into_subscription(self):
        with tempfile.TemporaryDirectory() as folder:
            run=Path(folder)/'run'
            fixture(run)
            report,profile=calibrate_legacy(run)
            self.assertEqual(report['sample_statistics']['subscribe_ack']['observations'],1)
            self.assertEqual(report['excluded_or_ambiguous']['subscribe_ack:contains_connect_excluded'],1)
            self.assertAlmostEqual(profile['delays']['subscribe_ack']['samples'][0],.02)

    def test_live_delivery_uses_immediate_send_not_cumulative_age(self):
        with tempfile.TemporaryDirectory() as folder:
            run=Path(folder)/'run'
            root,client=fixture(run)
            for row in client:
                if row['kind']=='welcome_accepted': row['welcome_age']=75
            (run/'client-1.events.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in client))
            report,profile=calibrate_legacy(run)
            self.assertAlmostEqual(profile['delays']['live_delivery']['samples'][0],.05)
            self.assertAlmostEqual(profile['delays']['origin_build']['samples'][0],.01)

    def test_age_based_generation_time_is_explicitly_a_proxy(self):
        with tempfile.TemporaryDirectory() as folder:
            run=Path(folder)/'run'
            fixture(run,False)
            report,profile=calibrate_legacy(run)
            self.assertAlmostEqual(profile['delays']['origin_build']['samples'][0],.01)
            self.assertEqual(report['derivation_counts']['origin_build:age_reconstruction_proxy'],1)
            self.assertIn('proxy',profile['delays']['origin_build']['provenance'])

    def test_connect_inside_publication_is_excluded_from_delivery_and_ack(self):
        with tempfile.TemporaryDirectory() as folder:
            run=Path(folder)/'run'
            root,client=fixture(run)
            root.extend([dict(kind='connection_attempt',elapsed=3.501,at=1003.501,broker='b0',purpose=None),
                         dict(kind='connection_success',elapsed=3.509,at=1003.509,broker='b0',purpose=None)])
            root.sort(key=lambda r:r['elapsed'])
            (run/'controller.events.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in root))
            report,profile=calibrate_legacy(run)
            self.assertIn('live_delivery',report['missing_delays'])
            self.assertEqual(report['excluded_or_ambiguous']['live_delivery:contains_connect_excluded'],1)

    def test_replaced_message_after_job_start_cannot_have_negative_queue_time(self):
        with tempfile.TemporaryDirectory() as folder:
            run=Path(folder)/'run'
            root,client=fixture(run)
            for row in client:
                if row['kind']=='relay_forward_started': row.update(elapsed=3.565,at=1003.565)
            client.sort(key=lambda r:r['elapsed'])
            (run/'client-1.events.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in client))
            report,profile=calibrate_legacy(run)
            self.assertIn('forward_queue',report['missing_delays'])
            self.assertEqual(report['excluded_or_ambiguous']['forward_queue:message_replaced_after_job_start_excluded'],1)

    def test_duplicate_source_sequence_excluded_from_delivery(self):
        with tempfile.TemporaryDirectory() as folder:
            run=Path(folder)/'run'
            root,client=fixture(run)
            op=[r.copy() for r in root if r.get('sequence')==3]
            for row in op:
                row['elapsed']+=.1
                row['at']+=.1
            root.extend(op)
            root.sort(key=lambda r:r['elapsed'])
            (run/'controller.events.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in root))
            report,profile=calibrate_legacy(run)
            self.assertIn('live_delivery',report['missing_delays'])
            self.assertFalse(report['complete'])

    def test_reservoir_retains_all_observation_statistics(self):
        a,b=LegacyCalibration(10,7),LegacyCalibration(10,7)
        for i in range(1000):
            a.add('connect',i)
            b.add('connect',i)
        report,profile=a.finish()
        self.assertEqual(a.samples['connect'].values,b.samples['connect'].values)
        self.assertEqual(len(a.samples['connect'].values),10)
        self.assertEqual(report['sample_statistics']['connect']['observations'],1000)
        self.assertEqual(report['sample_statistics']['connect']['mean'],499.5)
        self.assertEqual(report['sample_statistics']['connect']['min'],0)
        self.assertEqual(report['sample_statistics']['connect']['max'],999)

    def test_calibration_run_selection_keeps_other_runs_out(self):
        with tempfile.TemporaryDirectory() as folder:
            base=Path(folder)
            fixture(base/'run-a')
            fixture(base/'run-b')
            report,profile=calibrate_legacy(base,limit_runs=1)
            self.assertEqual(len(report['runs']),1)
            self.assertEqual(report['not_used_runs'],['run-b'])

    def test_cli_writes_usable_mixed_profile(self):
        with tempfile.TemporaryDirectory() as folder:
            base=Path(folder)
            fixture(base/'run')
            with redirect_stdout(io.StringIO()):
                status=main(['calibrate-legacy','--input',str(base/'run'),'--output',str(base/'output')])
            self.assertEqual(status,0)
            profile=TimingProfile.load(base/'output/timing_profile.json')
            self.assertEqual(profile.status,'mixed')


if __name__=='__main__':
    unittest.main()
