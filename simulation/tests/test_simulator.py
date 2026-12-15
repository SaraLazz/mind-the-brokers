import itertools
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import asdict
import io
import json
from pathlib import Path
import random
import tempfile
import unittest

from mqtt_event_sim.engine import EventLoop
from mqtt_event_sim.cli import main
from mqtt_event_sim.logs import audit_logs
from mqtt_event_sim.metrics import describe, intersection_metrics, path_hops
from mqtt_event_sim.model import ClientSpec, Config, Message, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, TimingProfile


def timing(**overrides):
    values = {k: 0.01 for k in DELAYS}
    values.update(client_start=0, origin_start=0, **overrides)
    return TimingProfile({"name": "unit-test", "status": "synthetic",
        "delays": {k: {"constant": v, "provenance": "synthetic_test"} for k,v in values.items()}})


def config(**overrides):
    values = dict(clients=1, brokers=1, topics=1, relay_probability=0,
        welcome_interval=1, discovery_timeout=0.5, publisher_timeout=5,
        stability_window=2, observation_interval=0.1, max_time=30, max_events=100000,
        terminal_leaves=False)
    values.update(overrides)
    return Config(**values)


class EngineTests(unittest.TestCase):
    def test_priority_and_stable_ties(self):
        loop, result = EventLoop(), []
        loop.at(3, result.append, "last")
        loop.at(1, result.append, "first")
        loop.at(1, result.append, "second")
        loop.run(4)
        self.assertEqual(result, ["first", "second", "last"])

    def test_cancelled_deadline_does_not_execute(self):
        loop, result = EventLoop(), []
        event = loop.at(1, result.append, "bad")
        event.cancel()
        loop.at(2, result.append, "good")
        loop.run(3)
        self.assertEqual(result, ["good"])
        self.assertEqual(loop.executed, 1)

    def test_backwards_and_nonfinite_events_rejected(self):
        loop = EventLoop()
        loop.at(2, lambda: None)
        loop.run(2)
        for when in (1, float("nan"), float("inf")):
            with self.assertRaises(ValueError): loop.at(when, lambda: None)
        with self.assertRaises(ValueError): loop.after(-1, lambda: None)

    def test_zero_time_recursion_is_bounded(self):
        loop = EventLoop()
        def again(): loop.after(0, again)
        loop.at(0, again)
        self.assertEqual(loop.run(2, 20), "event_limit")
        self.assertEqual(loop.executed, 20)

    def test_horizon_does_not_process_later_events(self):
        loop = EventLoop()
        loop.at(3, lambda: self.fail("late event executed"))
        self.assertEqual(loop.run(2), "time_limit")
        self.assertEqual(loop.now, 2)


class TimingTests(unittest.TestCase):
    def test_explicit_completeness(self):
        with self.assertRaises(ValueError):
            TimingProfile({"status":"synthetic", "delays":{}})

    def test_negative_samples_rejected(self):
        with self.assertRaises(ValueError): timing(connect=-1)

    def test_broker_override_and_reproducible_empirical_draws(self):
        profile = {"status":"mixed", "delays": {k:{"samples":[0.1,0.2,0.3],
            "provenance":"measured_test"} for k in DELAYS},
            "brokers":{"4":{"connect":{"constant":9,"provenance":"measured_test"}}}}
        a,b = TimingProfile(profile), TimingProfile(profile)
        r1,r2 = random.Random(1),random.Random(1)
        self.assertEqual([a.draw("connect",r1) for _ in range(20)], [b.draw("connect",r2) for _ in range(20)])
        self.assertEqual(a.draw("connect",r1,4),9)


class MetricTests(unittest.TestCase):
    def test_paths_cycles_and_missing_parents(self):
        hops,cycles=path_hops({"a":"origin","b":"a","c":"d","d":"c","e":None,"f":"c"})
        self.assertEqual(hops,{"a":1,"b":2,"c":None,"d":None,"e":None,"f":None})
        self.assertEqual(cycles,["c","d"])

    def test_long_chain_has_no_python_recursion_limit(self):
        parents={str(i):str(i-1) if i else "origin" for i in range(10000)}
        hops,cycles=path_hops(parents)
        self.assertEqual(hops['9999'],10000)
        self.assertFalse(cycles)

    def test_empty_and_singleton_statistics(self):
        self.assertIsNone(describe([])['mean'])
        self.assertIsNone(describe([3])['sample_std'])
        self.assertEqual(describe([1,3])['mean'],2)

    def test_greedy_is_a_feasible_upper_bound(self):
        sets=[{'origin','a','b'},{'origin','b','c'},{'origin','a','c'},{'origin','c'}]
        target=set.intersection(*sets)
        optimum=next(k for k in range(1,len(sets)+1) if any(set.intersection(*s)==target
            for s in itertools.combinations(sets,k)))
        result=intersection_metrics(sets,7)
        self.assertGreaterEqual(result['greedy_brokers_upper_bound'],optimum)
        self.assertGreaterEqual(result['random_brokers'],optimum)
        self.assertEqual(result['intersection'],['origin'])

    def test_singleton_candidates_still_require_an_observation(self):
        result=intersection_metrics([{'origin'},{'origin'}],0)
        self.assertEqual(result['greedy_brokers_upper_bound'],1)
        self.assertEqual(result['random_brokers'],1)


class ModelTests(unittest.TestCase):
    def test_direct_path_and_client_count_are_explicit(self):
        result=Simulator(config(),timing()).run()
        self.assertEqual(result['outcome'],'converged')
        self.assertEqual(result['connected_clients'],1)
        self.assertEqual(result['c4_hops_per_connected_client']['mean'],1)
        self.assertEqual(result['distinct_active_publishers'],1)
        self.assertEqual(result['timing_profile']['status'],'synthetic')

    def test_different_subscribers_at_same_broker_choose_different_publishers(self):
        cfg=config(clients=3,brokers=2,topics=3,welcome_interval=5,publisher_timeout=30,
                   discovery_timeout=1,stability_window=4,max_time=60)
        topology=Topology([
            ClientSpec('relay',1,True,{0:0},start_at=0),
            ClientSpec('early',0,False,start_at=0),
            ClientSpec('late',0,False,start_at=8),
        ],{0:2,1:0},origin_start_at=0)
        result=Simulator(cfg,timing(),topology).run()
        self.assertEqual(result['outcome'],'converged')
        selected={c['client']:c['publisher'] for c in result['clients']}
        self.assertEqual(selected['early'],'origin')
        self.assertEqual(selected['late'],'relay')
        self.assertEqual(result['publisher_counts_per_broker']['0'],2)
        self.assertEqual(result['active_publisher_broker_pairs'],3)
        self.assertEqual(result['distinct_active_publishers'],2)
        self.assertEqual(result['c4_hops_per_connected_client']['mean'],4/3)
        self.assertFalse(result['cycle_nodes'])

    def test_retained_message_can_arrive_before_SUBACK(self):
        events=[]
        result=Simulator(config(confirmations=1),timing(subscribe_ack=0.5,retained_delivery=0.01,
            live_delivery=0.01),trace=events.append).run()
        received=next(e['time'] for e in events if e['event']=='message_received')
        ack=next(e['time'] for e in events if e['event']=='subscribe_ack')
        selected=next(e['time'] for e in events if e['event']=='parent_selected')
        self.assertLess(received,ack)
        self.assertGreaterEqual(selected,ack)
        self.assertEqual(result['outcome'],'converged')

    def test_old_timeout_is_cancelled_on_new_welcome(self):
        result=Simulator(config(stability_window=10,publisher_timeout=2),timing()).run()
        self.assertEqual(result['outcome'],'converged')
        self.assertEqual(result['counters'].get('path_lost',0),0)

    def test_no_fresh_messages_triggers_rediscovery(self):
        sim=Simulator(config(stability_window=100,publisher_timeout=3,max_time=12),timing())
        sim.loop.at(3,lambda: setattr(sim,'origin_enabled',False))
        result=sim.run()
        self.assertEqual(result['outcome'],'not_converged')
        self.assertGreater(result['counters'].get('path_lost',0),0)
        self.assertGreater(result['counters'].get('unsubscribe_ack',0),0)

    def test_one_retained_sequence_cannot_confirm_two_welcomes(self):
        sim=Simulator(config(confirmations=2,welcome_interval=100,max_time=12),timing())
        result=sim.run()
        self.assertEqual(result['connected_clients'],0)
        self.assertEqual(result['counters'].get('parent_selected',0),0)

    def test_origin_freshness_expires_even_after_recent_delivery(self):
        result=Simulator(config(confirmations=1,welcome_interval=2,publisher_timeout=5,
            stability_window=1,max_time=20),timing(live_delivery=4.5,retained_delivery=4.5)).run()
        self.assertEqual(result['outcome'],'not_converged')
        self.assertGreater(result['counters'].get('timer_expired',0),0)

    def test_raw_delivery_is_not_delayed_until_PUBACK(self):
        sim=Simulator(config(),timing(publish_ack=4))
        message=Message('origin',1,0)
        completed=[]
        sim._send_publication('origin',0,0,message,completed.append)
        self.assertEqual(sim.brokers[0].retained[0],message)
        self.assertFalse(completed)
        sim.loop.run(4)
        self.assertEqual(completed,[True])

    def test_PUBACK_timeout_does_not_imply_missing_retained_message(self):
        sim=Simulator(config(mqtt_timeout=1),timing(publish_ack=4))
        completed=[]
        sim._send_publication('origin',0,0,Message('origin',1,0),completed.append)
        sim.loop.run(2)
        self.assertEqual(completed,[False])
        self.assertEqual(sim.brokers[0].retained[0].sequence,1)

    def test_SUBACK_beyond_timeout_never_confirms_subscription(self):
        result=Simulator(config(mqtt_timeout=.1,max_time=3),timing(subscribe_ack=.5)).run()
        self.assertEqual(result['connected_clients'],0)
        self.assertGreater(result['counters']['subscribe_failure'],0)

    def test_connection_beyond_timeout_is_a_failure(self):
        result=Simulator(config(mqtt_timeout=.1,max_time=3),timing(connect=.5)).run()
        self.assertEqual(result['connected_clients'],0)
        self.assertGreater(result['counters']['connect_failure'],0)

    def test_unsubscribe_timeout_requires_reconnection(self):
        cfg=config(topics=2,mqtt_timeout=.1,max_time=4,confirmations=1,stability_window=100)
        topology=Topology([ClientSpec('c',0,False,start_at=0)],{0:1},origin_start_at=0)
        result=Simulator(cfg,timing(unsubscribe_ack=.5),topology).run()
        self.assertGreater(result['counters']['unsubscribe_failure'],0)
        self.assertGreaterEqual(result['counters']['connect_ready'],3)

    def test_retained_storage_overwrites_only_its_topic(self):
        sim=Simulator(config(topics=2),timing())
        for topic,seq in ((0,1),(1,2),(0,3)):
            sim._send_publication('origin',0,topic,Message('origin',seq,0),lambda ok:None)
        self.assertEqual({t:m.sequence for t,m in sim.brokers[0].retained.items()},{0:3,1:2})

    def test_connection_failures_are_bounded_and_not_successful(self):
        result=Simulator(config(connect_failure=1,mqtt_timeout=.5,connect_attempts=2,
            retry_delay=.1,max_time=5),timing()).run()
        self.assertEqual(result['outcome'],'not_converged')
        self.assertEqual(result['connected_clients'],0)
        self.assertGreater(result['counters']['connect_failure'],1)

    def test_deterministic_replay_with_same_seed(self):
        cfg=config(clients=30,brokers=4,topics=15,relay_probability=.5,
                   publisher_timeout=20,max_time=100)
        self.assertEqual(Simulator(cfg,timing()).run(),Simulator(cfg,timing()).run())

    def test_bootstrap_mode_has_explicit_announcement_events(self):
        result=Simulator(config(announcement_mode='bootstrap'),timing()).run()
        self.assertEqual(result['outcome'],'converged')
        self.assertGreater(result['counters']['publish_requested'],result['counters']['welcome_created'])

    def test_upstream_broker_excluded_from_every_relay(self):
        cfg=config(clients=200,brokers=5,relay_probability=1,relay_broker_fraction=1)
        topology=Topology.generate(cfg)
        self.assertTrue(all(c.broker not in c.channels for c in topology.clients))
        self.assertTrue(all(len(c.channels)==4 for c in topology.clients))


class LogTests(unittest.TestCase):
    def audit(self,rows):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'events.jsonl'
            path.write_text(''.join(json.dumps(r)+'\n' for r in rows))
            return audit_logs([path])

    def canonical(self):
        def event(kind,t,node='c',operation=None,**data):
            return dict(event=kind,t_mono=t,t_wall=100+t,clock_domain='same-host',run_id='r',
                        node=node,operation_id=operation,**data)
        rows=[event('run_origin',0,node='runner'),event('origin_ready',.01,node='origin'),
              event('discovery_start',.02)]
        for prefix,start,end,op in [('topic_prepare',.03,.04,'p1'),('topic_prepare',.05,.06,'p2')]:
            phase='first' if op=='p1' else 'next'
            rows.extend([event(prefix+'_start',start,operation=op,phase=phase),event(prefix+'_end',end,operation=op)])
        pairs=[('connect_start','connect_ready',.07,.08,'conn'),
               ('subscribe_send','subscribe_ack',.09,.10,'sub'),
               ('unsubscribe_send','unsubscribe_ack',.13,.14,'unsub'),
               ('welcome_build_start','welcome_build_end',.14,.15,'build'),
               ('forward_enqueued','forward_started',.16,.17,'forward'),
               ('forward_started','publish_requested',.17,.18,'forward')]
        for a,b,x,y,op in pairs:
            if not any(r['event']==a and r['operation_id']==op for r in rows):
                rows.append(event(a,x,operation=op))
            rows.append(event(b,y,operation=op))
        rows.extend([event('message_received',.12,operation='rx',retained=True,subscription_id='sub'),
                     event('message_checked',.125,operation='rx'),
                     event('publish_send',.19,node='origin',operation='pub',broker=0,publication_id='hash'),
                     event('publish_ack',.20,node='origin',operation='pub',broker=0),
                     event('message_received',.28,operation='rx2',broker=0,retained=False,publication_id='hash')])
        return rows

    def test_complete_canonical_profile_pairs_all_required_delays(self):
        report,profile=self.audit(self.canonical())
        self.assertTrue(report['complete_timing_profile'])
        TimingProfile(profile)
        self.assertAlmostEqual(profile['delays']['live_delivery']['samples'][0],.09)

    def test_legacy_composites_are_never_presented_as_atomic_measurements(self):
        events=[('topic_attempt',0),('subscribe_ack',1),('topic_rejected',3),('unsubscribe_ack',3.1)]
        report,profile=self.audit([dict(kind=k,elapsed=t,broker='b',topic='t',reason='no_message') for k,t in events])
        self.assertEqual(report['legacy_files'],1)
        self.assertFalse(report['complete_timing_profile'])
        self.assertFalse(profile['delays'])
        self.assertEqual(report['legacy_composites_not_atomic_timings']['SUBACK_to_no_message_rejection']['mean'],2)

    def test_duplicate_publication_identity_is_reported_not_guessed(self):
        rows=self.canonical()
        rows.append(next(r.copy() for r in rows if r['event']=='publish_send'))
        report,profile=self.audit(rows)
        self.assertIn('live_delivery',report['missing_delays'])
        self.assertEqual(report['issues']['ambiguous_publication_match'],1)

    def test_cross_process_delivery_requires_a_clock_domain(self):
        rows=self.canonical()
        for r in rows: r.pop('clock_domain',None)
        report,profile=self.audit(rows)
        self.assertIn('live_delivery',report['missing_delays'])
        self.assertIn('client_start',report['missing_delays'])

    def test_negative_delivery_time_is_rejected(self):
        rows=self.canonical()
        for r in rows:
            if r['event']=='message_received' and r.get('retained') is False: r['t_wall']=99
        report,profile=self.audit(rows)
        self.assertIn('live_delivery',report['missing_delays'])
        self.assertEqual(report['issues']['negative_or_invalid_delivery_time'],1)


class CLITests(unittest.TestCase):
    def test_cli_exports_and_trace_are_consistent(self):
        with tempfile.TemporaryDirectory() as directory:
            base=Path(directory)
            (base/'config.json').write_text(json.dumps(asdict(config())))
            (base/'timing.json').write_text(json.dumps({'status':'synthetic','delays':{
                k:{'constant':.01,'provenance':'synthetic_test'} for k in DELAYS}}))
            out=base/'out'
            with redirect_stdout(io.StringIO()):
                status=main(['run','--config',str(base/'config.json'),'--timing',str(base/'timing.json'),
                             '--output',str(out),'--trace'])
            self.assertEqual(status,0)
            self.assertTrue((out/'run-0001/topology.json').is_file())
            self.assertEqual(json.loads((out/'campaign.json').read_text())['converged'],1)
            events=[json.loads(s) for s in (out/'run-0001/events.jsonl').read_text().splitlines()]
            self.assertTrue(all(a['time']<=b['time'] for a,b in zip(events,events[1:])))
            marker=out/'keep.txt'
            marker.write_text('unchanged')
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
                main(['run','--config',str(base/'config.json'),'--timing',str(base/'timing.json'),'--output',str(out)])
            self.assertEqual(caught.exception.code,2)
            self.assertEqual(marker.read_text(),'unchanged')

    def test_audit_directory_accepts_bare_events_jsonl(self):
        with tempfile.TemporaryDirectory() as directory:
            base=Path(directory)
            source=base/'input'
            source.mkdir()
            (source/'events.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in LogTests().canonical()))
            with redirect_stdout(io.StringIO()):
                status=main(['audit-logs','--input',str(source),'--output',str(base/'out')])
            self.assertEqual(status,0)
            self.assertTrue((base/'out/timing_profile.json').is_file())


if __name__=='__main__':
    unittest.main()
