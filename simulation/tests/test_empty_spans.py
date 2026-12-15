from dataclasses import asdict
import unittest

from mqtt_event_sim.engine import EventLoop
from mqtt_event_sim.model import Config, ClientSpec, Simulator, Topology
from mqtt_event_sim.timing import DELAYS, TimingProfile


def timing():
    delays = {k:{'constant':0,'provenance':'synthetic_test'} for k in DELAYS}
    for k,v in {'connect':.019,'subscribe_ack':.013,'unsubscribe_ack':.017,
                'publish_ack':.011,'live_delivery':.023,'retained_delivery':.029,'forward_queue':.031}.items():
        delays[k]['constant']=v
    delays['client_start']={'uniform':[0,1],'provenance':'synthetic_test'}
    return TimingProfile({'status':'synthetic','delays':delays})


class EmptySpanTests(unittest.TestCase):
    def simulate(self, aggregate, max_time=30, failures=0):
        cfg=Config(clients=3,brokers=2,topics=50,announcement_mode='bootstrap',
            discovery_timeout=.23,welcome_interval=.71,publisher_timeout=5,
            confirmations=2,stability_window=.6,observation_interval=.1,
            max_time=max_time,aggregate_empty_topics=aggregate,subscribe_failure=failures)
        topology=Topology([ClientSpec('r',1,True,{0:15},start_at=.11),
                           ClientSpec('a',0,False,start_at=.19),
                           ClientSpec('b',0,False,start_at=2.37)],{0:35,1:10})
        return Simulator(cfg,timing(),topology).run()

    def test_batches_match_expanded_paths_and_counts_with_controlled_durations(self):
        full,batched=self.simulate(False),self.simulate(True)
        self.assertEqual(full['outcome'],'converged')
        self.assertEqual(batched['outcome'],'converged')
        self.assertLess(batched['events_executed'],full['events_executed'])
        self.assertAlmostEqual(full['convergence_time'],batched['convergence_time'])
        for f,b in zip(full['clients'],batched['clients']):
            for key in ('publisher','retained_publisher','hops','attempts','empty_topics',
                        'publisher_rejections','attempts_at_first_valid'):
                self.assertEqual(f[key],b[key],key)
            self.assertAlmostEqual(f['first_valid_at'],b['first_valid_at'])
        fc=dict(full['counters']);bc=dict(batched['counters']);bc.pop('empty_topics_aggregated',None)
        self.assertEqual(fc,bc)

    def test_partial_span_counts_match_expanded_operations_at_stop(self):
        for limit in (.12,.4,.65,1.1,2.1):
            full,batched=self.simulate(False,limit),self.simulate(True,limit)
            for f,b in zip(full['clients'],batched['clients']):
                for key in ('attempts','empty_topics','phase','selected_topic'):
                    self.assertEqual(f[key],b[key],(limit,key))
            for key in ('topic_attempt','subscribe_send','subscribe_ack','unsubscribe_send','unsubscribe_ack'):
                self.assertEqual(full['counters'].get(key,0),batched['counters'].get(key,0),(limit,key))

    def test_failures_disable_batching_and_trace_keeps_explicit_events(self):
        self.assertFalse(self.simulate(True,3,failures=.1)['empty_topic_aggregation_used'])
        cfg=Config(clients=1,brokers=1,topics=20,aggregate_empty_topics=True,max_time=1)
        events=[]
        result=Simulator(cfg,timing(),trace=events.append).run()
        self.assertFalse(result['empty_topic_aggregation_used'])

    def test_compaction_preserves_time_order_and_double_cancellation_is_safe(self):
        loop=EventLoop();seen=[]
        for i in range(12000):
            event=loop.at(100+i,lambda:None);event.cancel();event.cancel()
        loop.at(1,seen.append,'a');loop.at(1,seen.append,'b');loop.run(20000)
        self.assertEqual(seen,['a','b'])
        self.assertEqual(loop.executed,2)
        self.assertEqual(loop.cancelled_pending,0)


if __name__=='__main__':
    unittest.main()
