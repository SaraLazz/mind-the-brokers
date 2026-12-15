"""Offline protocol tests with an in-memory MQTT broker and real payload encryption."""
import hashlib
import importlib
import json
import logging
from pathlib import Path
import sys
import threading
import tempfile
import os
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import mqtt_protocol as protocol


def load_stack(folder):
    # The original application uses identically named modules in its two folders.
    for name in ('cipher', 'mqtt', 'string_generator', 'tga_generator'):
        sys.modules.pop(name, None)
    sys.path.insert(0, str(ROOT / folder))
    try:
        module = importlib.import_module(folder)
        transport = sys.modules['mqtt']
        sys.modules['cipher'].ITERATIONS = 10  # Keep real AES-GCM, shorten test KDF.
        return module, transport
    finally:
        sys.path.pop(0)


with tempfile.TemporaryDirectory() as import_dir:
    previous_dir = os.getcwd()
    try:
        os.chdir(import_dir)
        nodes, node_transport = load_stack('clientb')
        controller, controller_transport = load_stack('clientc')
    finally:
        os.chdir(previous_dir)
logging.disable(logging.CRITICAL)


class Broker:
    def __init__(self):
        self.lock = threading.RLock()
        self.retained = {}
        self.listeners = {}
        self.history = []
        self.subscriptions = []
        self.connection_instances = []

    def subscribe(self, broker, topic, callback):
        address = broker, topic
        self.subscriptions.append((broker, topic))
        with self.lock:
            self.listeners.setdefault(address, []).append(callback)
            retained = self.retained.get(address)
        if retained is not None:
            callback(retained, True)
        return lambda: self.remove(address, callback)

    def remove(self, address, callback):
        with self.lock:
            if callback in self.listeners.get(address, []):
                self.listeners[address].remove(callback)

    def publish(self, broker, topic, payload, retain=True):
        with self.lock:
            if retain:
                self.retained[broker, topic] = payload
            self.history.append((broker, topic, payload, retain))
            callbacks = list(self.listeners.get((broker, topic), []))
        for callback in callbacks:
            callback(payload, False)
        return True

    def connection(self, *args, **kwargs):
        network = self

        class Connection:
            def __init__(self, client_id, broker, result_queue, relay=False):
                self.broker = broker
                self.client = SimpleNamespace(on_message=None)
                self.cancel = None
                self.closed = False

            def subscribe(self, topic, key):
                self.cancel = network.subscribe(
                    self.broker, topic,
                    lambda payload, retained: self.client.on_message(
                        self.client, {}, SimpleNamespace(
                            payload=payload.encode(), topic=topic, retain=retained)))
                return True

            def publish(self, topic, payload, retain=True, keep_alive=False, validator=None):
                return network.publish(self.broker, topic, payload, retain)

            def unsubscribe(self, topic):
                if self.cancel:
                    self.cancel()
                    self.cancel = None
                return True

            def is_connected(self):
                return not self.closed

            def is_subscribed(self):
                return self.cancel is not None

            def close(self):
                self.closed = True
                if self.cancel:
                    self.cancel()
        peer = Connection(*args, **kwargs)
        self.connection_instances.append(peer)
        return peer


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.network = Broker()
        self.stop_events = []
        self.clients = []
        self.threads = []
        self.patches = [
            patch.object(protocol, 'PUBLISHER_TIMEOUT', 1.2),
            patch.object(nodes, 'PUBLISHER_TIMEOUT', 1.2),
            patch.object(nodes, 'DISCOVERY_WAIT', .03),
            patch.object(controller, 'WELCOME_INTERVAL', .08),
            patch.object(nodes, 'MQTTClient', self.network.connection),
            patch.object(controller, 'publish_on_broker',
                         lambda broker, topic, payload, token: self.network.publish(broker, topic, payload)),
            patch.object(controller, 'subscribe_multitopics_on_broker', self.listen_status),
        ]
        for item in self.patches:
            item.start()
        self.status = {}
        self.seed = 'offline-test-seed'
        self.token = hashlib.sha256(self.seed.encode()).hexdigest()
        self.commands, _ = nodes.generate_and_split_base_strings(self.seed)

    def tearDown(self):
        for stop in self.stop_events:
            stop.set()
        for client in self.clients:
            client.stop()
        for thread in self.threads:
            thread.join(3)
            self.assertFalse(thread.is_alive(), 'worker failed to stop')
        for item in reversed(self.patches):
            item.stop()

    def run_thread(self, target, *args):
        thread = threading.Thread(target=target, args=args, daemon=True)
        thread.start()
        self.threads.append(thread)
        return thread

    def wait_for(self, predicate, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(.01)
        self.fail('condition did not become true before timeout')

    def listen_status(self, broker, topics, keys, client_id, token, ready, stop, session,
                      status_callback=None):
        state = dict(token=token, session=session, broker=broker,
                     subscribers={}, received_status={}, status_callback=status_callback)
        self.status[session] = state
        cancels = []
        for topic in topics:
            def receive(payload, retained, topic=topic):
                plaintext = controller_transport.decrypt(keys[topic], payload)
                controller_transport.message_processor(None, state, topic, plaintext)
            cancels.append(self.network.subscribe(broker, topic, receive))
        ready.set()
        stop.wait()
        for cancel in cancels:
            cancel()

    def start_controller(self, broker='A', session='session-1', candidate_index=0, status_enabled=True):
        stop = threading.Event()
        self.stop_events.append(stop)
        helper = nodes.clientb(999, self.seed, 0, topic_count=5)
        key, topic = helper.channel_manager.get_broker_channel(broker, self.commands[candidate_index], self.seed)
        options=None if status_enabled else {'status_enabled':False}
        self.run_thread(controller.init_publish, broker, topic, key, None, self.seed, [], stop, session,
                        None,None,options)
        return stop

    def start_node(self, number, brokers, downstream=None, status_enabled=True):
        client = nodes.clientb(number, self.seed, 1 if downstream else 0, topic_count=5,
                              status_enabled=status_enabled)
        if downstream:
            prepare = client._prepare_relay
            client._prepare_relay = lambda brokers, commands: prepare([downstream], commands)
        self.clients.append(client)
        self.run_thread(client.start, brokers)
        return client

    def welcome(self, sequence=1, issued_at=None, publisher='MASTER'):
        return dict(type='CMD', token=self.token, controller_session='session-1',
                    sequence=sequence, issued_at=time.time() if issued_at is None else issued_at,
                    publisher_id=publisher, status_base_string='response-channel')

    def test_role_probability_and_validation(self):
        self.assertFalse(nodes.clientb(1, self.seed, 0, topic_count=5).is_relay)
        self.assertTrue(nodes.clientb(2, self.seed, 1, topic_count=5).is_relay)
        with self.assertRaises(ValueError):
            nodes.clientb(1, self.seed, 1.1, topic_count=5)

    def test_publish_only_controller_does_not_prepare_a_status_listener(self):
        with patch.object(controller,'listen_to_clientbs_status') as listener:
            self.start_controller(status_enabled=False)
            self.wait_for(lambda:len(self.network.history)>=2)
            listener.assert_not_called()
        self.assertEqual(self.status,{})
        self.assertTrue(all(retained for b,t,payload,retained in self.network.history))

    def test_publish_only_relay_forwards_without_status_subscriptions_or_ack_publications(self):
        self.start_controller(status_enabled=False)
        relay=self.start_node(1,['A'],'B',status_enabled=False)
        self.wait_for(lambda:relay.path_to_clientc_found)
        leaf=self.start_node(2,['B'],status_enabled=False)
        self.wait_for(lambda:leaf.path_to_clientc_found)
        self.assertEqual(leaf.latest_welcome['publisher_id'],relay.publisher_id)
        self.wait_for(lambda:len(leaf.recent_welcomes)==2)
        self.assertEqual(self.status,{})
        self.assertTrue(all(retained for b,t,payload,retained in self.network.history))
        for node in [relay,leaf]:
            self.assertFalse(node.status_enabled)
            self.assertEqual(node.status_publishers,{})
            self.assertTrue(node.ack_queue.empty())
            self.assertIsNone(node.status_forward_pool)
        self.assertIsNone(relay.relay_channels['B']['listener'])

    def test_publish_only_single_retained_and_replay_do_not_confirm_a_publisher(self):
        leaf=nodes.clientb(1,self.seed,0,topic_count=5,status_enabled=False)
        self.clients.append(leaf)
        key,topic=leaf.channel_manager.get_broker_channel('A',self.commands[0],self.seed)
        data=self.welcome()
        payload=nodes.encrypt(key,json.dumps(data))
        self.network.publish('A',topic,payload)
        self.run_thread(leaf._follow_candidate,'A',topic,key)
        time.sleep(.1)
        self.assertFalse(leaf.path_to_clientc_found)
        self.network.publish('A',topic,payload)
        time.sleep(.1)
        self.assertFalse(leaf.path_to_clientc_found)
        self.network.publish('A',topic,nodes.encrypt(key,json.dumps(self.welcome(2))))
        self.wait_for(lambda:leaf.path_to_clientc_found)
        self.assertTrue(leaf.ack_queue.empty())

    def test_publish_only_leaf_recovers_after_its_relay_stops(self):
        self.start_controller(status_enabled=False)
        first=self.start_node(1,['A'],'B',status_enabled=False)
        self.wait_for(lambda:first.path_to_clientc_found)
        leaf=self.start_node(3,['B'],status_enabled=False)
        self.wait_for(lambda:leaf.path_to_clientc_found)
        second=self.start_node(2,['A'],'B',status_enabled=False)
        self.wait_for(lambda:second.path_to_clientc_found)
        first.stop()
        self.wait_for(lambda:leaf.path_to_clientc_found and leaf.latest_welcome['publisher_id']==second.publisher_id)
        self.assertTrue(all(retained for b,t,payload,retained in self.network.history))

    def test_publish_only_multihop_welcomes_expire_when_controller_stops(self):
        root_stop=self.start_controller(status_enabled=False)
        first=self.start_node(1,['A'],'B',status_enabled=False)
        self.wait_for(lambda:first.path_to_clientc_found)
        second=self.start_node(2,['B'],'C',status_enabled=False)
        self.wait_for(lambda:second.path_to_clientc_found)
        leaf=self.start_node(3,['C'],status_enabled=False)
        self.wait_for(lambda:leaf.path_to_clientc_found)
        self.assertEqual(leaf.latest_welcome['publisher_id'],second.publisher_id)
        root_stop.set()
        self.wait_for(lambda:not any(n.path_to_clientc_found for n in [first,second,leaf]))
        self.assertEqual(self.status,{})
        self.assertTrue(all(retained for b,t,payload,retained in self.network.history))

    def test_ip_full_seed_and_1000_common_topic_candidates(self):
        a = nodes.clientb(1, self.seed, 0)
        b = nodes.clientb(2, self.seed, 0)
        self.clients.extend([a,b])
        commands, _ = nodes.generate_and_split_base_strings(self.seed, 1000)
        from overlay_channels import channel_topic
        topics = [channel_topic(self.seed, '192.0.2.1', c, 40, 4) for c in commands]
        self.assertEqual(len(topics), 1000)
        self.assertEqual(len(set(topics)), 1000)
        self.assertNotEqual(topics[0], channel_topic(self.seed, '192.0.2.2', commands[0],40,4))
        self.assertNotEqual(channel_topic('abcdefgh-one','192.0.2.1',commands[0],40,4),
                            channel_topic('abcdefgh-two','192.0.2.1',commands[0],40,4))
        self.assertEqual(a.channel_manager.get_broker_channel('A',commands[0],self.seed),
                         b.channel_manager.get_broker_channel('A',commands[0],self.seed))

    def test_discovery_reuses_one_connection_for_all_candidates(self):
        node = nodes.clientb(1,self.seed,0,topic_count=5)
        self.clients.append(node)
        follow = node._follow_candidate
        count = 0
        def visit(*args):
            nonlocal count
            follow(*args)
            count += 1
            if count == 5:
                node.stop_event.set()
        node._follow_candidate = visit
        node.start(['A'])
        self.assertEqual(len(self.network.connection_instances),1)
        self.assertEqual(len(self.network.subscriptions),5)
        self.assertFalse(any(self.network.listeners.values()))

    def test_known_topics_visit_only_selected_indices_on_one_connection(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'known_topics.json'
            path.write_text(json.dumps(dict(schema='known-topics-v1', seed_token=self.token,
                                           topic_count=5, candidate_indices={'A':[1,3]})))
            node = nodes.clientb(1,self.seed,0,topic_count=5,known_topics_file=path)
            self.clients.append(node)
            follow = node._follow_candidate
            visits = []
            def visit(broker, topic, key):
                visits.append(topic)
                follow(broker, topic, key)
                if len(visits) == 2:
                    node.stop_event.set()
            node._follow_candidate = visit
            node.start(['A'])
            expected = [node.channel_manager.get_broker_channel('A',self.commands[i],self.seed)[1]
                        for i in [1,3]]
            self.assertEqual(visits, expected)
            self.assertEqual(len(self.network.connection_instances), 1)
            self.assertEqual([t for b,t in self.network.subscriptions], expected)
            self.assertIsNotNone(node.discovery_started_at)

    def test_known_topics_wait_is_interruptible_before_any_subscription(self):
        with tempfile.TemporaryDirectory() as directory:
            node = nodes.clientb(1,self.seed,0,topic_count=5,
                                 known_topics_file=Path(directory)/'not-ready.json')
            self.clients.append(node)
            worker = self.run_thread(node.start, ['A'])
            self.wait_for(lambda: node.ready_at is not None)
            self.assertEqual(self.network.subscriptions, [])
            self.assertIsNone(node.discovery_started_at)
            node.stop_event.set()
            worker.join(2)
            self.assertFalse(worker.is_alive())

    def test_unsuback_empty_codes_are_successful_for_mqtt311(self):
        peer=node_transport.MQTTClient(1,'offline',None)
        peer._on_unsubscribe(None,None,1,[],None)
        self.assertTrue(peer.unsubscribe_ready.is_set())
        self.assertTrue(peer.unsubscribe_ok)

    def test_relay_selects_half_the_brokers(self):
        node=nodes.clientb(1,self.seed,1,topic_count=5,relay_broker_fraction=.5)
        self.clients.append(node)
        node._prepare_relay([f'broker-{i}' for i in range(20)],self.commands)
        self.assertEqual(len(node.relay_channels),10)

    def test_freshness_and_duplicates(self):
        old = self.welcome(issued_at=time.time() - 2)
        self.assertFalse(protocol.fresh_welcome(old, self.token))
        first = self.welcome()
        self.assertTrue(protocol.fresh_welcome(first, self.token))
        self.assertFalse(protocol.newer_welcome(first, first))
        self.assertFalse(protocol.fresh_welcome(first, 'wrong-token'))
        self.assertFalse(protocol.fresh_welcome(first, self.token, 'MASTER'))
        self.assertFalse(protocol.fresh_welcome(dict(first, type='status'), self.token))
        self.assertFalse(protocol.fresh_welcome(dict(first, issued_at=float('nan')), self.token))

    def test_single_retained_and_replays_do_not_confirm(self):
        client = nodes.clientb(1, self.seed, 0, topic_count=5)
        self.clients.append(client)
        key, topic = client.channel_manager.get_broker_channel('A', self.commands[0], self.seed)
        data = self.welcome()
        payload = nodes.encrypt(key, json.dumps(data))
        self.network.publish('A', topic, payload)
        worker = self.run_thread(client._follow_candidate, 'A', topic, key)
        for _ in range(5):
            time.sleep(.06)
            self.network.publish('A', topic, payload)
        self.assertFalse(client.path_to_clientc_found)
        worker.join(2)
        self.assertFalse(worker.is_alive())

    def test_stale_retained_is_skipped_and_order_is_common(self):
        client = nodes.clientb(1, self.seed, 0, topic_count=5)
        attempts = []
        key, stale_topic = client.channel_manager.get_broker_channel('A', self.commands[0], self.seed)
        self.network.publish('A', stale_topic, nodes.encrypt(key, json.dumps(
            self.welcome(issued_at=time.time() - 5))))
        started = time.monotonic()
        client._follow_candidate('A', stale_topic, key)
        self.assertLess(time.monotonic() - started, .2)
        def visit(broker, topic, key):
            attempts.append(topic)
            if len(attempts) == len(self.commands):
                client.stop_event.set()
        client._follow_candidate = visit
        client.start(['A'])
        expected = [client.channel_manager.get_broker_channel('A', command, self.seed)[1]
                    for command in self.commands]
        self.assertEqual(attempts, expected)

    def test_direct_path_and_status(self):
        self.start_controller()
        leaf = self.start_node(1, ['A'])
        self.wait_for(lambda: leaf.path_to_clientc_found)
        self.wait_for(lambda: leaf.publisher_id in self.status['session-1']['subscribers'])
        self.assertGreater(leaf.latest_welcome['sequence'], 1)
        self.assertTrue(any(not retain for _, _, _, retain in self.network.history))

    def test_multihop_expiry_and_recovery_after_controller_restart(self):
        source = self.start_controller()
        relay1 = self.start_node(1, ['A', 'B'], 'B')
        relay2 = self.start_node(2, ['B', 'C'], 'C')
        leaf = self.start_node(3, ['C'])
        all_nodes = [relay1, relay2, leaf]
        self.wait_for(lambda: all(node.path_to_clientc_found for node in all_nodes))
        self.wait_for(lambda: all(node.publisher_id in self.status['session-1']['received_status']
                                  for node in all_nodes))
        self.assertIn(leaf.publisher_id, relay2.subscribers)
        self.assertIn(relay2.publisher_id, relay1.subscribers)
        source.set()
        self.wait_for(lambda: not any(node.path_to_clientc_found for node in all_nodes))
        # Every retained downstream welcome must preserve a controller timestamp.
        for relay, broker in [(relay1, 'B'), (relay2, 'C')]:
            channel = relay.relay_channels[broker]
            payload = self.network.retained[broker, channel['topic']]
            data = json.loads(nodes.decrypt(channel['cipher_key'], payload, 'test'))
            self.assertFalse(protocol.fresh_welcome(data, self.token))
        self.start_controller(session='session-2')
        self.wait_for(lambda: all(node.path_to_clientc_found and
                                  node.latest_welcome['controller_session'] == 'session-2'
                                  for node in all_nodes))
        self.wait_for(lambda: leaf.publisher_id in self.status['session-2']['received_status'])

    def test_persistent_transport_reuses_connection(self):
        transport = node_transport.MQTTClient(1, 'offline', None)
        state = dict(connected=False, connect_calls=0, stopped=0, disconnected=0)
        userdata = [{}]
        def connect(broker):
            state['connected'] = True
            state['connect_calls'] += 1
        def loop_start():
            userdata[0]['connected'] = True
        def disconnect():
            state['connected'] = False
            state['disconnected'] += 1
        def loop_stop():
            state['stopped'] += 1
        transport.client = SimpleNamespace(
            is_connected=lambda: state['connected'],
            user_data_set=lambda data: userdata.__setitem__(0, data),
            user_data_get=lambda: userdata[0],
            connect=connect, loop_start=loop_start,
            publish=lambda *args, **kwargs: SimpleNamespace(is_published=lambda: True),
            disconnect=disconnect, loop_stop=loop_stop)
        self.assertTrue(transport.publish('/one', 'payload', keep_alive=True))
        self.assertTrue(transport.publish('/two', 'payload', keep_alive=True))
        self.assertEqual(state['connect_calls'], 1)
        self.assertEqual(state['stopped'], 0)
        transport.close()
        self.assertEqual(state['disconnected'], 1)
        self.assertEqual(state['stopped'], 1)

    def test_transport_readiness_tracks_suback_and_disconnect(self):
        transport = node_transport.MQTTClient(1, 'offline', None)
        userdata = dict(target='subscribe', topic='/candidate', subscription_complete=False)
        subscriptions = []
        client = SimpleNamespace(subscribe=lambda topic, qos: subscriptions.append((topic, qos)))
        granted = SimpleNamespace(is_failure=False, value=1)
        transport._on_connect(client, userdata, None, granted)
        self.assertEqual(subscriptions, [('/candidate', 1)])
        self.assertFalse(transport.subscription_ready.is_set())
        transport._on_subscribe(client, userdata, 1, [granted], None)
        self.assertTrue(transport.subscription_ready.is_set())
        transport._on_disconnect(client, userdata, None, granted, None)
        self.assertFalse(transport.subscription_ready.is_set())

    def test_controller_waits_for_status_subscription_before_announcing(self):
        release = threading.Event()
        original = self.listen_status
        def delayed(*args):
            release.wait(2)
            return original(*args)
        with patch.object(controller, 'subscribe_multitopics_on_broker', delayed):
            self.start_controller()
            time.sleep(.1)
            self.assertEqual(self.network.history, [])
            release.set()
            self.wait_for(lambda: len(self.network.history) >= 2)

    def test_slow_forwarding_does_not_block_upstream_monitoring(self):
        entered, release = threading.Event(), threading.Event()
        def slow_forward(node, welcome):
            entered.set()
            release.wait(3)
        with patch.object(nodes.clientb, '_forward_welcome', slow_forward):
            try:
                self.start_controller()
                relay = self.start_node(1, ['A'], 'B')
                self.assertTrue(entered.wait(4))
                sequence = relay.latest_welcome['sequence']
                self.wait_for(lambda: relay.latest_welcome['sequence'] > sequence + 2)
                self.assertTrue(relay.path_to_clientc_found)
                self.assertTrue(protocol.fresh_welcome(relay.latest_welcome, self.token))
            finally:
                release.set()

    def test_relay_forwarding_reaches_fifth_broker_while_four_are_blocked(self):
        relay = nodes.clientb(1,self.seed,1,topic_count=5,relay_broker_fraction=1)
        self.clients.append(relay)
        relay._prepare_relay(['A','B','C','D','E'],self.commands)
        brokers = list(relay.relay_channels)
        entered = {b: threading.Event() for b in brokers[:4]}
        release, healthy = threading.Event(), threading.Event()
        relay.path_to_clientc_found = True
        relay.latest_welcome = self.welcome()
        relay._subscribe = lambda *args: SimpleNamespace(is_subscribed=lambda: True)
        def publish(broker, *args, **kwargs):
            if broker in entered:
                entered[broker].set()
                release.wait(3)
            else:
                healthy.set()
            return True
        relay._publish = publish
        try:
            relay._forward_welcome(relay.latest_welcome)
            self.assertTrue(all(event.wait(1) for event in entered.values()))
            self.assertTrue(healthy.wait(.4), 'four slow brokers blocked the fifth destination')
        finally:
            release.set()
            for future in relay.forward_jobs.values():
                future.result(2)

    def test_relay_ack_wait_does_not_block_welcome_on_the_same_broker(self):
        relay = nodes.clientb(1,self.seed,1,topic_count=5)
        self.clients.append(relay)
        entered, release, welcome_sent = threading.Event(), threading.Event(), threading.Event()
        class BlockingConnection:
            def __init__(self): self.lock=threading.Lock()
            def publish(self, topic, payload, retain=True, keep_alive=False, validator=None):
                with self.lock:
                    if not retain:
                        entered.set(); release.wait(3)
                    else:
                        welcome_sent.set()
                return True
            def close(self): pass
        relay._connection = lambda broker: BlockingConnection()
        try:
            self.run_thread(relay._publish,'A','/status','key',{'type':'CMD_ACK'},False)
            self.assertTrue(entered.wait(1))
            self.run_thread(relay._publish,'A','/welcome','key',self.welcome())
            self.assertTrue(welcome_sent.wait(.4), 'an ACK blocked welcome publication')
        finally:
            release.set()

    def test_slow_forwarded_ack_does_not_block_relay_own_ack(self):
        relay=nodes.clientb(1,self.seed,1,topic_count=5)
        self.clients.append(relay)
        entered,release,own_sent=threading.Event(),threading.Event(),threading.Event()
        class BlockingConnection:
            def __init__(self):self.lock=threading.Lock()
            def publish(self,topic,payload,retain=True,keep_alive=False,validator=None):
                with self.lock:
                    if json.loads(payload)['subscriber_id']=='child':
                        entered.set();release.wait(3)
                    else:own_sent.set()
                return True
            def close(self):pass
        relay._connection=lambda broker:BlockingConnection()
        with patch.object(nodes,'encrypt',side_effect=lambda key,text:text):
            try:
                self.run_thread(relay._publish,'A','/status','key',dict(type='CMD_ACK',subscriber_id='child'),False)
                self.assertTrue(entered.wait(1))
                worker=self.run_thread(relay._publish,'A','/status','key',
                                       dict(type='CMD_ACK',subscriber_id=relay.publisher_id),False)
                self.assertTrue(own_sent.wait(.4))
                worker.join(1)
            finally:release.set()

    def test_slow_status_send_does_not_stop_decoding_later_client_status(self):
        relay=nodes.clientb(1,self.seed,1,topic_count=5)
        self.clients.append(relay)
        relay.path_to_clientc_found=True
        relay.latest_welcome=self.welcome()
        entered,release=threading.Event(),threading.Event()
        def send(data):entered.set();release.wait(3);return True
        relay._send_status=send
        self.run_thread(relay.process_results_callback)
        def put(origin):
            data=dict(type='CMD_ACK',token=self.token,controller_session='session-1',
                      subscriber_id=origin,selected_publisher_id=relay.publisher_id,
                      issued_at=time.time(),sequence=1)
            relay.status_queue.put((nodes.encrypt('key',json.dumps(data)),'key','B'))
        try:
            put('first');self.assertTrue(entered.wait(1));put('second')
            self.wait_for(lambda:'second' in relay.subscribers,timeout=.4)
        finally:release.set()

    def test_forwarding_keeps_only_the_latest_queued_status_per_origin(self):
        relay=nodes.clientb(1,self.seed,1,topic_count=5)
        self.clients.append(relay)
        relay.status_forward_pool.shutdown(wait=True)
        relay.status_forward_pool=nodes.ThreadPoolExecutor(max_workers=1)
        relay.path_to_clientc_found=True
        relay.latest_welcome=self.welcome()
        entered,release=threading.Event(),threading.Event()
        sent=[]
        def send(data):
            if data['subscriber_id']=='busy':entered.set();release.wait(3)
            sent.append((data['subscriber_id'],data['sequence']))
            return True
        relay._send_status=send
        def status(origin,seq):
            return dict(type='CMD_ACK',token=self.token,controller_session='session-1',
                        subscriber_id=origin,issued_at=time.time(),sequence=seq)
        try:
            relay._queue_forwarded_status(status('busy',1))
            self.assertTrue(entered.wait(1))
            for seq in [1,2,3]:relay._queue_forwarded_status(status('waiting',seq))
            release.set()
            self.wait_for(lambda:('waiting',3) in sent)
            self.assertNotIn(('waiting',1),sent)
            self.assertNotIn(('waiting',2),sent)
            self.assertEqual(relay.metrics.snapshot()['counts'].get('status_coalesced'),2)
        finally:release.set()

    def test_general_status_results_are_not_coalesced(self):
        relay=nodes.clientb(1,self.seed,1,topic_count=5)
        self.clients.append(relay)
        relay.path_to_clientc_found=True
        relay.latest_welcome=self.welcome()
        sent=[]
        def send(data):
            sent.append(data['sequence'])
            if len(sent)==3:relay.stop_event.set()
            return True
        relay._send_status=send
        for seq in [1,2,3]:
            data=dict(type='status',token=self.token,controller_session='session-1',
                      subscriber_id='same-child',issued_at=time.time(),sequence=seq)
            relay.status_queue.put((nodes.encrypt('key',json.dumps(data)),'key','B'))
        worker=self.run_thread(relay.process_results_callback)
        worker.join(2)
        self.assertEqual(sent,[1,2,3])
        self.assertEqual(relay.metrics.snapshot()['counts'].get('status_coalesced',0),0)

    def test_relay_refreshes_welcome_after_waiting_for_its_status_subscription(self):
        relay = nodes.clientb(1,self.seed,1,topic_count=5,relay_broker_fraction=1)
        self.clients.append(relay)
        relay._prepare_relay(['A'],self.commands)
        relay.path_to_clientc_found = True
        first, newest = self.welcome(1), self.welcome(3)
        relay.latest_welcome = first
        def subscribe(*args):
            relay.latest_welcome = newest
            return SimpleNamespace(is_subscribed=lambda: True)
        relay._subscribe = subscribe
        sent=[]
        relay._publish=lambda broker,topic,key,data: sent.append(data) or True
        relay._forward_welcome(first)
        relay.forward_jobs['A'].result(2)
        self.assertEqual(sent[0]['sequence'],3)
        self.assertEqual(sent[0]['issued_at'],newest['issued_at'])

    def test_relay_subscription_failure_uses_retry_delay_not_welcome_timeout(self):
        relay=nodes.clientb(1,self.seed,1,topic_count=5,relay_broker_fraction=1,
                            retry_delay=.02,publisher_timeout=60)
        self.clients.append(relay)
        relay._prepare_relay(['A'],self.commands)
        relay.path_to_clientc_found=True
        relay.latest_welcome=self.welcome()
        relay._subscribe=lambda *args: None
        with patch.object(nodes.time,'monotonic',return_value=100):
            relay._forward_welcome(relay.latest_welcome)
            relay.forward_jobs['A'].result(2)
        self.assertAlmostEqual(relay.relay_channels['A']['retry_at'],100.02)

    def test_relay_job_errors_are_recorded_instead_of_hidden_in_futures(self):
        relay=nodes.clientb(1,self.seed,1,topic_count=5,relay_broker_fraction=1)
        self.clients.append(relay)
        relay._prepare_relay(['A'],self.commands)
        relay.path_to_clientc_found=True
        relay.latest_welcome=self.welcome()
        def broken(*args): raise OSError('simulated status connection failure')
        relay._subscribe=broken
        relay._forward_welcome(relay.latest_welcome)
        relay.forward_jobs['A'].result(2)
        self.assertEqual(relay.metrics.snapshot()['counts'].get('relay_error'),1)

    def test_transport_rechecks_message_validity_after_connecting(self):
        peer=node_transport.MQTTClient(1,'offline',None)
        published=[]
        valid=[True]
        def connect():
            valid[0]=False
            return True
        peer._ensure_connected=connect
        peer.client=SimpleNamespace(user_data_set=lambda data: None,
                                    publish=lambda *args,**kwargs: published.append(args))
        self.assertFalse(peer.publish('/welcome','payload',keep_alive=True,validator=lambda:valid[0]))
        self.assertEqual(published,[])

    def test_reconnect_cleans_paho_connecting_state_before_setting_timeout(self):
        peer=node_transport.MQTTClient(1,'offline',None)
        peer.client.connect_async('unused.invalid')  # Changes state only; no socket/thread.
        peer.loop_running=True
        peer.config.max_retries=1
        def start_loop():
            peer.client.user_data_get()['connected']=True
            return 0
        with patch.object(peer.client,'connect',return_value=0), \
             patch.object(peer.client,'loop_stop',return_value=0) as stopped, \
             patch.object(peer.client,'loop_start',side_effect=start_loop) as started:
            self.assertTrue(peer._ensure_connected())
            stopped.assert_called_once()
            started.assert_called_once()

    def test_reconnect_restarts_the_network_loop_after_an_unexpected_disconnect(self):
        peer=node_transport.MQTTClient(1,'offline',None)
        state=dict(connected=False)
        userdata=[{}]
        starts=[]
        def start():
            starts.append(1)
            userdata[0]['connected']=True
        peer.client=SimpleNamespace(is_connected=lambda:state['connected'],
            disconnect=lambda:state.update(connected=False),loop_stop=lambda:None,
            connect=lambda broker:state.update(connected=True),
            loop_start=start,user_data_set=lambda d:userdata.__setitem__(0,d))
        peer.loop_running=True
        peer.config.max_retries=1
        peer.config.time_out=.02
        self.assertTrue(peer._ensure_connected())
        self.assertEqual(len(starts),1)

    def test_slow_ack_does_not_block_upstream_monitoring(self):
        entered, release = threading.Event(), threading.Event()
        original = nodes.clientb._send_status
        def slow_ack(node, status):
            entered.set()
            release.wait(3)
            return original(node, status)
        with patch.object(nodes.clientb, '_send_status', slow_ack):
            try:
                self.start_controller()
                leaf = self.start_node(1, ['A'])
                self.assertTrue(entered.wait(4))
                sequence = leaf.latest_welcome['sequence']
                self.wait_for(lambda: leaf.latest_welcome['sequence'] > sequence + 2)
                self.assertTrue(leaf.path_to_clientc_found)
            finally:
                release.set()

    def test_response_publish_failure_restarts_discovery(self):
        original = nodes.clientb._send_status
        failed = threading.Event()
        def fail_once(node, status):
            if not failed.is_set():
                failed.set()
                return False
            return original(node, status)
        with patch.object(nodes.clientb, '_send_status', fail_once):
            self.start_controller()
            leaf = self.start_node(1, ['A'])
            self.assertTrue(failed.wait(4))
            self.wait_for(lambda: leaf.publisher_id in self.status['session-1']['received_status'])
            self.assertTrue(leaf.path_to_clientc_found)

    def test_failed_ack_from_previous_selection_does_not_break_recovered_same_parent(self):
        leaf=nodes.clientb(1,self.seed,0,topic_count=5)
        self.clients.append(leaf)
        leaf.upstream=('A','same-key','same-topic')
        leaf.selection_id='previous-selection'
        leaf.ack_queue.put({'selection_id':'previous-selection'})
        def delayed_failure(data):
            # The old network operation finishes after rediscovery has already
            # confirmed the same publisher/channel under a new selection epoch.
            leaf.selection_id='recovered-selection'
            leaf.stop_event.set()
            return False
        leaf._send_status=delayed_failure
        leaf.process_acks_callback()
        self.assertFalse(leaf.status_failed.is_set())

    def test_leaf_recovers_when_its_relay_stops(self):
        self.start_controller()
        relay1 = self.start_node(1, ['A'], 'B')
        self.wait_for(lambda: relay1.path_to_clientc_found)
        leaf = self.start_node(3, ['B'])
        self.wait_for(lambda: leaf.path_to_clientc_found)
        relay2 = self.start_node(2, ['A'], 'B')
        self.wait_for(lambda: relay2.path_to_clientc_found)
        relay1.stop()
        self.wait_for(lambda: leaf.path_to_clientc_found and
                      leaf.latest_welcome['publisher_id'] == relay2.publisher_id)
        self.wait_for(lambda: leaf.publisher_id in relay2.subscribers)

    def test_shared_topic_does_not_prevent_relay_selecting_controller(self):
        self.start_controller()
        relay = nodes.clientb(1, self.seed, 1, topic_count=5)
        prepare = relay._prepare_relay
        # Force relay and controller to publish to the very same candidate.
        relay._prepare_relay = lambda brokers, commands: prepare(['A'], [commands[0]])
        self.clients.append(relay)
        self.run_thread(relay.start, ['A'])
        self.wait_for(lambda: relay.path_to_clientc_found)
        self.wait_for(lambda: relay.publisher_id in self.status['session-1']['subscribers'])
        time.sleep(.3)
        self.assertTrue(relay.path_to_clientc_found)

    def start_earlier_relay_on_broker_b(self):
        relay=nodes.clientb(1,self.seed,1,topic_count=5)
        prepare=relay._prepare_relay
        relay._prepare_relay=lambda brokers,commands:prepare(['B'],[commands[1]])
        self.clients.append(relay)
        self.run_thread(relay.start,['A'])
        self.wait_for(lambda:relay.path_to_clientc_found)
        topic=relay.relay_channels['B']['topic']
        self.wait_for(lambda:any(b=='B' and t==topic for b,t,p,r in self.network.history))
        return relay

    def test_available_earlier_relay_is_selected_even_when_clientc_is_on_same_broker(self):
        self.start_controller('A')
        self.wait_for(lambda:'session-1' in self.status)
        root_a_status=self.status['session-1']
        relay=self.start_earlier_relay_on_broker_b()
        self.start_controller('B',candidate_index=4)
        leaf=self.start_node(2,['B'])
        self.wait_for(lambda:leaf.path_to_clientc_found)
        self.assertEqual(leaf.latest_welcome['publisher_id'],relay.publisher_id)
        self.wait_for(lambda:leaf.publisher_id in root_a_status['received_status'])
        time.sleep(.3)
        self.assertTrue(leaf.path_to_clientc_found)
        self.assertEqual(leaf.latest_welcome['publisher_id'],relay.publisher_id)

    def test_late_relay_does_not_replace_a_healthy_current_publisher(self):
        self.start_controller('B',candidate_index=4)
        leaf=self.start_node(2,['B'])
        self.wait_for(lambda:leaf.path_to_clientc_found)
        self.assertEqual(leaf.latest_welcome['publisher_id'],'MASTER')
        self.start_controller('A')
        self.start_earlier_relay_on_broker_b()
        time.sleep(.3)
        self.assertTrue(leaf.path_to_clientc_found)
        self.assertEqual(leaf.latest_welcome['publisher_id'],'MASTER')


if __name__ == '__main__':
    unittest.main()
