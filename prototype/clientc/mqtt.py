"""Controller status reception and persistent publication transport."""
from cipher import decrypt
import json
import threading
import time
from mqtt_protocol import fresh_status
from overlay_transport import MQTTClient

_publishers = {}
_lock = threading.Lock()
_options = {}


def configure(options):
    global _options
    _options = options


def connection(broker, stop=None, options=None):
    opts = _options if options is None else options
    peer = MQTTClient('MASTER', broker, None)
    peer.metrics = opts.get('metrics')
    selected_stop = stop if stop is not None else opts.get('stop_event')
    if selected_stop is not None:
        peer.stop_event = selected_stop
    peer.config.time_out = opts.get('mqtt_timeout', 10)
    peer.config.max_retries = opts.get('connect_attempts', 5)
    peer.config.retry_delay = opts.get('retry_delay', 10)
    return peer


def subscribe_multitopics_on_broker(broker, topics, cipher_keys, client_id, token,
                                   ready=None, stop=None, session=None, status_callback=None, **options):
    ready = ready or threading.Event()
    stop = stop or threading.Event()
    state = dict(token=token, session=session, broker=broker, subscribers={},
                 received_status={}, status_callback=status_callback,
                 publisher_timeout=options.get('publisher_timeout'))
    peer = connection(broker, stop, options)
    def receive(client, userdata, message):
        metrics = options.get('metrics')
        if metrics:
            metrics.record('application_receive', broker=broker, topic=message.topic,
                           bytes=len(message.payload), retained=bool(message.retain))
        key = cipher_keys.get(message.topic)
        if key:
            message_processor(client, state, message.topic,
                              decrypt(key, message.payload.decode('utf-8', errors='replace')))
    peer.client.on_message = receive
    try:
        while not stop.is_set():
            if not peer.is_subscribed():
                ready.clear()
                if all(peer.subscribe(topic, cipher_keys[topic]) for topic in topics):
                    ready.set()
                else:
                    stop.wait(options.get('retry_delay', 10))
            stop.wait(.1)
    finally:
        ready.clear()
        peer.close()


def publish_on_broker(broker, topic, encrypted_message, token):
    with _lock:
        peer = _publishers.get(broker)
        if peer is None:
            peer = connection(broker)
            _publishers[broker] = peer
    return peer.publish(topic, encrypted_message, retain=True, keep_alive=True)


def close_publishers():
    with _lock:
        for peer in _publishers.values():
            peer.close()
        _publishers.clear()


def message_processor(client, userdata, topic, decrypted_message):
    try:
        data = json.loads(decrypted_message)
        if not isinstance(data, dict) or not fresh_status(
                data, userdata['token'], userdata.get('session'),
                timeout=userdata.get('publisher_timeout')):
            return
        subscriber = data['subscriber_id']
        userdata['received_status'][subscriber] = data
        if data.get('selected_publisher_id') == 'MASTER':
            userdata['subscribers'][subscriber] = data
        if userdata.get('status_callback'):
            userdata['status_callback'](userdata['broker'], data)
    except (ValueError, TypeError, KeyError):
        return
