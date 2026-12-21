import hashlib
import json
import os
import queue
import struct
import sys
from pathlib import Path
import uuid
from functools import lru_cache
from concurrent.futures import ThreadPoolExecutor
from collections import deque

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mqtt_protocol import (PUBLISHER_TIMEOUT, DISCOVERY_WAIT,
                           fresh_welcome, newer_welcome, fresh_status)
import random
import threading
import time
from cipher import encrypt, generate_aes_key_from_seed, decrypt
from string_generator import generate_and_split_base_strings
from tga_generator import *
from mqtt import MQTTClient
from overlay_channels import channel_topic, seed_integer, read_known_topic_indices
from overlay_metrics import Recorder

class ColoredFormatter(logging.Formatter):
    BLUE = "\033[94m"
    RED = "\033[91m"
    RESET = "\033[0m"

    def __init__(self, is_relay, fmt=None):
        color = self.RED if is_relay else self.BLUE
        self.color = color
        fmt = fmt or "%(levelname)s - %(message)s"
        super().__init__(fmt)

    def format(self, record):
        message = super().format(record)
        return f"{self.color}{message}{self.RESET}"

class Logger:
    def __init__(self, is_relay=False):
        self.logger = logging.getLogger(f"clientb_logger_{id(self)}")
        self.logger.setLevel(logging.DEBUG)
        self.logger.propagate = False  # <--- This prevents duplication

        handler = logging.StreamHandler()
        formatter = ColoredFormatter(is_relay)
        handler.setFormatter(formatter)

        if not self.logger.handlers:
            self.logger.addHandler(handler)

    def log_context(self, clientb_id=None, broker=None):
        if clientb_id and broker:
            return f"{clientb_id}::{broker}"
        elif clientb_id:
            return f"{clientb_id}: "
        elif broker:
            return f"{broker}: "
        return ""

    def info(self, message, clientb_id=None, broker=None):
        self.logger.info(f"{self.log_context(clientb_id, broker)} {message}")

    def error(self, message, clientb_id=None, broker=None):
        self.logger.error(f"{self.log_context(clientb_id, broker)} {message}")

    def warning(self, message, clientb_id=None, broker=None):
        self.logger.warning(f"{self.log_context(clientb_id, broker)} {message}")


class TopicGenerator:
    def __init__(self, logger):
        self.logger = logger

    def generate_topic_parameters(self, seed):
        seed_str = str(seed)
        hash_obj = hashlib.md5(seed_str.encode())
        hash_bytes = hash_obj.digest()
        length_value, level_value = struct.unpack('II', hash_bytes[:8])
        topic_length = 10 + (length_value % 91)
        topic_level = 2 + (level_value % 9)
        return topic_length, topic_level

    def get_random_ip_without_repetition(self, base_brokers_set):
        shuffled_ips = base_brokers_set.copy()
        random.shuffle(shuffled_ips)  # Shuffle the IPs
        for ip in shuffled_ips:  # Yield one IP at a time
            yield ip


class ChannelManager:
    def __init__(self, logger, topic_generator):
        self.logger = logger
        self.topic_generator = topic_generator

    @lru_cache(maxsize=2048)
    def get_broker_channel(self, selected_broker, status_string, seed):
        topic_length, topic_level = self.topic_generator.generate_topic_parameters(seed)
        half = len(status_string) // 2
        key_seed = status_string[:half]
        tga_seed = status_string[half:]
        topic = channel_topic(seed, selected_broker, status_string, topic_length, topic_level)
        cipher_key = generate_aes_key_from_seed(key_seed, selected_broker)
        return cipher_key, topic



class clientb:
    def __init__(self, clientb_id, seed, relay_probability=0.5, topic_count=1000,
                 relay_broker_fraction=.5, publisher_timeout=None, discovery_wait=None,
                 mqtt_timeout=10, connect_attempts=5, retry_delay=10,
                 relay_workers=0, metrics=None, known_topics_file=None, status_enabled=True):
        if not 0 <= relay_probability <= 1:
            raise ValueError("relay_probability must be between 0 and 1")
        if topic_count < 1 or not 0 < relay_broker_fraction <= 1 or relay_workers < 0:
            raise ValueError('Invalid topic count, relay broker fraction, or relay workers')
        self.clientb_id = clientb_id
        # Unique across machines and restarts, even with equal --instance values.
        self.publisher_id = f"clientb-{clientb_id}-{uuid.uuid4().hex}"
        self.seed = seed
        self.topic_count = topic_count
        self.relay_broker_fraction = relay_broker_fraction
        self.publisher_timeout = publisher_timeout
        self.discovery_wait = discovery_wait
        self.mqtt_timeout, self.connect_attempts, self.retry_delay = mqtt_timeout, connect_attempts, retry_delay
        self.metrics = metrics or Recorder(identity=str(clientb_id))
        self.known_topics_file = known_topics_file
        self.status_enabled = status_enabled
        self.recent_welcomes = deque(maxlen=2)
        self.discovery_started_at = None
        self.choice_rng = random.Random(seed_integer(f'{seed}:{clientb_id}:choices'))
        self.token = hashlib.sha256(seed.encode()).hexdigest()
        self.is_relay = random.SystemRandom().random() < relay_probability
        self.logger = Logger(is_relay=self.is_relay)
        self.logger.info(f"clientb {clientb_id} initialized. Relay: {self.is_relay}")
        self.topic_generator = TopicGenerator(self.logger)
        self.channel_manager = ChannelManager(self.logger, self.topic_generator)
        self.stop_event = threading.Event()
        self.path_to_clientc_found = False
        self.upstream = None
        self.latest_welcome = None
        self.relay_channels = {}
        self.subscribers = {}
        self.status_queue = queue.Queue()
        self.welcome_queue = queue.Queue(maxsize=1)
        self.ack_queue = queue.Queue(maxsize=1)
        self.status_failed = threading.Event()
        self.seen_status = {}
        self.status_pending = {}
        self.status_jobs = set()
        self.status_jobs_lock = threading.RLock()
        self.status_forward_pool = ThreadPoolExecutor(max_workers=4) if self.is_relay and status_enabled else None
        self.connections = []
        self.publishers = {}
        self.status_publishers = {}
        self.publishers_lock = threading.Lock()
        self.discovery_connection = None
        self.discovery_broker_failed = False
        self.first_confirmed_at = self.ready_at = self.last_welcome_received_at = None
        self.previous_parent = None
        self.selection_id = None
        self.relay_workers = relay_workers
        self.forward_pool = None
        self.forward_jobs = {}
        self.metrics.record('role', is_relay=self.is_relay, probability=relay_probability,
                            publisher_id=self.publisher_id)

    def _fresh(self, data, own_id=None):
        return fresh_welcome(data, self.token, own_id, timeout=self.publisher_timeout)

    def _connection(self, broker):
        connection = MQTTClient(self.clientb_id, broker, self.status_queue, relay=self.is_relay)
        connection.metrics, connection.stop_event = self.metrics, self.stop_event
        if hasattr(connection, 'config'):
            connection.config.time_out = self.mqtt_timeout
            connection.config.max_retries = self.connect_attempts
            connection.config.retry_delay = self.retry_delay
        return connection

    def _subscribe(self, broker, topic, key, inbox, connection=None):
        owned = connection is None
        connection = connection or self._connection(broker)
        # Network callbacks only enqueue. Publishing/disconnecting runs outside them.
        def receive(client, userdata, message):
            if message.topic != topic:
                return
            self.metrics.record('application_receive', broker=broker, topic=topic,
                                bytes=len(message.payload), retained=bool(message.retain))
            inbox.put((message.payload.decode('utf-8', errors='replace'), key, broker))
        connection.client.on_message = receive
        if connection.subscribe(topic, key) and not self.stop_event.is_set():
            if owned:
                self.connections.append(connection)
            return connection
        if owned:
            connection.close()
        elif not connection.is_connected():
            self.discovery_broker_failed = True
        return None

    def _publish(self, broker, topic, key, data, retain=True):
        if self.stop_event.is_set():
            return False
        if not self.status_enabled and data.get('type') != 'CMD':
            return False
        if data.get("type") == "CMD" and not self._fresh(data):
            return False
        with self.publishers_lock:
            # A slow status PUBACK/reconnection must not hold the welcome
            # transport's operation lock, or vice versa.
            publishers = self.publishers if data.get('type') == 'CMD' else self.status_publishers
            # Each status worker owns its MQTT session. A descendant's delayed
            # PUBACK cannot block the relay's own ACK or every other descendant.
            connection_id = broker if data.get('type') == 'CMD' else (broker,threading.get_ident())
            connection = publishers.get(connection_id)
            if connection is None:
                connection = self._connection(broker)
                publishers[connection_id] = connection
                connection.purpose = ('welcome_publish' if data.get('type') == 'CMD'
                                      else 'own_status_publish' if data.get('subscriber_id') == self.publisher_id
                                      else 'forwarded_status_publish')
        started = time.monotonic()
        payload = encrypt(key, json.dumps(data))
        self.metrics.record('encrypt', seconds=time.monotonic()-started)
        self.metrics.record('application_publish_attempt', broker=broker, topic=topic,
                            message_type=data.get('type'), sequence=data.get('sequence'),
                            origin=data.get('subscriber_id', 'MASTER'), bytes=len(payload))
        options = {}
        if data.get('type') == 'CMD':
            options['validator'] = lambda: self.path_to_clientc_found and self._fresh(data)
        ok = connection.publish(topic, payload, retain=retain, keep_alive=True, **options)
        self.metrics.record('application_publish', broker=broker, topic=topic, ok=bool(ok),
                            message_type=data.get('type'), sequence=data.get('sequence'))
        if ok and data.get('type') in ('CMD_ACK', 'SYNC_ACK', 'status'):
            self.metrics.record('ack_sent' if data.get('subscriber_id') == self.publisher_id else 'ack_forward',
                                broker=broker, origin=data.get('subscriber_id'), sequence=data.get('sequence'),
                                status_age=time.time()-data.get('issued_at',time.time()))
        return ok

    def _decode(self, item):
        payload, key, broker = item
        try:
            data = json.loads(decrypt(key, payload, str(self.clientb_id)))
            return data if isinstance(data, dict) else None
        except (ValueError, TypeError):
            return None

    def _prepare_relay(self, brokers, commands):
        count = max(1, int(len(brokers) * self.relay_broker_fraction))
        for broker in self.choice_rng.sample(brokers, min(count, len(brokers))):
            command = self.choice_rng.choice(commands)
            # A private response channel prevents collisions between publishers.
            status = uuid.uuid4().hex + uuid.uuid4().hex
            command_key, command_topic = self.channel_manager.get_broker_channel(broker, command, self.seed)
            status_key, status_topic = (self.channel_manager.get_broker_channel(broker, status, self.seed)
                                        if self.status_enabled else (None,None))
            self.relay_channels[broker] = {
                "topic": command_topic, "cipher_key": command_key,
                "candidate_index": commands.index(command),
                "status_base_string": status, "status_topic": status_topic,
                "status_key": status_key, "listener": None,
                "last_publish_at": None, "retry_at": 0,
            }
        self.metrics.record('relay_targets', brokers=list(self.relay_channels),
                            forward_workers=self.relay_workers or len(self.relay_channels))

    def _forward_welcome(self, welcome):
        if not self.relay_channels or self.stop_event.is_set():
            return
        if self.forward_pool is None:
            # Auto mode gives each destination an independent outstanding job.
            # An explicit positive --relay-workers still permits a shared cap.
            self.forward_pool = ThreadPoolExecutor(
                max_workers=self.relay_workers or len(self.relay_channels))
        def forward_one(item):
            broker, channel = item
            self.metrics.record('relay_forward_started', broker=broker,
                                queued_seconds=time.monotonic()-channel['job_submitted_at'])
            current = welcome
            latest = self.latest_welcome
            if latest and newer_welcome(latest, current):
                current = latest
            if not self.path_to_clientc_found:
                return
            if (self.stop_event.is_set() or not self._fresh(current)
                    or time.monotonic() < channel['retry_at']):
                return
            # SUBACK must precede the announcement of this response channel.
            if self.status_enabled and channel["listener"] is None:
                channel["listener"] = self._subscribe(
                    broker, channel["status_topic"], channel["status_key"], self.status_queue)
            if self.status_enabled and (channel["listener"] is None or not channel["listener"].is_subscribed()):
                if channel['listener'] is not None:
                    channel['listener'].close()
                    if channel['listener'] in self.connections:
                        self.connections.remove(channel['listener'])
                    channel['listener'] = None
                channel['retry_at'] = time.monotonic() + self.retry_delay
                return
            # Preparing the response channel may take several connection
            # attempts. Use the newest root welcome received during that wait.
            latest = self.latest_welcome
            if latest and newer_welcome(latest, current):
                current = latest
            if not self.path_to_clientc_found or not self._fresh(current):
                return
            data = dict(current)
            data.update(publisher_id=self.publisher_id,
                        status_base_string=channel["status_base_string"])
            # Preserve the controller's issued_at/date/session/sequence.
            if self._publish(broker, channel["topic"], channel["cipher_key"], data):
                now = time.time()
                gap = now-channel['last_publish_at'] if channel['last_publish_at'] else None
                channel['last_publish_at'] = now
                self.metrics.record('relay_forward', broker=broker, topic=channel['topic'],
                                    sequence=data['sequence'], update_gap=gap,
                                    welcome_age=now-data['issued_at'])
        def forward(item):
            try:
                forward_one(item)
            except Exception as error:
                if not self.stop_event.is_set():
                    self.metrics.record('relay_error', broker=item[0],
                                        error=f'{type(error).__name__}: {error}')
        # Network identities and decisions stay separate; only a node's own
        # independent downstream operations use this bounded worker pool.
        for broker, channel in self.relay_channels.items():
            pending = self.forward_jobs.get(broker)
            if pending is None or pending.done():
                channel['job_submitted_at'] = time.monotonic()
                self.forward_jobs[broker] = self.forward_pool.submit(forward, (broker, channel))
            else:
                self.metrics.record('relay_forward_busy', broker=broker,
                                    busy_seconds=time.monotonic()-channel['job_submitted_at'])

    def _send_status(self, data):
        if not self.status_enabled:
            return False
        upstream, welcome = self.upstream, self.latest_welcome
        if not upstream or not welcome or not self._fresh(welcome, self.publisher_id):
            return False
        if data.get("controller_session") != welcome["controller_session"]:
            return False
        if data.get('subscriber_id') == self.publisher_id and data.get('selection_id') != self.selection_id:
            self.metrics.record('stale_ack_dropped')
            return True
        broker, key, topic = upstream
        return self._publish(broker, topic, key, data, retain=False)

    def _accept_welcome(self, broker, data):
        key, topic = (self.channel_manager.get_broker_channel(broker, data["status_base_string"], self.seed)
                      if self.status_enabled else (None,None))
        self.latest_welcome = data
        self.upstream = (broker, key, topic)
        self.path_to_clientc_found = True
        if self.selection_id is None:
            self.selection_id = uuid.uuid4().hex
            self.metrics.record('selection_started', broker=broker, publisher_id=data['publisher_id'],
                                selection_id=self.selection_id)
        now = time.time()
        if self.first_confirmed_at is None:
            self.first_confirmed_at = now
        self.metrics.record('welcome_accepted', broker=broker, publisher_id=data['publisher_id'],
                            sequence=data['sequence'], welcome_age=now-data['issued_at'],
                            update_gap=now-self.last_welcome_received_at if self.last_welcome_received_at else None)
        self.last_welcome_received_at = now
        self.recent_welcomes.append(dict(received_at=now, controller_session=data['controller_session'],
                                         sequence=data['sequence'], selection_id=self.selection_id))
        if self.previous_parent != data['publisher_id']:
            self.metrics.record('parent_selected', broker=broker, publisher_id=data['publisher_id'],
                                previous=self.previous_parent)
            self.previous_parent = data['publisher_id']
        if self.status_enabled:
            self._queue_own_status(broker, data)
        if self.is_relay:
            # A slow downstream broker must not stop upstream monitoring.
            # Keep only the newest welcome while forwarding is in progress.
            try:
                self.welcome_queue.get_nowait()
            except queue.Empty:
                pass
            self.welcome_queue.put_nowait(data)

    def _queue_own_status(self, broker, data):
        status = {
            "token": self.token, "type": "CMD_ACK", "clientb_id": self.clientb_id,
            "subscriber_id": self.publisher_id,
            "selected_publisher_id": data["publisher_id"],
            "selected_broker": broker, "selection_id": self.selection_id,
            "controller_session": data["controller_session"], "sequence": data["sequence"],
            "issued_at": time.time(), "msg": "selected",
        }
        try:
            self.ack_queue.get_nowait()
        except queue.Empty:
            pass
        self.ack_queue.put_nowait(status)

    def process_welcomes_callback(self):
        while not self.stop_event.is_set():
            try:
                welcome = self.welcome_queue.get(timeout=.2)
            except queue.Empty:
                continue
            if self.path_to_clientc_found and self._fresh(welcome):
                try:
                    self._forward_welcome(welcome)
                except Exception as error:
                    if not self.stop_event.is_set():
                        self.metrics.record('relay_error', error=f'{type(error).__name__}: {error}')

    def process_acks_callback(self):
        while not self.stop_event.is_set():
            try:
                status = self.ack_queue.get(timeout=.2)
            except queue.Empty:
                continue
            upstream = self.upstream
            selection = self.selection_id
            if (not self._send_status(status) and upstream and upstream == self.upstream
                    and selection == self.selection_id):
                self.status_failed.set()

    def process_results_callback(self):
        while not self.stop_event.is_set():
            try:
                data = self._decode(self.status_queue.get(timeout=.2))
            except queue.Empty:
                continue
            welcome = self.latest_welcome
            if not data or not welcome or not fresh_status(
                    data, self.token, welcome["controller_session"], timeout=self.publisher_timeout):
                if data:
                    self.metrics.record('status_rejected', reason='invalid_or_expired',
                                        origin=data.get('subscriber_id'))
                continue
            subscriber = data["subscriber_id"]
            signature = (data.get("sequence"), data.get("issued_at"), data.get("type"))
            previous = self.seen_status.get(subscriber)
            if previous == signature or (previous is not None and data.get('type') == 'CMD_ACK'
                                         and previous[2] == 'CMD_ACK' and data['issued_at'] <= previous[1]):
                continue
            self.seen_status[subscriber] = signature
            if data.get("selected_publisher_id") == self.publisher_id:
                self.subscribers[subscriber] = dict(data)
                self.logger.info(f"Selected by {subscriber}", self.clientb_id)
            if data.get('type') == 'CMD_ACK':
                self._queue_forwarded_status(data)
            else:
                # General application results are not replaceable membership
                # updates: preserve their existing one-message-at-a-time flow.
                self._send_status(data)

    def _queue_forwarded_status(self, data):
        """Keep the latest queued ACK per origin; never block status reception."""
        if not self.status_enabled:
            return
        origin = data['subscriber_id']
        with self.status_jobs_lock:
            if self.stop_event.is_set():
                return
            if origin in self.status_pending:
                self.metrics.record('status_coalesced', origin=origin)
            self.status_pending[origin] = data
            if origin not in self.status_jobs:
                self.status_jobs.add(origin)
                self.status_forward_pool.submit(self._forward_latest_status, origin)

    def _forward_latest_status(self, origin):
        with self.status_jobs_lock:
            data = self.status_pending.pop(origin, None)
        try:
            welcome = self.latest_welcome or {}
            if data and not self.stop_event.is_set():
                if fresh_status(data,self.token,welcome.get('controller_session'),
                                timeout=self.publisher_timeout):
                    if not self._send_status(data):
                        self.metrics.record('status_forward_failed', origin=origin)
                else:
                    self.metrics.record('status_rejected', origin=origin, reason='expired_before_forward')
        except Exception as error:
            if not self.stop_event.is_set():
                self.metrics.record('status_forward_error', origin=origin,
                                    error=f'{type(error).__name__}: {error}')
        finally:
            # One send per job makes the executor FIFO fair across origins.
            with self.status_jobs_lock:
                if origin in self.status_pending and not self.stop_event.is_set():
                    self.status_forward_pool.submit(self._forward_latest_status, origin)
                else:
                    self.status_jobs.discard(origin)

    def _follow_candidate(self, broker, topic, key):
        inbox = queue.Queue()
        shared = self.discovery_connection
        self.metrics.record('topic_attempt', broker=broker, topic=topic)
        connection = self._subscribe(broker, topic, key, inbox, shared)
        if connection is None:
            self.metrics.record('topic_rejected', broker=broker, topic=topic, reason='subscription_failed')
            return
        candidate = None
        confirmed = False
        deadline = time.monotonic() + (self.discovery_wait or DISCOVERY_WAIT)
        reason = 'no_message'
        try:
            while not self.stop_event.is_set():
                if self.status_failed.is_set():
                    reason = 'status_channel_failed'
                    return  # A broken response channel also requires rediscovery.
                if not connection.is_connected():
                    reason = 'connection_lost'
                    return
                if candidate and not self._fresh(candidate, self.publisher_id):
                    reason = 'welcome_expired'
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    reason = 'no_new_welcome' if candidate else 'no_message'
                    return
                try:
                    data = self._decode(inbox.get(timeout=min(.2, remaining)))
                except queue.Empty:
                    continue
                if data and data.get('token') == self.token and data.get('publisher_id'):
                    self.metrics.record('candidate_seen', broker=broker, topic=topic,
                                        publisher_id=data['publisher_id'])
                if not data or not self._fresh(data, self.publisher_id):
                    reason = 'invalid_welcome' if data else 'decryption_or_payload_error'
                    if data:
                        if data.get('type') != 'CMD': reason = 'not_a_welcome'
                        elif data.get('token') != self.token: reason = 'wrong_experiment'
                        elif data.get('publisher_id') == self.publisher_id: reason = 'own_publisher'
                        elif isinstance(data.get('issued_at'), (int, float)):
                            reason = 'expired_or_invalid_timestamp'
                    if data and data.get('token') == self.token and data.get('publisher_id'):
                        self.metrics.record('publisher_rejected', broker=broker, topic=topic,
                                            publisher_id=data['publisher_id'], reason=reason)
                    # Expired retained welcomes and status never confirm a publisher.
                    if candidate is None:
                        return
                    continue
                if candidate is not None and data["publisher_id"] != candidate["publisher_id"]:
                    self.metrics.record('publisher_rejected', broker=broker, topic=topic,
                                        publisher_id=data['publisher_id'], reason='other_publisher_on_topic')
                    continue  # Other publishers may share this topic; confirm one at a time.
                if candidate is None:
                    candidate = data
                    confirmed = False
                    self.path_to_clientc_found = False
                    self.upstream = None
                    deadline = time.monotonic() + (self.publisher_timeout or PUBLISHER_TIMEOUT)
                    continue
                if not newer_welcome(data, candidate):
                    continue
                # Never forward an older controller welcome after rediscovery.
                if self.latest_welcome and not newer_welcome(data, self.latest_welcome):
                    continue
                candidate = data
                deadline = time.monotonic() + (self.publisher_timeout or PUBLISHER_TIMEOUT)
                if not confirmed:
                    self.logger.info(f"Publisher confirmed: {data['publisher_id']}", self.clientb_id, broker)
                confirmed = True
                self._accept_welcome(broker, data)
        finally:
            if candidate is not None and not confirmed:
                self.metrics.record('publisher_rejected', broker=broker, topic=topic,
                                    publisher_id=candidate['publisher_id'], reason=reason)
            self.metrics.record('path_lost' if confirmed else 'topic_rejected', broker=broker,
                                topic=topic, publisher_id=candidate.get('publisher_id') if candidate else None,
                                reason='experiment_stop' if self.stop_event.is_set() else reason)
            self.path_to_clientc_found = False
            self.upstream = None
            self.selection_id = None
            self.status_failed.clear()
            if shared is None:
                connection.close()
                self.connections.remove(connection)
            elif not self.stop_event.is_set() and not connection.unsubscribe(topic):
                self.discovery_broker_failed = True
            self.logger.info("Publisher unavailable; resuming discovery", self.clientb_id, broker)

    def _discovery_commands(self, brokers, commands):
        if self.known_topics_file is None:
            return {broker: commands for broker in brokers}
        self.metrics.record('known_topics_wait_started')
        while not self.stop_event.is_set():
            indices = read_known_topic_indices(self.known_topics_file, self.seed, brokers, len(commands))
            if indices is not None:
                self.metrics.record('known_topics_loaded',
                                    candidates_per_broker={b: len(v) for b, v in indices.items()})
                return {broker: [commands[i] for i in indices[broker]] for broker in brokers}
            self.stop_event.wait(.1)
        return None

    def start(self, base_brokers_set):
        commands, _ = generate_and_split_base_strings(self.seed, self.topic_count)
        brokers = list(dict.fromkeys(b for b in base_brokers_set if b))
        if not brokers:
            raise ValueError("The broker list is empty")
        self.choice_rng.shuffle(brokers)
        self.metrics.record('broker_order', brokers=brokers)
        if self.status_enabled:
            threading.Thread(target=self.process_acks_callback, daemon=True).start()
        if self.is_relay:
            self._prepare_relay(brokers, commands)
            if self.status_enabled:
                threading.Thread(target=self.process_results_callback, daemon=True).start()
            threading.Thread(target=self.process_welcomes_callback, daemon=True).start()
        self.ready_at = time.time()
        self.metrics.record('node_ready', is_relay=self.is_relay)
        try:
            broker_commands = self._discovery_commands(brokers, commands)
            if broker_commands is None:
                return
            self.discovery_started_at = time.time()
            self.metrics.record('discovery_started', mode='known-topics' if self.known_topics_file else 'full')
            while not self.stop_event.is_set():
                for broker in brokers:
                    if not broker_commands[broker]:
                        continue
                    self.discovery_connection = self._connection(broker)
                    self.connections.append(self.discovery_connection)
                    self.discovery_broker_failed = False
                    # All subscribers visit the deterministic TGA candidates in order.
                    try:
                        for command in broker_commands[broker]:
                            if self.stop_event.is_set():
                                return
                            key, topic = self.channel_manager.get_broker_channel(broker, command, self.seed)
                            self._follow_candidate(broker, topic, key)
                            if self.discovery_broker_failed:
                                break
                    finally:
                        self.discovery_connection.close()
                        if self.discovery_connection in self.connections:
                            self.connections.remove(self.discovery_connection)
                        self.discovery_connection = None
                self.stop_event.wait(random.uniform(.2, 1.0))
        finally:
            self.stop()

    def stop(self):
        self.stop_event.set()
        with self.status_jobs_lock:
            if self.status_forward_pool:
                self.status_forward_pool.shutdown(wait=False, cancel_futures=True)
        if self.forward_pool:
            self.forward_pool.shutdown(wait=False, cancel_futures=True)
        for connection in (self.connections[:] + list(self.publishers.values())
                           + list(self.status_publishers.values())):
            connection.close()
