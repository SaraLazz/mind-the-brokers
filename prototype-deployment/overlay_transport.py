import hashlib
import logging
import time
import json
import threading
import paho.mqtt.client as mqtt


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
        self.logger = logging.getLogger(f"clientb_logger_mqtt_{id(self)}")
        self.logger.setLevel(logging.DEBUG)
        self.logger.propagate = False  # <--- This prevents duplication

        handler = logging.StreamHandler()
        formatter = ColoredFormatter(is_relay)
        handler.setFormatter(formatter)

        if not self.logger.handlers:
            self.logger.addHandler(handler)


    def info(self, message, clientb_id=None, broker=None):
        """Log info message with context."""
        self.logger.info(f"{self.log_context(clientb_id, broker)} {message}")

    def error(self, message, clientb_id=None, broker=None):
        """Log error message with context."""
        self.logger.error(f"{self.log_context(clientb_id, broker)} {message}")

    def warning(self, message, clientb_id=None, broker=None):
        """Log warning message with context."""
        self.logger.warning(f"{self.log_context(clientb_id, broker)} {message}")

    def log_context(self, clientb_id=None, broker=None):
        """Generate contextual log prefix."""
        if clientb_id and broker:
            return f"{clientb_id}::{broker}"
        elif clientb_id:
            return f"{clientb_id}: "
        elif broker:
            return f"{broker}: "
        return ""


class MQTTConfig:
    def __init__(self):
        self.max_retries = 5
        self.retry_delay = 1
        self.time_out = 5


class MQTTClient:
    """QoS-1 operations on a reusable connection, with bounded reconnects."""
    def __init__(self, client_id, broker, result_queue, relay=False):
        self.client_id, self.broker = client_id, broker
        self.result_queue = result_queue
        self.is_relay = relay
        self.logger = Logger(is_relay=relay)
        self.config = MQTTConfig()
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, reconnect_on_failure=False)
        self.client.connect_timeout = self.config.time_out
        self.subscription_ready = threading.Event()
        self.connection_ready = threading.Event()
        self.unsubscribe_ready = threading.Event()
        self.publish_lock = threading.RLock()
        self.unsubscribe_ok = False
        self.metrics = None
        self.stop_event = threading.Event()
        self.loop_running = False
        self.closed = False
        self.closing = False
        self.session_active = False
        self.setup_callbacks()

    def event(self, kind, **data):
        if self.metrics:
            self.metrics.record(kind, broker=self.broker, purpose=getattr(self,'purpose',None), **data)

    def setup_callbacks(self):
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.on_publish = self._on_publish
        self.client.on_subscribe = self._on_subscribe
        self.client.on_unsubscribe = self._on_unsubscribe
        self.client.on_disconnect = self._on_disconnect

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        userdata = userdata or {}
        if reason_code.is_failure:
            userdata['connect_error'] = str(reason_code)
        else:
            userdata['connected'] = True
            self.session_active = True
            self.event('connection_success')
            if userdata.get('target') == 'subscribe':
                self.subscription_ready.clear()
                client.subscribe(userdata['topic'], qos=1)
        self.connection_ready.set()

    def _on_subscribe(self, client, userdata, mid, reason_code_list, properties):
        ok = bool(reason_code_list) and all(not code.is_failure for code in reason_code_list)
        userdata['subscription_complete'] = ok
        userdata['subscription_rejected'] = not ok
        if ok:
            self.subscription_ready.set()
        else:
            self.event('transport_error', phase='suback', error=str(reason_code_list))

    def _on_unsubscribe(self, client, userdata, mid, reason_code_list, properties):
        # MQTT 3.1.1 supplies an empty list; it is a successful UNSUBACK.
        self.unsubscribe_ok = not any(code.is_failure for code in reason_code_list)
        self.unsubscribe_ready.set()
        if not self.unsubscribe_ok:
            self.event('transport_error', phase='unsuback', error=str(reason_code_list))

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        self.subscription_ready.clear()
        if self.session_active:
            self.session_active = False
            self.event('connection_end', expected=self.closing, error=str(reason_code))
        if userdata:
            userdata['connected'] = False
        if not self.closing:
            self.event('connection_lost', error=str(reason_code))

    def _on_message(self, client, userdata, message):
        self._process_message(client, userdata, message.topic, message.payload.decode('utf-8'))

    def _on_publish(self, client, userdata, mid, reason_code=None, properties=None):
        pass

    def is_connected(self):
        return not self.closed and self.client.is_connected()

    def is_subscribed(self):
        return self.is_connected() and self.subscription_ready.is_set()

    def _disconnect(self):
        self.closing = True
        try:
            self.client.disconnect()
            if self.loop_running:
                self.client.loop_stop()
                self.loop_running = False
            if self.session_active:
                self.session_active = False
                self.event('connection_end', expected=True)
        finally:
            self.closing = False

    def _ensure_connected(self):
        if self.closed or self.stop_event.is_set():
            return False
        if self.client.is_connected():
            return True
        for attempt in range(1, self.config.max_retries + 1):
            if attempt > 1 and self.stop_event.wait(self.config.retry_delay):
                return False
            userdata = dict(target='connect', connected=False, broker=self.broker)
            self.client.user_data_set(userdata)
            self.connection_ready.clear()
            self.event('connection_attempt', attempt=attempt)
            stage = 'reconnect_cleanup'
            try:
                # Paho can be DISCONNECTING/CONNECTING while is_connected()
                # is false. Close/join the previous loop before reconfiguring
                # or reconnecting; loop_running alone does not mean it is alive.
                if self.loop_running:
                    self._disconnect()
                self.client.connect_timeout = self.config.time_out
                stage = 'tcp_connect'
                self.client.connect(self.broker)
                stage = 'connack'
                if not self.loop_running:
                    self.client.loop_start()
                    self.loop_running = True
                deadline = time.monotonic() + self.config.time_out
                while not userdata.get('connected'):
                    if userdata.get('connect_error'):
                        raise RuntimeError('CONNACK rejected: '+userdata['connect_error'])
                    if self.stop_event.wait(.01) or time.monotonic() >= deadline:
                        raise TimeoutError('MQTT CONNACK timeout')
                return True
            except Exception as error:
                self.event('transport_error', phase=stage, attempt=attempt,
                           error=f'{type(error).__name__}: {error}')
                self._disconnect()
                if self.stop_event.is_set():
                    break
        return False

    def subscribe(self, topic, cipher_key=None, is_clientc=False):
        with self.publish_lock:
            if not self._ensure_connected():
                return False
            userdata = dict(target='subscribe', topic=topic, cipher_key=cipher_key,
                            is_clientc=is_clientc, connected=True,
                            subscription_complete=False, subscription_rejected=False,
                            clientb_id=self.client_id, broker=self.broker)
            self.client.user_data_set(userdata)
            self.subscription_ready.clear()
            try:
                rc, mid = self.client.subscribe(topic, qos=1)
                if rc != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(mqtt.error_string(rc))
                deadline = time.monotonic()+self.config.time_out
                while not self.subscription_ready.is_set():
                    if userdata['subscription_rejected']:
                        return False
                    if (not self.is_connected() or self.stop_event.wait(.01)
                            or time.monotonic() >= deadline):
                        raise TimeoutError('SUBACK timeout or connection lost')
                self.event('subscribe_ack', topic=topic)
                return True
            except Exception as error:
                self.event('transport_error', phase='subscribe', topic=topic,
                           error=f'{type(error).__name__}: {error}')
                return False

    def unsubscribe(self, topic):
        with self.publish_lock:
            if not self.is_connected():
                return False
            self.unsubscribe_ready.clear()
            self.unsubscribe_ok = False
            try:
                rc, mid = self.client.unsubscribe(topic)
                if rc != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(mqtt.error_string(rc))
                deadline = time.monotonic()+self.config.time_out
                while not self.unsubscribe_ready.is_set():
                    if (not self.is_connected() or self.stop_event.wait(.01)
                            or time.monotonic() >= deadline):
                        raise TimeoutError('UNSUBACK timeout or connection lost')
                self.subscription_ready.clear()
                if self.unsubscribe_ok:
                    self.event('unsubscribe_ack', topic=topic)
                return self.unsubscribe_ok
            except Exception as error:
                self.event('transport_error', phase='unsubscribe', topic=topic,
                           error=f'{type(error).__name__}: {error}')
                return False

    def publish(self, topic, message, retain=True, keep_alive=False, validator=None):
        with self.publish_lock:
            if not self._ensure_connected():
                return False
            userdata = dict(target='publish', topic=topic, connected=True, broker=self.broker)
            self.client.user_data_set(userdata)
            try:
                if validator is not None and not validator():
                    self.event('publish_skipped', topic=topic, reason='message_no_longer_valid')
                    return False
                info = self.client.publish(topic, message, qos=1, retain=retain)
                if getattr(info, 'rc', mqtt.MQTT_ERR_SUCCESS) != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(mqtt.error_string(info.rc))
                self.event('publish_queued', topic=topic, retained=retain, bytes=len(message))
                deadline = time.monotonic()+self.config.time_out
                while not info.is_published():
                    if (not self.is_connected() or self.stop_event.wait(.01)
                            or time.monotonic() >= deadline):
                        raise TimeoutError('PUBACK timeout or connection lost')
                self.event('publish_ack', topic=topic, retained=retain)
                return True
            except Exception as error:
                self.event('transport_error', phase='publish', topic=topic,
                           error=f'{type(error).__name__}: {error}')
                self._disconnect()
                return False
            finally:
                if not keep_alive:
                    self._disconnect()

    def close(self):
        if not self.closed:
            self.closed = True
            self.subscription_ready.clear()
            self._disconnect()
            self.event('connection_closed')

    def _generate_token(self):
        return hashlib.sha256(str(time.time()).encode()).hexdigest()

    def _process_message(self, client, userdata, topic, payload):
        try:
            import cipher
            plaintext = cipher.decrypt(userdata['cipher_key'], payload, self.client_id)
            self.result_queue.put(plaintext)
        except Exception as error:
            self.event('transport_error', phase='decode', error=str(error))
