"""Paho MQTT 3.1.1 driven by asyncio's external socket loop (no loop_start)."""
import asyncio
from collections import defaultdict
import contextlib
import threading

import paho.mqtt.client as mqtt


class MQTTError(Exception):
    pass


class ConnectionPool:
    """Bound blocking opens without charging local queue time to the broker."""
    def __init__(self, workers):
        self.slots = asyncio.Semaphore(workers)

    async def run(self, function, timeout):
        await self.slots.acquire()
        task = asyncio.create_task(asyncio.to_thread(function))
        def completed(future):
            self.slots.release()
            if not future.cancelled():
                future.exception()
        task.add_done_callback(completed)
        # A timed-out TCP/DNS worker retains its slot until it really exits.
        await asyncio.wait_for(asyncio.shield(task), timeout)


class AsyncMQTT:
    def __init__(self, host, port, client_id, timeout=10, username=None, password=None):
        self.host, self.port, self.timeout = host, port, timeout
        self.client_id = client_id
        self.loop = asyncio.get_running_loop()
        self.loop_thread = threading.get_ident()
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                                  clean_session=True, protocol=mqtt.MQTTv311,
                                  reconnect_on_failure=False)
        self.client.connect_timeout = timeout
        if username is not None:
            self.client.username_pw_set(username, password)
        self.connected = self.loop.create_future()
        self.disconnected = self.loop.create_future()
        self.pending = {name: {} for name in ('subscribe', 'unsubscribe', 'publish')}
        self.waiters = defaultdict(list)
        self.message_handler = None
        self.fd = None
        self.misc = None
        self.closing = False
        self.connection_pool = None
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_subscribe = lambda c, u, mid, codes, p: self._ack('subscribe', mid, codes)
        self.client.on_unsubscribe = lambda c, u, mid, codes, p: self._ack('unsubscribe', mid, codes)
        self.client.on_publish = lambda c, u, mid, reason, p: self._ack('publish', mid, [reason])
        self.client.on_message = self._on_message
        self.client.on_socket_close = self._socket_close
        self.client.on_socket_register_write = lambda c, u, sock: self._io_callback(
            self._watch_writer, sock.fileno(), True)
        self.client.on_socket_unregister_write = lambda c, u, sock: self._io_callback(
            self._watch_writer, sock.fileno(), False)

    def _io_callback(self, callback, *args):
        if threading.get_ident() == self.loop_thread:
            callback(*args)
        elif not self.loop.is_closed():
            self.loop.call_soon_threadsafe(callback, *args)

    def _watch_writer(self, fd, enabled):
        if fd != self.fd or fd < 0:
            return
        if enabled:
            self.loop.add_writer(fd, self.client.loop_write)
        else:
            self.loop.remove_writer(fd)

    def _remove_socket(self, fd):
        if fd is not None and fd == self.fd:
            self.loop.remove_reader(fd)
            self.loop.remove_writer(fd)
            self.fd = None

    def _socket_close(self, client, userdata, sock):
        fd = sock.fileno()
        # Paho calls this BEFORE closing the socket. Unregister synchronously
        # on the loop thread so queued writer callbacks never touch a closed FD.
        self._io_callback(self._remove_socket, fd)

    def _on_connect(self, client, userdata, flags, reason, properties):
        if self.connected.done():
            return
        if reason.is_failure:
            self.connected.set_exception(MQTTError(f'CONNACK rejected: {reason}'))
        else:
            self.connected.set_result(True)

    def _on_disconnect(self, client, userdata, flags, reason, properties):
        if not self.disconnected.done():
            self.disconnected.set_result(str(reason))
        if not self.closing:
            error = MQTTError(f'Connection lost: {reason}')
            for future in [self.connected] + [f for group in self.pending.values() for f in group.values()]:
                if not future.done():
                    future.set_exception(error)
            for group in self.waiters.values():
                for _, _, future in group:
                    if not future.done():
                        future.set_exception(error)

    def _ack(self, group, mid, codes):
        future = self.pending[group].get(mid)
        if future is not None and not future.done():
            if any(code.is_failure for code in codes):
                future.set_exception(MQTTError(f'{group.upper()} rejected: {codes}'))
            else:
                future.set_result(codes)

    def _on_message(self, client, userdata, message):
        for payload, retained, future in list(self.waiters.get(message.topic, [])):
            if (not future.done() and (payload is None or message.payload == payload)
                    and (retained is None or message.retain == retained)):
                future.set_result(message)
        if self.message_handler is not None:
            self.message_handler(message)

    async def _misc_loop(self):
        while not self.closing:
            await asyncio.sleep(1)
            if self.client.loop_misc() != mqtt.MQTT_ERR_SUCCESS:
                return

    async def connect(self):
        def open_socket():
            self.client.connect(self.host, self.port, keepalive=30)
            if self.closing:  # A timed-out DNS/TCP worker may finish later.
                self.client.disconnect()
        if self.connection_pool is None:
            await asyncio.wait_for(asyncio.to_thread(open_socket), self.timeout)
        else:
            await self.connection_pool.run(open_socket, self.timeout)
        sock = self.client.socket()
        if sock is None:
            raise MQTTError('TCP connection did not create a socket')
        self.fd = sock.fileno()
        self.loop.add_reader(self.fd, self.client.loop_read)
        if self.client.want_write():
            self._watch_writer(self.fd, True)
        self.misc = asyncio.create_task(self._misc_loop())
        await asyncio.wait_for(self.connected, self.timeout)

    async def _wait_ack(self, group, mid):
        future = self.loop.create_future()
        self.pending[group][mid] = future
        try:
            return await asyncio.wait_for(future, self.timeout)
        finally:
            self.pending[group].pop(mid, None)

    async def subscribe(self, topics):
        rc, mid = self.client.subscribe([(topic, 1) for topic in topics])
        if rc != mqtt.MQTT_ERR_SUCCESS:
            raise MQTTError(f'SUBSCRIBE failed: {mqtt.error_string(rc)}')
        codes = await self._wait_ack('subscribe', mid)
        if len(codes) != len(topics):
            raise MQTTError('SUBACK topic count mismatch')
        return [str(code) for code in codes]

    async def unsubscribe(self, topic):
        rc, mid = self.client.unsubscribe(topic)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            raise MQTTError(f'UNSUBSCRIBE failed: {mqtt.error_string(rc)}')
        codes = await self._wait_ack('unsubscribe', mid)
        return [str(code) for code in codes]

    async def publish(self, topic, payload, retain=False):
        info = self.client.publish(topic, payload, qos=1, retain=retain)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise MQTTError(f'PUBLISH failed: {mqtt.error_string(info.rc)}')
        await self._wait_ack('publish', info.mid)

    def expect(self, topic, payload=None, retained=None):
        future = self.loop.create_future()
        entry = (payload, retained, future)
        self.waiters[topic].append(entry)
        def remove(_):
            if not future.cancelled():
                future.exception()  # Also consume failures if a preceding operation failed.
            group = self.waiters.get(topic, [])
            if entry in group:
                group.remove(entry)
            if not group:
                self.waiters.pop(topic, None)
        future.add_done_callback(remove)
        return future

    async def close(self):
        if self.closing:
            return
        self.closing = True
        self.client.disconnect()
        if self.fd is not None:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(self.disconnected), min(self.timeout, 1))
            self._remove_socket(self.fd)
        sock = self.client.socket()
        if sock is not None:
            sock.close()
        if self.misc is not None:
            self.misc.cancel()
            await asyncio.gather(self.misc, return_exceptions=True)
        for future in [self.connected] + [f for group in self.pending.values() for f in group.values()]:
            if not future.done():
                future.cancel()
        for group in list(self.waiters.values()):
            for _, _, future in group:
                if not future.done():
                    future.cancel()

    @property
    def is_closed(self):
        sock = self.client.socket()
        return self.closing and self.fd is None and (sock is None or sock.fileno() < 0)
