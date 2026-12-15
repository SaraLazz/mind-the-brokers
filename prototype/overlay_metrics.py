"""Buffered observational events; no participant reads another one's measurements."""
from collections import Counter, defaultdict
import json
from pathlib import Path
import threading
import time


class Recorder:
    def __init__(self, path=None, identity=None):
        self.started = time.monotonic()
        self.identity = identity
        self.lock = threading.RLock()
        self.counts = Counter()
        self.by_broker = defaultdict(Counter)
        self.topics = set()
        self.publishers = set()
        self.rejected_publishers = set()
        self.stream = None
        self.last_flush = self.started
        if path:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            self.stream = Path(path).open('w', buffering=65536)

    def record(self, kind, **data):
        with self.lock:
            self.counts[kind] += 1
            broker = data.get('broker')
            if broker:
                self.by_broker[broker][kind] += 1
            if kind == 'topic_attempt':
                self.topics.add((broker, data['topic']))
            publisher = data.get('publisher_id')
            if publisher and kind in ('candidate_seen', 'publisher_rejected', 'welcome_accepted'):
                self.publishers.add((broker, publisher))
                if kind == 'publisher_rejected':
                    self.rejected_publishers.add((broker, publisher))
            if self.stream:
                event = dict(at=time.time(), elapsed=round(time.monotonic()-self.started, 6),
                             node=self.identity, kind=kind, **data)
                self.stream.write(json.dumps(event, separators=(',', ':')) + '\n')
                if time.monotonic()-self.last_flush >= 1:
                    self.stream.flush()
                    self.last_flush = time.monotonic()

    def snapshot(self):
        with self.lock:
            if self.stream:
                self.stream.flush()
            return dict(counts=dict(self.counts),
                        active_mqtt_connections=max(0, self.counts['connection_success']-self.counts['connection_end']),
                        by_broker={k: dict(v) for k, v in self.by_broker.items()},
                        distinct_topics=len(self.topics), observed_publishers=len(self.publishers),
                        distinct_rejected_publishers=len(self.rejected_publishers))

    def close(self):
        with self.lock:
            if self.stream:
                self.stream.close()
                self.stream = None
