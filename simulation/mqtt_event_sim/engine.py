"""A deterministic virtual clock with cancellation and bounded execution."""
from dataclasses import dataclass, field
import heapq
import itertools
import math
import os
from typing import Callable


@dataclass(slots=True)
class EventGroup:
    """Cancel all pending deliveries/checks of a confirmed terminal leaf."""
    cancelled: bool = False

    def cancel(self):
        self.cancelled = True


@dataclass(slots=True)
class Event:
    at: float
    sequence: int
    callback: Callable = field(repr=False)
    args: tuple = field(default=(), repr=False)
    cancelled: bool = False
    owner: object = field(default=None, repr=False)
    queued: bool = field(default=True, repr=False)
    group: object = field(default=None, repr=False)

    def cancel(self):
        if not self.cancelled:
            self.cancelled = True
            if self.owner is not None and self.queued:
                self.owner.cancelled_pending += 1


class EventLoop:
    def __init__(self):
        self.now = 0.0
        self.queue = []
        self._ids = itertools.count()
        self.executed = 0
        self.current_sequence = -1
        self.stop_requested = False
        self.stop_reason = None
        self.cancelled_pending = 0

    def reserve_sequence(self):
        """Reserve FIFO order now for an event that may be queued later."""
        return next(self._ids)

    def reserve_sequences(self, count):
        if not isinstance(count, int) or count < 0:
            raise ValueError("count must be a nonnegative integer")
        for _ in range(count):
            next(self._ids)

    def at(self, when, callback, *args, _sequence=None, _group=None):
        if not math.isfinite(when) or when < self.now:
            raise ValueError("An event must have a finite time >= the current clock")
        # A deferred timer retains the order of its latest logical renewal,
        # even when its heap insertion is postponed until an earlier wake-up.
        sequence = next(self._ids) if _sequence is None else _sequence
        event = Event(float(when), sequence, callback, args, owner=self, group=_group)
        heapq.heappush(self.queue, (event.at, event.sequence, event))
        return event

    def after(self, delay, callback, *args, _group=None):
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("A delay must be finite and nonnegative")
        when = self.now + delay
        if not math.isfinite(when):
            raise ValueError("An event must have a finite time >= the current clock")
        event = Event(when, next(self._ids), callback, args, owner=self, group=_group)
        heapq.heappush(self.queue, (when, event.sequence, event))
        return event

    def stop(self, reason="requested"):
        self.stop_requested = True
        self.stop_reason = reason

    def run(self, until, max_events=5_000_000):
        if not math.isfinite(until) or until < self.now or max_events < 1:
            raise ValueError("Invalid execution limits")
        pop = heapq.heappop
        queue = self.queue
        while self.queue and not self.stop_requested:
            if self.cancelled_pending >= 10000 and self.cancelled_pending * 2 > len(self.queue):
                self.queue = [item for item in self.queue if not item[2].cancelled]
                heapq.heapify(self.queue)
                queue = self.queue
                self.cancelled_pending = 0
                if not self.queue:
                    break
            when, _, event = queue[0]
            if when > until:
                self.now = float(until)
                self.stop_reason = "time_limit"
                break
            if self.executed >= max_events:
                self.stop_reason = "event_limit"
                break
            pop(queue)
            event.queued = False
            if event.cancelled:
                self.cancelled_pending -= 1
                continue
            if event.group is not None and event.group.cancelled:
                continue
            self.now = when
            self.current_sequence = event.sequence
            self.executed += 1
            event.callback(*event.args)
        if not self.stop_reason:
            self.stop_reason = "empty_queue"
        return self.stop_reason


PythonEventLoop = EventLoop
BACKEND = "python"
plan_deliveries = None
if os.environ.get("MQTT_SIM_PYTHON_ENGINE") != "1":
    try:
        from ._native_engine import EventLoop as _NativeEventLoop, _plan_deliveries as plan_deliveries
    except ImportError:
        pass
    else:
        class EventLoop(_NativeEventLoop):
            """Native queue with a Python instance dictionary for instrumentation."""
        BACKEND = "native"


def source_fingerprints():
    """Include the native source and active binary in experiment provenance."""
    import hashlib
    from pathlib import Path
    package = Path(__file__).parent
    paths = [*package.glob("*.py"), *package.glob("*.cpp")]
    if BACKEND == "native":
        from . import _native_engine
        paths.append(Path(_native_engine.__file__))
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(set(paths))}
