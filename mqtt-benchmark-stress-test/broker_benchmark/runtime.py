"""Small shared helpers for bounded campaigns and durable local reports."""
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import time
import uuid


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def new_run_id(prefix=''):
    return prefix + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex


class RunTimer:
    def __init__(self):
        self.started_at = utc_now()
        self.started = time.monotonic()

    def snapshot(self):
        return dict(started_at=self.started_at, finished_at=utc_now(),
                    elapsed_seconds=round(time.monotonic()-self.started, 3))


def write_json(path, data):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(data, indent=2), encoding='utf-8')
    temporary.replace(path)


async def bounded_map(items, workers, operation):
    """Refill each slot immediately; keep only `workers` running tasks."""
    iterator = iter(items)
    async def worker():
        for item in iterator:
            await operation(item)
    tasks = [asyncio.create_task(worker()) for _ in range(workers)]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
