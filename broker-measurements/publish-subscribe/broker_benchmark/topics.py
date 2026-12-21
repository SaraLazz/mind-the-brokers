"""Generate a larger, isolated topic window with the original TGA implementation."""
import hashlib
from pathlib import Path
from types import ModuleType

_path = Path(__file__).resolve().parents[1] / 'clientb' / 'tga_generator.py'
_tga = ModuleType('_original_benchmark_tga')
# Read the original implementation without generating bytecode in clientb/.
exec(compile(_path.read_bytes(), str(_path), 'exec'), _tga.__dict__)


def broker_seed(seed, broker):
    return int.from_bytes(hashlib.sha256(f'{seed}:{broker}'.encode()).digest()[:8], 'big')


def topic_prefix(namespace):
    return 'mb/' + hashlib.sha256(namespace.encode()).hexdigest()[:32] + '/'


def generate_topics(run_id, broker, count, length=40, levels=4, namespace=None):
    if count < 1 or not 1 <= levels <= length:
        raise ValueError('Positive count and 1 <= levels <= length are required')
    # Feed a full 64-bit numeric seed to the original continuous TGA. Appending
    # an index to a string seed would be ineffective after its 64-bit masking.
    source = _tga.tga(broker_seed(run_id, broker), count=count * 10, length=length)
    result, seen = [], set()
    for body in source:
        topic = _tga.generate_mqtt_topic(body, levels)
        if topic not in seen:
            seen.add(topic)
            result.append(topic_prefix(namespace) + topic.lstrip('/') if namespace else topic)
        if len(result) == count:
            return result
    raise ValueError('TGA topic collisions: increase --topic-length')
