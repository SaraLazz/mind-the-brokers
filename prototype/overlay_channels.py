"""Common topic derivation for independently running overlay participants."""
from functools import lru_cache
import hashlib
import ipaddress
import json
import struct
import time
from pathlib import Path
from types import ModuleType

_source = Path(__file__).parent / 'clientb' / 'tga_generator.py'
_tga = ModuleType('_overlay_original_tga')
exec(compile(_source.read_bytes(), str(_source), 'exec'), _tga.__dict__)


def seed_integer(seed):
    # Hash the complete input before the original generator's 64-bit mask.
    return int.from_bytes(hashlib.sha256(str(seed).encode()).digest()[:8], 'big')


def read_known_topic_indices(path, seed, brokers, count):
    """Load a fixed experiment fixture, never live publisher/routing state."""
    try:
        data = json.loads(Path(path).read_text())
    except FileNotFoundError:
        return None  # All independent publisher choices must be available first.
    if (data.get('schema') != 'known-topics-v1' or data.get('topic_count') != count
            or data.get('seed_token') != hashlib.sha256(seed.encode()).hexdigest()):
        raise ValueError('Known-topic manifest belongs to a different experiment/window')
    mapping = data.get('candidate_indices', {})
    result = {}
    for broker in brokers:
        indices = mapping.get(broker)
        if (not isinstance(indices, list)
                or not all(type(i) is int and 0 <= i < count for i in indices)
                or indices != sorted(set(indices))):
            raise ValueError(f'Invalid or unordered known-topic indices for {broker}')
        result[broker] = indices
    return result


@lru_cache(maxsize=4096)
def channel_topic(seed, broker, channel, length, levels):
    try:
        address = str(ipaddress.ip_address(broker))
    except ValueError:
        address = broker.lower()
    material = json.dumps(['overlay-v2', seed, address, 1883, channel], separators=(',', ':'))
    numeric = seed_integer(material)
    body = next(_tga.tga(numeric, count=1, length=length))
    prefix = ('/ov2/' + hashlib.sha256(seed.encode()).hexdigest()[:32]
              + '/' + hashlib.sha256((address+':1883').encode()).hexdigest()[:16])
    return prefix + _tga.generate_mqtt_topic(body, levels)


def validate_candidate_window(seed, brokers, count):
    """Reject a campaign seed if its actual TGA window contains duplicates."""
    module = ModuleType('_overlay_strings')
    source = Path(__file__).parent / 'clientb' / 'string_generator.py'
    exec(compile(source.read_bytes(), str(source), 'exec'), module.__dict__)
    module.logger.disabled = True
    commands, _ = module.generate_and_split_base_strings(seed, count)
    length_value, level_value = struct.unpack('II', hashlib.md5(seed.encode()).digest()[:8])
    length, levels = 10+length_value % 91, 2+level_value % 9
    started = time.monotonic()
    for broker in brokers:
        topics = {channel_topic(seed, broker, command, length, levels) for command in commands}
        if len(topics) != count:
            return dict(unique=False, broker=broker)
    return dict(unique=True, brokers_checked=len(brokers), candidates_per_broker=count,
                seconds=round(time.monotonic()-started, 3), topic_body_length=length, topic_body_levels=levels)
