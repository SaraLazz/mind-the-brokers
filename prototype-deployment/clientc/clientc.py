import json
import sys
import uuid
import itertools
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mqtt_protocol import WELCOME_INTERVAL
import struct
import threading
from datetime import datetime
import time
import random
from tga_generator import generate_topic
from cipher import *
import string_generator as string_generator
from mqtt import publish_on_broker, subscribe_multitopics_on_broker
from overlay_channels import channel_topic
from overlay_metrics import Recorder
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(process)d - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("TGA")

# Constants
BASE_DIR = "dir"
BROKER_DIR = os.path.join(BASE_DIR, "brokers")
SEEDS_DIR = os.path.join(BASE_DIR, "seeds")
TGA_DIR = os.path.join(BASE_DIR, "tga")

os.makedirs(BASE_DIR, exist_ok=True)
os.makedirs(BROKER_DIR, exist_ok=True)
os.makedirs(SEEDS_DIR, exist_ok=True)
os.makedirs(TGA_DIR, exist_ok=True)

def load_file(filename):
    try:
        with open(filename, 'r') as f:
            lines = [line.strip() for line in f.readlines()]
        return lines
    except Exception as e:
        logger.error(f"Failed to load file {filename}: {e}")
        return []

def map_broker_to_command_channel(brokers_file, command_strings_subset, seed):
    brokers = load_file(brokers_file)
    broker_topic_map = {}
    topic_length, topic_level = generate_topic_parameters(seed)
    for broker in brokers:
        channel_string = random.SystemRandom().choice(command_strings_subset)
        logger.info(f"Mapping broker {broker} to channel_string: {channel_string}")
        half = len(channel_string) // 2
        key_seed = channel_string[:half]
        tga_seed = channel_string[half:]
        topic = channel_topic(seed, broker, channel_string, topic_length, topic_level)
        cipher_key = generate_aes_key_from_seed(key_seed, broker)
        logger.info(f"{broker}:: generated cipher_key: {cipher_key} from key_seed: {key_seed}")
        logger.info(f"{broker}:: generated topic: {topic} from tga_seed: {tga_seed}")

        broker_topic_map[broker] = {
            'cipher_key': cipher_key,
            'topic': topic,
            'channel_string': channel_string,
            'candidate_index': command_strings_subset.index(channel_string)
        }
    return broker_topic_map

def listen_to_clientbs_status(broker, status_string, token, seed, ready, stop, session,
                             status_callback=None, options=None):
    topic_length, topic_level = generate_topic_parameters(seed)
    half = len(status_string) // 2
    topic = channel_topic(seed, broker, status_string, topic_length, topic_level)
    key = generate_aes_key_from_seed(status_string[:half], broker)
    subscribe_multitopics_on_broker(
        broker, [topic], {topic: key}, broker, token, ready, stop, session, status_callback,
        **(options or {}))


def init_publish(broker, topic, cipher_key, result_queue, seed, status_strings_subset,
                 stop=None, session=None, sequence_source=None, status_callback=None, options=None):
    stop = stop or threading.Event()
    session = session or uuid.uuid4().hex
    status_string = uuid.uuid4().hex + uuid.uuid4().hex
    token = hashlib.sha256(seed.encode()).hexdigest()
    ready = threading.Event()
    if (options or {}).get('status_enabled',True):
        listener = threading.Thread(target=listen_to_clientbs_status,
                                    args=(broker, status_string, token, seed, ready, stop, session,
                                          status_callback, options),
                                    daemon=True)
        listener.start()
    else:
        ready.set()  # Publish-only experiment has no response channel to prepare.
    sequence_source = sequence_source if sequence_source is not None else itertools.count(1)
    while not stop.is_set():
        # Bidirectional mode announces only after the response-channel SUBACK.
        if not ready.wait(.2):
            continue
        sequence = next(sequence_source)
        started = time.monotonic()
        data = {
            "token": token, "type": "CMD", "clientb_id": "MASTER",
            "publisher_id": "MASTER", "controller_session": session,
            "sequence": sequence, "issued_at": time.time(),
            "date": datetime.now().astimezone().isoformat(),
            "status_base_string": status_string, "msg": "welcome",
        }
        payload = encrypt(cipher_key, json.dumps(data))
        metrics = (options or {}).get('metrics')
        if metrics:
            metrics.record('application_publish_attempt', broker=broker, topic=topic,
                           message_type='CMD', sequence=sequence, bytes=len(payload))
        success = publish_on_broker(broker, topic, payload, token)
        if metrics:
            metrics.record('application_publish', broker=broker, topic=topic, ok=bool(success),
                           message_type='CMD', sequence=sequence)
        logger.info(f"{broker}: welcome {sequence}, published={success}")
        stop.wait(max(0, (options or {}).get('welcome_interval', WELCOME_INTERVAL)
                      - (time.monotonic()-started)))


def generate_topic_parameters(seed):
    seed_str = str(seed)
    hash_obj = hashlib.md5(seed_str.encode())
    hash_bytes = hash_obj.digest()
    length_value, level_value = struct.unpack('II', hash_bytes[:8])
    topic_length = 10 + (length_value % 91)
    topic_level = 2 + (level_value % 9)
    return topic_length, topic_level

def start_clientc(seed, brokers_file, status_callback=None, topic_count=1000, options=None):
    from mqtt import configure, close_publishers
    options = dict(options or {})
    configure(options)
    command_strings, status_strings = string_generator.generate_and_split_base_strings(seed, topic_count)
    broker_map = map_broker_to_command_channel(brokers_file, command_strings, seed)
    if not broker_map:
        raise ValueError("The broker list is empty")
    stop = threading.Event()
    options['stop_event'] = stop
    session = uuid.uuid4().hex
    sequence_source = itertools.count(1)
    workers = []
    for broker, mapping in broker_map.items():
        worker = threading.Thread(
            target=init_publish,
            args=(broker, mapping['topic'], mapping['cipher_key'], None,
                  seed, status_strings, stop, session, sequence_source, status_callback, options), daemon=True)
        worker.start()
        workers.append(worker)
    with open(os.path.join(TGA_DIR, "brokers_command_topic_mapping.json"), 'w') as file:
        json.dump(broker_map, file, indent=4)
    if options.get('metrics'):
        options['metrics'].record('node_ready', brokers=len(broker_map))
    try:
        while not stop.wait(1):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for worker in workers:
            worker.join(timeout=1)
        close_publishers()
