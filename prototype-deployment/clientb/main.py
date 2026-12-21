import argparse

from seed_harvesting import generate_dynamic_seed
from clientb import *

BASE_DIR = "dir"
os.makedirs(BASE_DIR, exist_ok=True)
os.makedirs("dir/seeds/", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(process)d - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("main")

def load_file(filename, clientb_id=None):
    try:
        with open(filename, 'r') as f:
            return [line.strip() for line in f.readlines()]
    except FileNotFoundError as e:
        logger.error(f"{log_context(clientb_id)} File not found: {filename}. Error: {e}")
        return []


def init_clientb(instance_number, relay_probability=0.5, fixed_seed=None):
    clientb_id = instance_number
    logger.info(f"Starting clientb instance: {clientb_id}")
    while True:
        seed = fixed_seed or generate_dynamic_seed()
        if seed:
            break
        else:
            wait_time = random.randint(5, 30) # to be set in config file
            logger.info(f"Waiting for seed... Retrying in {wait_time} seconds.")
            time.sleep(wait_time)
    logger.info(f"seed: {seed}")
    seed_file = f"dir/seeds/{clientb_id}___{seed}.txt"
    with open(seed_file, 'w') as f:
        f.write(seed + '\n')
    brokers_file = os.path.join(BASE_DIR, "public_mqtt_brokers.txt")
    base_brokers_set = load_file(brokers_file)
    start_clientb(clientb_id, base_brokers_set, seed, relay_probability)


def start_clientb(clientb_id, base_brokers_set, seed, relay_probability=0.5):
    tga_clientb = clientb(clientb_id, seed, relay_probability)
    try:
        tga_clientb.start(base_brokers_set)
    except KeyboardInterrupt:
        tga_clientb.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="MQTT clientb Script")
    parser.add_argument("--instance", type=int, help="Instance number of the script", required=True)
    parser.add_argument("--relay-probability", type=float, default=0.5,
                        help="Independent relay probability, between 0 and 1 (default: 0.5)")
    parser.add_argument("--seed", help="Shared fixed seed; otherwise harvest from CoinGecko")
    args = parser.parse_args()
    if not 0 <= args.relay_probability <= 1:
        parser.error("--relay-probability must be between 0 and 1")
    instance_number = args.instance
    logger.info(f"Running instance number: {instance_number}")
    init_clientb(instance_number, args.relay_probability, args.seed)
