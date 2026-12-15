import argparse
import random
import logging
import os
from clientc import start_clientc
from seed_harvesting import generate_dynamic_seed
import time

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(process)d - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("main")

BASE_DIR = "dir"
SEEDS_DIR = os.path.join(BASE_DIR, "seeds")
os.makedirs(BASE_DIR, exist_ok=True)

def init_clientc(fixed_seed=None):
    while True:
        seed = fixed_seed or generate_dynamic_seed()
        if seed:
            break
        time.sleep(random.randint(5, 30))
    seed_file = os.path.join(SEEDS_DIR, f"MASTER___{seed}.txt")
    with open(seed_file, 'w') as f:
        f.write(seed + '\n')
    logger.info(f"seed: {seed}")
    base_brokers_set = os.path.join(BASE_DIR, "public_mqtt_brokers.txt")
    logger.info(f"Starting new clientc with seed: {seed}")
    start_clientc(seed, base_brokers_set)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="MQTT coordinator")
    parser.add_argument("--seed", help="Shared fixed seed; otherwise harvest from CoinGecko")
    args = parser.parse_args()
    init_clientc(args.seed)
