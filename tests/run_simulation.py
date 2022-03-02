"""
1. Wipe database:
pool.sh test tests.run_simulation clear_test_data

2. Run pool processors in sim mode.
pool.sh launcher start --mode=sim

3. Run in the following order:
pool.sh test tests.run_simulation post_farmer --iteration=1
pool.sh test tests.run_simulation post_partial --iteration=1
pool.sh test tests.run_simulation create_win_block
pool.sh test tests.run_simulation assert_coin_distributed

Or run #3 automatically:
pool.sh test tests.run_simulation auto_generate_test_data

4. Test pool statistics:
pool.sh test tests.pool_service_test
"""

import time
import logging
import asyncio
import json
import os
import argparse
import yaml
from typing import Dict
from aiohttp import ClientSession, ClientResponseError

from pool.util import read_json_file
from pool.store.pool_store import PoolStore

logging.getLogger().setLevel(logging.INFO)

URL = "https://staging.ggpool.org"
URL_POST_PARTIAL = URL + "/partial"


async def post_request(session, url, data):
    try:
        async with session.post(url, data=json.dumps(data)) as response:
            resp = await response.read()
    except ClientResponseError as e:
        logging.warning(e.code)
    except asyncio.TimeoutError:
        logging.warning("Timeout")
    except Exception as e:
        logging.warning(e)
    else:
        return resp
    return


async def fetch_async(loop, url, data_list):
    tasks = []
    async with ClientSession() as session:
        for data in data_list:
            task = asyncio.ensure_future(post_request(session, url, data))
            tasks.append(task)
        # await response outside the for loop
        responses = await asyncio.gather(*tasks)
    return responses


def post_farmer(iteration):
    # TODO: Implement this.
    pass


def post_partial(launch_id, iteration):
    sample_path = os.getcwd() + "/tests/data/test_partials_%s.json" % launch_id
    selected_challenges = []
    data_list = []
    used_partial_count = 0
    with open(sample_path) as fp:
        data = json.load(fp)
        total_partial = len(data)
        for row in data:
            used_partial_count += 1
            if row["available"] == "":
                row["available"] = "available"
                data_list.append(row["partial"])
                if len(data_list) == iteration:
                    break
    if data_list:
        with open(sample_path, "w+") as fp:
            json.dump(data, fp, ensure_ascii=False, indent=2, sort_keys=True)
    loop = asyncio.get_event_loop()
    future = asyncio.ensure_future(fetch_async(loop, URL_POST_PARTIAL, data_list))
    loop.run_until_complete(future)
    responses = future.result()
    logging.info("Response: %s", responses)
    logging.info("Sent %s partials. %s/%s used.", len(data_list), used_partial_count, total_partial)


def create_win_block(launch_id):
    sample_coin_path = os.getcwd() + "/tests/data/test_coins_%s.json" % launch_id
    coin_id = None
    used_coin_count = 0
    with open(sample_coin_path) as fp:
        data = json.load(fp)
        for row in data:
            used_coin_count += 1
            if row["available"] == "":
                row["available"] = "available"
                coin_id = row["spend_bundle"]["coin_solutions"][0]["coin"]["parent_coin_info"]
                break
    if coin_id:
        with open(sample_coin_path, "w+") as fp:
            json.dump(data, fp, ensure_ascii=False, indent=2, sort_keys=True)
        logging.info("Note: there should be coin available in pool's wallet to distribute.")
        logging.info('Created 1 coin. %s/%s used.', used_coin_count, len(data))
    else:
        logging.info("No coin available.")


async def clear_test_data():
    store = PoolStore()
    # Load local static config.
    with open(os.getcwd() + "/config.yaml") as f:
        pool_config: Dict = yaml.safe_load(f)

    await store.connect(pool_config["database_host"], db_name="chia_staging")
    async with store.pool() as (connection, cursor):
        await cursor.execute("DELETE FROM partials")
        await cursor.execute("DELETE FROM pool_fee_payouts")
        await cursor.execute("DELETE FROM payouts")
        await cursor.execute("UPDATE farmers SET points=0, xch=0, "
                             "block_reward='{}', found_block='{}', statistics=NULL, num_found_block=0, total_paid_xch=0")
        await cursor.execute("DELETE FROM collected_coins")
        await cursor.execute("UPDATE pool_data SET value=0 WHERE name IN ('block_farmed_day', "
                             "'block_farmed_day', 'farmer_online', 'pool_point')")
        await cursor.execute("UPDATE pool_data SET value='{}' WHERE name='StatisticTimestamps'")
        await cursor.execute("UPDATE pool_data SET value='{}' WHERE name IN ('GlobalInfo', "
                             "'Leaderboard', 'Netspace', 'PoolInfo', 'TotalFarmedBlock')")
        await connection.commit()
    await store.close()

    _reset_json_data("/tests/data/test_coins_7f96.json")
    _reset_json_data("/tests/data/test_partials_7f96.json")
    _reset_json_data("/tests/data/test_coins_2070.json")
    _reset_json_data("/tests/data/test_partials_2070.json")


def auto_generate_test_data():
    for j in range(10):
        post_partial("2070", 1)
        post_partial("7f96", 1)
        time.sleep(5)
    create_win_block("2070")
    print("Waiting 5 minutes to generate the next win block...")  # Allow time for difficulty update.
    time.sleep(120)  # Wait for new peak.
    create_win_block("7f96")
    # 15 seconds + 50 seconds from below = enough time for pool_service to update found_block.
    time.sleep(15)
    for j in range(10):
        post_partial("2070", 1)
        time.sleep(5)
    create_win_block("2070")
    time.sleep(10)


def _reset_json_data(json_filepath):
    json_path = os.getcwd() + json_filepath
    with open(json_path) as fp:
        data = json.load(fp)
        for row in data:
            row["available"] = ""
    with open(json_path, "w+") as fp:
        json.dump(data, fp, ensure_ascii=False, indent=2, sort_keys=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Run farmer simulation.')
    parser.add_argument('function', type=str, help='A function to run.')
    parser.add_argument('--iteration', type=int, help='Number of iterations.')
    args = parser.parse_args()

    if args.function == 'post_farmer':
        post_farmer(args.iteration)
    elif args.function == 'post_partial':
        post_partial("2070", args.iteration)
    elif args.function == 'create_win_block':
        create_win_block("2070")
    elif args.function == 'clear_test_data':
        asyncio.run(clear_test_data())
    elif args.function == 'auto_generate_test_data':
        auto_generate_test_data()
    else:
        raise Exception("Unkown args.")
