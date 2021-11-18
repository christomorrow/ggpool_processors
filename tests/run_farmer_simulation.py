"""
1. Wipe database:
<TODO>

2. Run pool processors in sim mode.
pool.sh launcher start --mode=sim

3. Run in the following order:
pool.sh test tests.run_farmer_simulation post_farmer
pool.sh test tests.run_farmer_simulation post_partial
pool.sh test tests.run_farmer_simulation create_win_block
pool.sh test tests.run_farmer_simulation assert_coin_distributed

4. Test pool statistics:
pool.sh test tests.pool_service_test
"""

import time
import logging
import asyncio
import json
import os
import argparse
from aiohttp import ClientSession, ClientResponseError

from pool.util import read_json_file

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
    with open(os.getcwd() + "/tests/data/test_partials.json") as f:
        partials = json.load(f)
    data_list = [
        partials[0]["partial"]
    ]
    loop = asyncio.get_event_loop()
    future = asyncio.ensure_future(fetch_async(loop, URL_POST_PARTIAL, data_list))
    loop.run_until_complete(future)
    responses = future.result()
    logging.info('Response:', responses)


def post_partial(iteration):
    with open(os.getcwd() + "/tests/data/test_partials.json") as f:
        partials = json.load(f)
    data_list = [
        partials[0]["partial"]
    ]
    loop = asyncio.get_event_loop()
    future = asyncio.ensure_future(fetch_async(loop, URL_POST_PARTIAL, data_list))
    loop.run_until_complete(future)
    responses = future.result()
    logging.info('Response: %s', responses)


def create_win_block(iteration):
    sample_coin_path = os.getcwd() + "/tests/data/test_coins.json"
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
            json.dump(data, fp, ensure_ascii=False)
        logging.info("Note: there should be coin available in pool's wallet to distribute.")
        logging.info('Created coin %s/%s: %s', used_coin_count, len(data), coin_id)
    else:
        logging.info("No coin available.")


def assert_coin_distributed():
    pass


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Run farmer simulation.')
    parser.add_argument('function', type=str, help='A function to run.')
    parser.add_argument('iteration', type=int, help='Number of iterations.')
    args = parser.parse_args()

    if args.function == 'post_farmer':
        post_farmer(args.iteration)
    elif args.function == 'post_partial':
        post_partial(args.iteration)
    elif args.function == 'create_win_block':
        create_win_block(args.iteration)
    else:
        raise Exception("Unkown args.")
