import time
import logging
import asyncio
import json
import os
import argparse
from aiohttp import ClientSession, ClientResponseError

from pool.util import read_json_file

logging.getLogger().setLevel(logging.INFO)

URL = "https://us1.ggpool.org"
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


def post_partial():
    with open(os.getcwd() + "/tests/sample_partial_request.json") as f:
        partials = json.load(f)
    data_list = [
        partials[0]["partial"]
    ]
    loop = asyncio.get_event_loop()
    future = asyncio.ensure_future(fetch_async(loop, URL_POST_PARTIAL, data_list))
    loop.run_until_complete(future)
    responses = future.result()
    logging.info('Response:', responses)


def create_win_block():
    sample_coin_path = os.getcwd() + "/tests/sample_coins.json"
    coin_id = None
    with open(sample_coin_path) as fp:
        data = json.load(fp)
        for row in data:
            if not row["available"]:
                row["available"] = True
                coin_id = row["p2_singleton_puzzle_hash"]
    with open(sample_coin_path, "w+") as fp:
        json.dump(data, fp, ensure_ascii=False)
    print("Created coin: ", coin_id)


def assert_coin_distributed():
    pass


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Create database.')
    parser.add_argument('function', type=str, help='A function to run.')
    args = parser.parse_args()

    if args.function == 'post_partial':
        post_partial()
    elif args.function == 'create_win_block':
        create_win_block()
    else:
        raise Exception("Unkown args.")
