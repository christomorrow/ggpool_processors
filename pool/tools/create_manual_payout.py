"""
Script used for manual payout for any kind of adjustments needed.

Requires a second confirmation with MySQL workbench by setting by setting batch_id to NULL.
"""

import time
import logging
import asyncio
import json
import os
import argparse
import yaml
from aiohttp import ClientSession, ClientResponseError
from typing import List

from pool.util import read_json_file
from pool.store.pool_store import PoolStore
from ..record import FarmerXchRecord

logging.getLogger().setLevel(logging.INFO)

# No payment should be greater than this.
PER_FARMER_XCH_THRESHOLD = 0.001


async def create_payout(amount_xch_per_farmer, payment_label):
    store = PoolStore()
    # Load local static config.
    with open(os.getcwd() + "/config.yaml") as f:
        pool_config: Dict = yaml.safe_load(f)
    await store.connect(pool_config["database_host"], db_name="chia_staging")

    all_farmers = await store.get_farmer_payout_instructions()
    await create_payouts(store, all_farmers, amount_xch_per_farmer, payment_label)


async def create_payouts(store, farmers: List[FarmerXchRecord], amount_xch, payment_label: str):
    assert amount_xch < PER_FARMER_XCH_THRESHOLD  # No payment should be greater than this.
    amount_xch_mojo = amount_xch * (10 ** 12)
    batch_id = time.time_ns()
    payout_data = []
    for farmer in farmers:
        payout_data.append(
            (farmer.launcher_id.hex(), farmer.payout_instructions.hex(), amount_xch_mojo, payment_label, batch_id))

    print("Created %s manual payments of %sXCH for total of %sXCH." %
          (len(farmers), amount_xch, amount_xch * len(farmers)))
    answer = input("Continue? ")
    if answer.lower() in ["y","yes"]:
        await store.insert_manual_payouts(payout_data)
        print("Payment created with batch_id: ", batch_id)
    else:
        print("Cancelled")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Run farmer simulation.')
    parser.add_argument('function', type=str, help='A function to run.')
    parser.add_argument('--xch_amount_per_farmer', type=float, help='XCH amount per farmer.')
    parser.add_argument('--label', type=str, help='Payment label')
    args = parser.parse_args()

    if args.function == 'create_payout':
        asyncio.run(create_payout(args.xch_amount_per_farmer, args.label))
    else:
        raise Exception("Unkown args.")
