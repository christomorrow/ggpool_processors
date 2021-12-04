"""Validates simulation results.

This assumes run_farmer_simulation.py has already added farmer data.

"""

import time
import unittest
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock
import pprint
import asyncio
import os
import yaml
from unittest import mock
import socket
import aiomysql
import inspect

from chia.util.ints import uint64
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.consensus.constants import ConsensusConstants
from chia.util.config import load_config
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.byte_types import hexstr_to_bytes
from chia.util.ints import uint8, uint64, uint32

from pool.node import Node
from pool.store import pool_store
from pool import pool_service
from pool.tools import loki_logger


class SimulationTest(IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
        overrides = blockchain_config[
            "network_overrides"]["constants"][blockchain_config["selected_network"]]
        constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)
        self.failure_tests = {}
        self.service = pool_service.PoolService(blockchain_config, constants)
        self.store = pool_store.PoolStore()
        await self.store.connect(db_name="chia_staging", enable_ssl=False, min_connection=1)

    async def asyncTearDown(self):
        await self.store.close()

    async def test_compute_info(self):
        await asyncio.sleep(5)  # Wait few minutes for loops to run.
        info = await self.store.get_pool_data("GlobalInfo")
        print("GlobalInfo")
        pprint.pprint(info.to_dict())

        info = await self.store.get_pool_data("PoolInfo")
        print("PoolInfo")
        pprint.pprint(info.to_dict())

    async def test_basic_farmer_data(self):
        farmers, _ = await self.store.get_all_farmer_data()
        for farmer in farmers:
            self.assertTrue(farmer.difficulty)
            self.assertTrue(farmer.shares)
            pprint.pprint(farmer.to_json())

    async def test_verify_farmer_data(self):
        rows = await self.query("SELECT * FROM farmers")
        farm20 = rows[0]
        farm7f = rows[1]
        self.equal("num_found_block farm20", farm20["num_found_block"], 2)
        self.equal("num_found_block farm7f", farm7f["num_found_block"], 2)
        self.equal("total_paid_xch farm20", farm20["total_paid_xch"], 3979927672888)
        self.equal("total_paid_xch farm7f", farm7f["total_paid_xch"], 2995981019121)
        self.check_failures()

    async def test_verify_collected_coin(self):
        rows = await self.query("SELECT * FROM collected_coins")
        self.equal("number of coins", len(rows), 4)
        self.equal("coin confirmed", all(r["is_confirmed"] == 1 for r in rows), True)
        self.check_failures()

    async def test_verify_partial(self):
        rows = await self.query("SELECT * FROM partials")
        self.equal("number of partials", len(rows), 30)
        self.equal("coin confirmed", all(r["is_valid"] == 1 for r in rows), True)

    async def query(self, query_str):
        async with self.store.pool(aiomysql.DictCursor) as (connection, cursor):
            await cursor.execute(query_str)
            rows = await cursor.fetchall()
            return rows

    def equal(self, test, a, b):
        test_name = inspect.stack()[1][3]
        result = a == b
        if not result:
            result = f"False {a} != {b}"
            self.failure_tests[test_name] = True
        print(test + ": ", result)

    def check_failures(self):
        test_name = inspect.stack()[1][3]
        assert self.failure_tests.get(test_name) is None, f"{test_name} has failures."


if __name__ == "__main__":
    unittest.main()
