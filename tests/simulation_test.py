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

    @classmethod
    def setUpClass(cls):
        cls.store = pool_store.PoolStore()

    async def asyncSetUp(self):
        blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
        overrides = blockchain_config[
            "network_overrides"]["constants"][blockchain_config["selected_network"]]
        constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)
        self.service = pool_service.PoolService(blockchain_config, constants)

        await self.store.connect(db_name="chia_staging", enable_ssl=False)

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
            self.assertTrue(farmer.plot_sizes)
            pprint.pprint(farmer.to_json())


if __name__ == "__main__":
    unittest.main()
