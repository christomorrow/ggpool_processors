"""Run through pool_service loops once.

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
from pool.store import mysql_store
from pool import pool_service
from pool.tools import loki_logger


class PoolServiceTest(IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
        overrides = blockchain_config[
            "network_overrides"]["constants"][blockchain_config["selected_network"]]
        constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)
        self.pool_processor = pool_service.PoolService(blockchain_config, constants)
        await self.pool_processor.start()

    async def asyncTearDown(self):
        await self.pool_processor.stop()
        loki_logger.stop_logger()

    async def test_compute_info(self):
        await asyncio.sleep(5)  # Wait few minutes for loops to run.
        pool_data = await self.pool_processor.store.get_all_pool_data()
        print("GlobalInfo")
        pprint.pprint(pool_data.get("GlobalInfo").to_dict())
        print("PoolInfo")
        pprint.pprint(pool_data.get("PoolInfo").to_dict())

        farmer_infos, _ = await self.pool_processor.store.get_farmer_data(0)
        for farmer in farmer_infos:
            pprint.pprint(farmer.to_dict())


class PoolServiceMathTest(unittest.TestCase):

    def test_calculate_farmer_netspace(self):
        netspace = uint64(101932371365583)
        netspace_tib = pool_service.byte_to_tebibyte(netspace)
        self.assertEqual(netspace_tib, 92.70695169614828)


if __name__ == "__main__":
    unittest.main()
