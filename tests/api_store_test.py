import time
import unittest
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock
import pprint
import asyncio
import os
import yaml
from unittest import mock

from server.api_store import ApiStore
from pool.api_protocol import FarmerInfo

TEST_LAUNCHER_ID = "20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173"


class ApiStoreTest(IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.store = ApiStore()
        await self.store.connect(db_name="chia_staging", enable_ssl=False)

    async def asyncTearDown(self):
        await self.store.close()

    async def test_get_farmer_data(self):
        farmer: FarmerInfo = await self.store.get_farmer_data(TEST_LAUNCHER_ID)
        self.assertTrue(farmer.difficulty)
        self.assertTrue(farmer.shares)
        self.assertTrue(farmer.plot_sizes)
        pprint.pprint(farmer.to_json())



if __name__ == "__main__":
    unittest.main()
