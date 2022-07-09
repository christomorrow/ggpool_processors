"""Run through pool_service loops once.

This assumes run_farmer_simulation.py has already added farmer data.

.\venv\Scripts\python -m tests.pool_service_test PoolServiceOfflineTest.test_is_today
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
import datetime
from dateutil import parser as dateutil_parser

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
from pool.util import datetime_format_iso, datetime_utcnow_iso, datetime_utcnow


class PoolServiceTest(IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
        overrides = blockchain_config[
            "network_overrides"]["constants"][blockchain_config["selected_network"]]
        constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)
        self.service = pool_service.PoolService(blockchain_config, constants)
        self.store = pool_store.PoolStore()
        db_host = self.service.pool_config["database_host"]
        await self.store.connect(db_host, db_name="chia_staging", enable_ssl=False, min_connection=1)

    async def asyncTearDown(self):
        await self.store.close()

    def test_calculate_farmer_netspace(self):
        netspace = uint64(101932371365583)
        netspace_tib = pool_service.byte_to_tebibyte(netspace)
        self.assertEqual(netspace_tib, 92.70695169614828)

    def test_within_24_hour(self):
        a_day_ago = int(time.time()) - (24 * 60 * 60)
        dt = datetime.datetime.utcfromtimestamp(a_day_ago)
        date_iso = datetime_format_iso(dt)
        self.assertFalse(pool_service.within_24_hour(date_iso))
        a_day_ago += 1
        dt = datetime.datetime.utcfromtimestamp(a_day_ago)
        date_iso = datetime_format_iso(dt)
        self.assertTrue(pool_service.within_day(date_iso, 1))

    def test_db_unixtime(self):
        db_from_unixtime = datetime_format_iso("2021-12-25 00:11:15") # 1640391075
        dt = datetime.datetime.utcfromtimestamp(1640391075)
        date_iso = datetime_format_iso(dt)
        self.assertEqual(date_iso, db_from_unixtime)

    def test_within_minute(self):
        a_minute_ago = int(time.time()) - 60
        dt = datetime.datetime.utcfromtimestamp(a_minute_ago)
        date_iso = datetime_format_iso(dt)
        self.assertTrue(pool_service.within_minute(date_iso, 1))
        a_minute_ago -= 1
        dt = datetime.datetime.utcfromtimestamp(a_minute_ago)
        date_iso = datetime_format_iso(dt)
        self.assertFalse(pool_service.within_minute(date_iso, 1))

    def test_is_new_time_bucket(self):
        dt = datetime.datetime.utcfromtimestamp(time.time())
        date_iso = datetime_format_iso(dt)
        self.assertFalse(pool_service.is_new_time_bucket(date_iso, 10))
        minute_ago = int(time.time()) - (10 * 60)
        dt = datetime.datetime.utcfromtimestamp(minute_ago)
        date_iso = datetime_format_iso(dt)
        self.assertTrue(pool_service.is_new_time_bucket(date_iso, 10))



class PoolServiceOfflineTest(unittest.TestCase):

    def test_is_today(self):
        now = datetime_utcnow_iso()

        print("datetime.datetime.now().isoformat", datetime.datetime.now().isoformat())
        print("datetime.datetime.utcnow().isoformat", datetime.datetime.utcnow().isoformat())
        print("datetime_utcnow", datetime_utcnow())
        print("datetime_utcnow_iso", datetime_utcnow_iso())
        print("datetime.datetime.now().isoformat", datetime.datetime.now().isoformat())
        print("dateutil_parser.parse", dateutil_parser.parse(now))
        self.assertTrue(pool_service.is_today(now))

        now = datetime_utcnow()
        then = datetime_utcnow()
        for i in range(86400):
            then += datetime.timedelta(seconds=1)
            
        print(then - now)






if __name__ == "__main__":
    unittest.main()
