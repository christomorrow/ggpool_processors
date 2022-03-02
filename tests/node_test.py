import time
import unittest
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock
from typing import Dict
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

from pool.node import Node
from pool.store.pool_store import PoolStore

test_launcher_id = "20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173"


class NodeTest(IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.loop = asyncio.get_event_loop()
        self.loop.run_until_complete(self.setUpAsync())

    async def setUpAsync(self):
        self.store = PoolStore()
        await self.store.connect(self.loop, db_name="chia_staging")
        self.hostname = socket.gethostname()

        with open(os.getcwd() + "/config.yaml") as f:
            self.pool_config: Dict = yaml.safe_load(f)

        configs, _ = await self.store.get_pool_configs()
        self.pool_config.update(configs)
        blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
        overrides = blockchain_config[
            "network_overrides"]["constants"][blockchain_config["selected_network"]]
        constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)

        self.node = Node(blockchain_config, self.pool_config, constants, self.store, args=None)
        await self.node.start()
        await asyncio.sleep(3)

    async def asyncTearDown(self):
        await self.node.stop()
        await self.store.close()

    async def test_blockchain_state(self):
        """Tests connecting to node on different machine."""
        with self.node.rpc_pool as rpc:
            blockchain_state = rpc.blockchain_state
        pprint.pprint(blockchain_state)

    async def test_get_and_validate_singleton_state(self):
        """Tests connecting to node on different machine."""
        start_time = time.time()
        singleton_state_tuple = await self.node.get_and_validate_singleton_state(
            hexstr_to_bytes(test_launcher_id))
        assert singleton_state_tuple is not None
        end_time = time.time() - start_time
        print("End: ", end_time)


if __name__ == "__main__":
    unittest.main(argv=['first-arg-is-ignored'])
