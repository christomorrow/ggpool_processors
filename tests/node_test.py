import time
import unittest
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock
import pprint
import asyncio
import os
import yaml
from unittest import mock

from chia.util.ints import uint64
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.consensus.constants import ConsensusConstants
from chia.util.config import load_config
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.byte_types import hexstr_to_bytes

from pool.node import Node
from pool.store import mysql_store
from pool.store.mysql_store import MySqlPoolStore

test_launcher_id = "20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173"
test_target_node_ip = "172.26.0.103"


class NodeTest(IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.loop = asyncio.get_event_loop()
        self.loop.run_until_complete(self.setUpAsync())

    async def setUpAsync(self):
        self.store = MySqlPoolStore(db_name=mysql_store.DATABASE)
        await self.store.connect(self.loop)
        with open(os.getcwd() + "/config.yaml") as f:
            pool_config: Dict = yaml.safe_load(f)
        with open(os.getcwd() + "/test_config.yaml") as f:
            test_pool_config: Dict = yaml.safe_load(f)
        pool_config.update(test_pool_config)

        blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
        overrides = blockchain_config["network_overrides"]["constants"][blockchain_config["selected_network"]]
        constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)

        self.node = Node(blockchain_config, pool_config, constants, self.store, test_target_node_ip, args=None)
        await self.node.start()

    async def asyncTearDown(self):
        await self.node.stop()
        await self.store.close()

    async def test_remote_connect(self):
        """Tests connecting to node on different machine."""
        start_time = time.time()
        blockchain_state = await self.node.rpc_client.get_blockchain_state()
        end_time = time.time() - start_time
        print("End: ", end_time)
        pprint.pprint(blockchain_state)
        singleton_state_tuple = await self.node.get_and_validate_singleton_state(
            hexstr_to_bytes(test_launcher_id))
        assert singleton_state_tuple is not None


if __name__ == "__main__":
    unittest.main()
