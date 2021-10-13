"""Private pool REST service

This class:
  1. Provides tools for our services to pull information, e.g. admin dashboard.
  2. Manage backup node/wallet database.
  3. Run docker image to report pool's private wallet.
"""

import asyncio
import logging
import os
import ssl
import time
import traceback
from typing import Dict, Callable, Optional

import aiohttp
import yaml
from blspy import AugSchemeMPL, G2Element
from aiohttp import web
from chia.protocols.pool_protocol import (
    PoolErrorCode,
    GetFarmerResponse,
    GetPoolInfoResponse,
    PostPartialRequest,
    PostFarmerRequest,
    PutFarmerRequest,
    validate_authentication_token,
    POOL_PROTOCOL_VERSION,
    AuthenticationPayload,
)
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.byte_types import hexstr_to_bytes
from chia.util.hash import std_hash
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.consensus.constants import ConsensusConstants
from chia.util.json_util import obj_to_response
from chia.util.ints import uint8, uint64, uint32
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.config import load_config

from .record import ServerConfigRecord
from .pool import Pool
from .node import Node
from .wallet import Wallet
from .store.abstract import AbstractPoolStore
from .store.mysql_store import MySqlPoolStore
from .util import error_response, allow_cors, RequestMetadata
from .rate_limiter import too_soon, Limit
from .live_test_case import ProcessorSmokeTest
from . import pool


class PoolService(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(PoolService, self).__init__(blockchain_config, constants)

        self.test = LiveTest("PoolService", self.store, self.server_configs)
        self.node = Node(blockchain_config, self.pool_config, constants, self.store)
        self.wallet = Wallet(blockchain_config, self.pool_config, self.smoke_test)

    async def start(self):
        await super().start()
        await self.test.start()
        await self.node.start()
        await self.wallet.start()

    async def stop(self):
        await self.node.stop()
        await self.wallet.stop()
        await self.test.stop()
        await super().stop()


def main():
    try:
        asyncio.run(pool.start_pool_processor(PoolService))
    except KeyboardInterrupt:
        asyncio.run(pool.stop())


if __name__ == "__main__":
    main()

    #coin_records: List[CoinRecord] = await self.node.rpc_client.get_coin_records_by_puzzle_hash(
    #    self.default_target_puzzle_hash,
    #    include_spent_coins=False,
    #    start_height=self.scan_start_height,
    #)
    #if len(coin_records) == 0:
    #    logging.debug("No funds to distribute.")
    #    await asyncio.sleep(120)
    #    continue
