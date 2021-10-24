"""Class for interacting with wallet client.

This assumes wallet is running.
"""

import asyncio
import logging
import pathlib
import time
import traceback
from asyncio import Task
from math import floor
from typing import Dict, Optional, Set, List, Tuple, Callable

from blspy import AugSchemeMPL, G1Element
from chia.consensus.block_rewards import calculate_pool_reward
from chia.pools.pool_wallet_info import PoolState, PoolSingletonState
from chia.protocols.pool_protocol import (
    PoolErrorCode,
    PostPartialRequest,
    POOL_PROTOCOL_VERSION,
)
from chia.rpc.wallet_rpc_client import WalletRpcClient
from chia.types.blockchain_format.coin import Coin
from chia.types.coin_record import CoinRecord
from chia.types.coin_spend import CoinSpend
from chia.util.bech32m import decode_puzzle_hash
from chia.consensus.constants import ConsensusConstants
from chia.util.ints import uint8, uint16, uint32, uint64
from chia.util.byte_types import hexstr_to_bytes
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.rpc.full_node_rpc_client import FullNodeRpcClient
from chia.full_node.signage_point import SignagePoint
from chia.types.end_of_slot_bundle import EndOfSubSlotBundle
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.lru_cache import LRUCache
from chia.util.chia_logging import initialize_logging
from chia.wallet.transaction_record import TransactionRecord
from chia.pools.pool_puzzles import get_most_recent_singleton_coin_from_coin_spend

from .singleton import create_absorb_transaction, get_singleton_state, get_coin_spend, get_farmed_height
from .store.abstract import AbstractPoolStore
from .store.mysql_store import MySqlPoolStore
from .record import FarmerRecord, PendingPartialRecord
from .util import error_dict, RequestMetadata


class Wallet:

    def __init__(
        self,
        blockchain_config: Dict,
        pool_config: Dict,
    ):
        self.blockchain_config = blockchain_config
        self.rpc_client: Optional[WalletRpcClient] = None
        self.rpc_port = pool_config["wallet_rpc_port"]

        # This is the wallet fingerprint and ID for the wallet spending the funds from `self.default_target_puzzle_hash`
        self.fingerprint = pool_config["wallet_fingerprint"]
        self.id = pool_config["wallet_id"]

        self.get_wallet_peak_task: Optional[asyncio.Task] = None
        # Whether or not the wallet is synced (required to make payments)
        self.synced = False

    async def start(self):
        self.rpc_client = await WalletRpcClient.create(
            self.blockchain_config["self_hostname"], uint16(self.rpc_port), DEFAULT_ROOT_PATH, self.blockchain_config
        )

        res = await self.rpc_client.log_in_and_skip(fingerprint=self.fingerprint)
        if not res["success"]:
            error_msg = f"Error logging in: {res['error']}. Make sure your config fingerprint is correct."
            raise ValueError(error_msg)
        logging.info(f"Logging in: {res}")
        res = await self.rpc_client.get_wallet_balance(self.id)
        logging.info(f"Obtaining balance: {res}")

        self.get_wallet_peak_task = asyncio.create_task(self.get_peak_loop())

    async def stop(self):
        if self.get_wallet_peak_task is not None:
            self.get_wallet_peak_task.cancel()
        self.rpc_client.close()
        await self.rpc_client.await_closed()

    async def get_peak_loop(self):
        """
        Periodically contacts the full node to get the latest state of the blockchain
        """
        stored_status = None
        while True:
            try:
                self.synced = await self.rpc_client.get_synced()
                if self.synced:
                    if not stored_status:
                        await self.store.update_process_status("wallet", "synced")
                        stored_status = self.synced
                else:
                    await self.store.update_process_status("wallet", "not synced")
                height_info = await self.rpc_client.get_height_info()
                pprint.pprint(height_info)

                await asyncio.sleep(30)
            except asyncio.CancelledError:
                logging.info("Cancelled get_peak_loop, closing")
                return
            except Exception as e:
                erro_msg = f"Unexpected error in get_peak_loop: {e}"
                logging.error(erro_msg)
                await asyncio.sleep(30)

    async def log_in_and_skip(self):
        await self.rpc_client.log_in_and_skip(fingerprint=self.fingerprint)
