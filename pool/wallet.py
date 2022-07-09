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
import socket
import aiohttp

from blspy import AugSchemeMPL, G1Element
from chia.consensus.block_rewards import calculate_pool_reward
from chia.pools.pool_wallet_info import PoolState, PoolSingletonState
from chia.protocols.pool_protocol import (
    PoolErrorCode,
    PostPartialRequest,
    POOL_PROTOCOL_VERSION,
)
from chia.rpc import wallet_rpc_client
from chia.types.blockchain_format.coin import Coin
from chia.types.coin_record import CoinRecord
from chia.types.coin_spend import CoinSpend
from chia.util.bech32m import decode_puzzle_hash
from chia.util.ints import uint8, uint16, uint32, uint64
from chia.util.byte_types import hexstr_to_bytes
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.rpc.full_node_rpc_client import FullNodeRpcClient
from chia.full_node.signage_point import SignagePoint
from chia.types.end_of_slot_bundle import EndOfSubSlotBundle
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.lru_cache import LRUCache
from chia.wallet.transaction_record import TransactionRecord
from chia.pools.pool_puzzles import get_most_recent_singleton_coin_from_coin_spend

from .store.mysql_store import MysqlStore
from .record import FarmerRecord, PendingPartialRecord
from .util import error_dict, RequestMetadata, create_task, StopWatch
from .rpc_pool import RpcClient, RpcPool


class Wallet:

    def __init__(
        self,
        blockchain_config: Dict,
        pool_config: Dict,
        store: Optional[MysqlStore],
        wallet_fingerprint,
        wallet_id
    ):
        self.blockchain_config = blockchain_config
        rpc_kwargs = {
            "blockchain_config": self.blockchain_config,
            "wallet_fingerprint": wallet_fingerprint,
            "rpc_port": pool_config["wallet_rpc_port"],
            "wallet_id": wallet_id,
        }
        self.rpc_pool = RpcPool(WalletRpcClient, pool_config, store, **rpc_kwargs)
        self.wallet_id = wallet_id

    async def start(self):
        await self.rpc_pool.start()

    async def stop(self):
        await self.rpc_pool.stop()

    def is_synced(self):
        return self.rpc_pool.is_synced()

    async def get_wallet_balance(self):
        with self.rpc_pool as rpc:
            return await rpc.client.get_wallet_balance(self.wallet_id)

    async def wait_for_sync(self, exit_event):
        log_watch = StopWatch(secs=60, first_run=True)
        while not exit_event.is_set():
            if self.is_synced():
                return
            if log_watch.expired():
                logging.info("Waiting for wallet to be synced...")
            await asyncio.sleep(3)

    def get_client(self):
        with self.rpc_pool as rpc:
            return rpc


class WalletRpcClient(RpcClient):

    process_name = 'wallet'

    def __init__(self, pool_config, store, blockchain_config: Dict, rpc_port: int, ip_address: str,
                 wallet_fingerprint, wallet_id):
        super(WalletRpcClient, self).__init__(pool_config, store, ip_address)
        self.blockchain_config = blockchain_config
        self.client: Optional[FullNodeRpcClient] = None
        # This is the wallet fingerprint and ID for the wallet spending the funds from `self.default_target_puzzle_hash`
        self.wallet_fingerprint = wallet_fingerprint
        self.rpc_port = rpc_port
        self.wallet_id = wallet_id
        self.logged_in = False
        self.get_wallet_peak_task: Optional[asyncio.Task] = None
        # Whether or not the wallet is synced (required to make payments)
        self.synced = False


    async def start(self):
        self_ip_address = socket.gethostbyname(socket.gethostname())
        ip_address = "localhost" if self.ip_address == self_ip_address else self.ip_address
        self.client = await wallet_rpc_client.WalletRpcClient.create(
            ip_address, uint16(self.rpc_port), DEFAULT_ROOT_PATH, self.blockchain_config)
        self.get_wallet_peak_task = create_task(self.get_peak_loop)

    async def stop(self):
        if self.get_wallet_peak_task is not None:
            self.get_wallet_peak_task.cancel()
        self.client.close()
        await self.client.await_closed()

    async def get_peak_loop(self):
        """
        Periodically contacts the full node to get the latest state of the blockchain
        """
        while True:
            await asyncio.sleep(30)
            try:
                if not self.logged_in:
                    await self.log_in_and_skip()
                if self.logged_in:
                    self.synced = await self.client.get_synced()
                    self.connection_ok = True
            except asyncio.CancelledError:
                self.connection_ok = False
                logging.info("Cancelled get_peak_loop, closing")
                return
            except aiohttp.client_exceptions.ClientConnectorError as e:
                self.connection_ok = False
                # No logging needed.  Above will output connection failure.
            except Exception as e:
                self.connection_ok = False
                logging.error(f"Unexpected error in wallet get_peak_loop: {e} %s" % type(e))


    async def log_in_and_skip(self):
        response = await self.client.log_in(fingerprint=self.wallet_fingerprint)
        if response["success"]:
            self.logged_in = True
        else:
            self.logged_in = False
            logging.error(f"Error logging in: {response['error']}. Make sure your config fingerprint is correct.")
        logging.info(f"Logging in: {response}")

    def is_synced(self):
        return self.logged_in and self.synced

    async def send_transaction_multi(self, payment_targets, fee: None) -> TransactionRecord:
        return await self.client.send_transaction_multi(self.wallet_id, payment_targets, fee=fee)

    async def get_transaction(self, transaction_name):
        return await self.client.get_transaction(self.wallet_id, transaction_name)

    async def create_signed_transaction(self, *args, **kwargs):
        return await self.client.create_signed_transaction(*args, **kwargs)
