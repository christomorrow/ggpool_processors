"""Class for interacting with node client.

This assumes node is running.
"""

import asyncio
import logging
import pathlib
import time
import os
import traceback
import json
import pprint
import socket
from asyncio import Task
from math import floor
from typing import Dict, Optional, Set, List, Tuple, Callable
from secrets import token_bytes
from unittest import mock
import aiohttp

from blspy import AugSchemeMPL, G1Element
from chia.consensus.block_rewards import calculate_pool_reward
from chia.pools.pool_wallet_info import PoolState, PoolSingletonState
from chia.protocols.pool_protocol import (
    PoolErrorCode,
    PostPartialRequest,
    POOL_PROTOCOL_VERSION,
)

from chia.rpc.wallet_rpc_client import WalletRpcClient
from chia.types.announcement import Announcement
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
from chia.wallet.transaction_record import TransactionRecord
from chia.types.blockchain_format.vdf import VDFInfo
from chia.full_node.signage_point import SignagePoint
from chia.types.blockchain_format.classgroup import ClassgroupElement

from .store.mysql_store import MysqlStore
from .record import FarmerRecord, PendingPartialRecord
from .util import error_dict, RequestMetadata, create_task, StopWatch
from .rpc_pool import RpcClient, RpcPool

from blspy import G2Element
from chia.consensus.coinbase import pool_parent_id
from chia.pools.pool_puzzles import (
    create_absorb_spend,
    solution_to_pool_state,
    get_most_recent_singleton_coin_from_coin_spend,
    pool_state_to_inner_puzzle,
    create_full_puzzle,
    get_delayed_puz_info_from_launcher_spend,
)
from chia.types.blockchain_format.program import Program, SerializedProgram
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.types.spend_bundle import SpendBundle


class Node:

    def __init__(
        self,
        blockchain_config: Dict,
        pool_config: Dict,
        constants: ConsensusConstants,
        store: MysqlStore,
        args=None
    ):
        self.blockchain_config = blockchain_config
        self.store: MysqlStore = store
        self.args = args
        rpc_kwargs = {
            "blockchain_config": self.blockchain_config,
            "rpc_port": pool_config["node_rpc_port"],
            "constants": constants,
            "args": self.args,
        }
        self.rpc_pool = RpcPool(NodeRpcClient, pool_config, store, **rpc_kwargs)

    async def start(self):
        await self.rpc_pool.start()

    async def stop(self):
        await self.rpc_pool.stop()

    def is_synced(self):
        return self.rpc_pool.is_synced()

    def get_client(self):
        with self.rpc_pool as rpc:
            return rpc

    async def get_peak_height(self):
        with self.rpc_pool as rpc:
            return rpc.blockchain_state["peak"].height

    async def get_netspace(self):
        with self.rpc_pool as rpc:
            return int(rpc.blockchain_state["space"])

    async def wait_for_sync(self, exit_event: asyncio.Event):
        log_watch = StopWatch(secs=60, first_run=True)
        while not exit_event.is_set():
            if self.is_synced():
                return
            if log_watch.expired():
                logging.info("Waiting for node to be synced...")
            await asyncio.sleep(3)


class NodeRpcClient(RpcClient):

    process_name = 'node'

    def __init__(self, pool_config, store, blockchain_config: Dict, rpc_port: int, ip_address: str,
                 constants: ConsensusConstants, args):
        super(NodeRpcClient, self).__init__(pool_config, store, ip_address)
        self.blockchain_config = blockchain_config
        self.client: Optional[FullNodeRpcClient] = None
        self.rpc_port = rpc_port
        self.constants = constants
        self.args = args
        self.self_ip_address = socket.gethostbyname(socket.gethostname())
        # Keeps track of the latest state of our node
        self.blockchain_state = {"peak": None}

        self.follow_singleton_tasks: Dict[bytes32, asyncio.Task] = {}
        # After this many confirmations, a transaction is considered final and irreversible
        self.confirmation_security_threshold = pool_config["confirmation_security_threshold"]

        self.default_target_puzzle_hash: bytes32 = bytes32(decode_puzzle_hash(pool_config["default_target_address"]))

        # This number should not be changed, since users will put this into their singletons
        self.relative_lock_height = uint32(pool_config["relative_lock_height"])

        self.recent_eos_cache: LRUCache = LRUCache(30000)
        self.recent_signage_point_cache: LRUCache = LRUCache(30000)
        # Very short expire time to avoid reverted signage point or eos.
        self.sp_or_eos_cache_expire_time_secs = 2
        self.update_blockchain_state_loop_task = None

        if self.args is not None and self.args.mode == "sim":
            self.load_test_data()

    def setup_mock(self):
        mock.patch.object(NodeRpcClient, "get_recent_signage_point_or_eos",
                          new=self.get_recent_signage_point_or_eos_mock).start()
        mock.patch.object(NodeRpcClient, 'get_coin_records_by_puzzle_hashes',
                          new=self.get_coin_records_by_puzzle_hashes_mock).start()
        mock.patch.object(NodeRpcClient, 'create_absorb_transaction',
                          new=self.create_absorb_transaction_mock).start()
        mock.patch.object(NodeRpcClient, 'push_tx', new=self.push_tx_mock).start()

    def load_test_data(self):
        partial_paths = [
          os.getcwd() + "/tests/data/test_partials_7f96.json",
          os.getcwd() + "/tests/data/test_partials_2070.json"]
        self.test_challenges = {}
        for path in partial_paths:
            with open(path) as fp:
                data = json.load(fp)
                for row in data:
                    sp_hash = hexstr_to_bytes(row["partial"]["payload"]["sp_hash"])
                    self.test_challenges[sp_hash] = row["cc_vdf_challenge"]

    async def get_test_coin(self):
        coin_paths = [
          os.getcwd() + "/tests/data/test_coins_7f96.json",
          os.getcwd() + "/tests/data/test_coins_2070.json"]
        for path in coin_paths:
            with open(path, "r+") as fp:
                data = json.load(fp)
                for row in data:
                    if row["available"] == "available":
                        row["available"] = "used"
                        fp.seek(0)
                        fp.write(json.dumps(data))
                        fp.truncate()
                        return row
        return None

    async def start(self):
        if self.args.mode == 'sim':
            self.setup_mock()
        ip_address = "localhost" if self.ip_address == self.self_ip_address else self.ip_address
        self.client = await FullNodeRpcClient.create(
            ip_address, uint16(self.rpc_port), DEFAULT_ROOT_PATH, self.blockchain_config)
        self.update_blockchain_state_loop_task = create_task(self.update_blockchain_state_loop)

    async def stop(self):
        if self.update_blockchain_state_loop_task is not None:
            self.update_blockchain_state_loop_task.cancel()
        self.client.close()
        await self.client.await_closed()

    async def get_peak_height(self):
        return self.blockchain_state["peak"].height

    async def update_blockchain_state_loop(self):
        """Periodically contacts the full node to get the latest state of the blockchain."""
        while True:
            try:
                self.blockchain_state = await self.client.get_blockchain_state()
                self.connection_ok = True
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                self.connection_ok = False
                self.blockchain_state = {"peak": None}
                logging.info("Cancelled update_blockchain_state_loop, closing")
                return
            except Exception as e:
                self.connection_ok = False
                self.blockchain_state = {"peak": None}
                if isinstance(e, aiohttp.client_exceptions.ClientConnectorError):
                    logging.warning(f"{e}\nFailed to connect to node. Retrying...")
                else:
                    error_stack = traceback.format_exc()
                    logging.error(f"Unexpected error in update_blockchain_state_loop: {error_stack}")
                await asyncio.sleep(30)

    def is_synced(self):
        return self.blockchain_state.get("peak") and self.blockchain_state["sync"]["synced"]

    async def get_recent_signage_point_or_eos(self, sp_hash, end_of_sub_slot):
        # Try twice in case blockchain data hasn't caught up.
        for _ in range(3):
            if end_of_sub_slot:
                eos_cache = self.recent_eos_cache.get(sp_hash)
                if eos_cache and (time.time() - eos_cache[1]) < self.sp_or_eos_cache_expire_time_secs:
                    return eos_cache[0]
                response = await self.client.get_recent_signage_point_or_eos(None, sp_hash)
                if response:
                    self.recent_eos_cache.put(sp_hash, (response, time.time()))
                    return response
            else:
                sp_cache = self.recent_signage_point_cache.get(sp_hash)
                if sp_cache and (time.time() - sp_cache[1]) < self.sp_or_eos_cache_expire_time_secs:
                    return sp_cache[0]
                response = await self.client.get_recent_signage_point_or_eos(sp_hash, None)
                if response:
                    self.recent_signage_point_cache.put(sp_hash, (response, time.time()))
                    return response
            # Try again after 10 seconds in case we just didn't yet receive the signage point.
            await asyncio.sleep(2)
        return None

    async def get_recent_signage_point_or_eos_mock(self, sp_hash, end_of_sub_slot):
        """Returns a valid mock signage point info dict."""
        # Run anyway to simulate blockchain query even though this returns None.
        await self.client.get_recent_signage_point_or_eos(None, sp_hash)

        # From actual node get_recent_signage_point_or_eos response (VDFInfo(challenge=<bytes32: ee2d0bd43515f9414e8650ddeb8670e8beb37aa992d3048f5bed226b190c0ae2>)
        challenge = bytes.fromhex(self.test_challenges[sp_hash]) # Coordinate with test_partials.
        cc_vdf = VDFInfo(challenge, uint64(1200), ClassgroupElement.get_default_element())
        sp = SignagePoint(cc_vdf, None, None, None)
        return {
            "reverted": False,
            "signage_point": sp,
            "time_received": time.time()
        }

    async def get_coin_records_by_puzzle_hashes(self, scan_phs, include_spent_coins, start_height):
        return await self.client.get_coin_records_by_puzzle_hashes(
            scan_phs, include_spent_coins, start_height)

    async def get_coin_records_by_puzzle_hashes_mock(self, scan_phs, include_spent_coins, start_height):
        # Run anyway to simulate blockchain query even though this returns None.
        await self.client.get_coin_records_by_puzzle_hashes(scan_phs, include_spent_coins, start_height)
        confirmed_block_index = self.blockchain_state["peak"].height - self.confirmation_security_threshold
        spent_block_index = self.blockchain_state["peak"].height

        self.test_coin = await self.get_test_coin()
        if not self.test_coin:
            return []
        coin_record_list = []
        coin_solutions = self.test_coin["spend_bundle"]["coin_solutions"]
        for coin in coin_solutions:
            if coin["coin"]["amount"] == 1.75 * (10**12):  # 1.75 XCH
                coin_dict = coin["coin"]
                coin = Coin.from_json_dict(coin_dict)
                coin_record = CoinRecord(
                    coin=coin,
                    confirmed_block_index=confirmed_block_index,
                    spent_block_index=spent_block_index,
                    spent=False,
                    coinbase=True,
                    timestamp=time.time()
                )
                coin_record_list.append(coin_record)
        return coin_record_list

    async def get_and_validate_singleton_state(
        self, launcher_id: bytes32
    ) -> Optional[Tuple[CoinSpend, PoolState, bool]]:
        """
        :return: the state of the singleton, if it currently exists in the blockchain, and if it is assigned to
        our pool, with the correct parameters. Otherwise, None. Note that this state must be buried (recent state
        changes are not returned)
        """
        singleton_task: Optional[Task] = self.follow_singleton_tasks.get(launcher_id, None)
        remove_after = False
        farmer_rec = None
        if singleton_task is None or singleton_task.done():
            farmer_rec: Optional[FarmerRecord] = await self.store.get_farmer_record(launcher_id)
            singleton_task = asyncio.create_task(
                self.get_singleton_state(
                    launcher_id,
                    farmer_rec,
                    self.confirmation_security_threshold,
                    self.constants.GENESIS_CHALLENGE,
                )
            )
            self.follow_singleton_tasks[launcher_id] = singleton_task
            remove_after = True

        optional_result: Optional[Tuple[CoinSpend, PoolState, PoolState]] = await singleton_task
        if remove_after and launcher_id in self.follow_singleton_tasks:
            await self.follow_singleton_tasks.pop(launcher_id)

        if optional_result is None:
            return None

        buried_singleton_tip, buried_singleton_tip_state, singleton_tip_state = optional_result

        # Validate state of the singleton
        is_pool_member = True
        if singleton_tip_state.target_puzzle_hash != self.default_target_puzzle_hash:
            logging.debug(
                f"Wrong target puzzle hash: {singleton_tip_state.target_puzzle_hash} for launcher_id {launcher_id}"
            )
            is_pool_member = False
        elif singleton_tip_state.relative_lock_height != self.relative_lock_height:
            logging.debug(
                f"Wrong relative lock height: {singleton_tip_state.relative_lock_height} for launcher_id {launcher_id}"
            )
            is_pool_member = False
        elif singleton_tip_state.version != POOL_PROTOCOL_VERSION:
            logging.debug(f"Wrong version {singleton_tip_state.version} for launcher_id {launcher_id}")
            is_pool_member = False
        elif singleton_tip_state.state == PoolSingletonState.SELF_POOLING.value:
            logging.debug(f"Invalid singleton state {singleton_tip_state.state} for launcher_id {launcher_id}")
            is_pool_member = False
        elif singleton_tip_state.state == PoolSingletonState.LEAVING_POOL.value:
            coin_record: Optional[CoinRecord] = await self.get_coin_record_by_name(
                buried_singleton_tip.coin.name()
            )
            assert coin_record is not None
            peak_height = await self.get_peak_height()
            if peak_height - coin_record.confirmed_block_index > self.relative_lock_height:
                logging.debug(f"launcher_id {launcher_id} got enough confirmations to leave the pool")
                is_pool_member = False

        if farmer_rec is not None and (
            farmer_rec.singleton_tip != buried_singleton_tip
            or farmer_rec.singleton_tip_state != buried_singleton_tip_state
        ):
            # This means the singleton has been changed in the blockchain (either by us or someone else). We
            # still keep track of this singleton if the farmer has changed to a different pool, in case they
            # switch back.
            logging.debug(f"Updating singleton state for {launcher_id}")
            await self.store.update_singleton(
                launcher_id, buried_singleton_tip, buried_singleton_tip_state, is_pool_member
            )
        return buried_singleton_tip, buried_singleton_tip_state, is_pool_member

    async def get_singleton_state(
        self,
        launcher_id: bytes32,
        farmer_record: Optional[FarmerRecord],
        confirmation_security_threshold: int,
        genesis_challenge: bytes32,
    ) -> Optional[Tuple[CoinSpend, PoolState, PoolState]]:
        try:
            if farmer_record is None:
                launcher_coin: Optional[CoinRecord] = await self.get_coin_record_by_name(launcher_id)
                if launcher_coin is None:
                    logging.warning(f"Can not find genesis coin {launcher_id}")
                    return None
                if not launcher_coin.spent:
                    logging.warning(f"Genesis coin {launcher_id} not spent")
                    return None

                last_spend: Optional[CoinSpend] = await self.get_coin_spend(launcher_coin)
                delay_time, delay_puzzle_hash = get_delayed_puz_info_from_launcher_spend(last_spend)
                saved_state = solution_to_pool_state(last_spend)
                assert last_spend is not None and saved_state is not None
            else:
                last_spend = farmer_record.singleton_tip
                saved_state = farmer_record.singleton_tip_state
                delay_time = farmer_record.delay_time
                delay_puzzle_hash = farmer_record.delay_puzzle_hash

            saved_spend = last_spend
            last_not_none_state: PoolState = saved_state
            assert last_spend is not None

            last_coin_record: Optional[CoinRecord] = await self.get_coin_record_by_name(
                last_spend.coin.name())
            assert last_coin_record is not None

            while True:
                # Get next coin solution
                next_coin: Optional[Coin] = get_most_recent_singleton_coin_from_coin_spend(last_spend)
                if next_coin is None:
                    # This means the singleton is invalid.
                    return None
                next_coin_record: Optional[CoinRecord] = await self.get_coin_record_by_name(next_coin.name())
                assert next_coin_record is not None

                if not next_coin_record.spent:
                    if not validate_puzzle_hash(
                        launcher_id,
                        delay_puzzle_hash,
                        delay_time,
                        last_not_none_state,
                        next_coin_record.coin.puzzle_hash,
                        genesis_challenge,
                    ):
                        logging.warning(f"Invalid singleton puzzle_hash for {launcher_id}")
                        return None
                    break

                last_spend: Optional[CoinSpend] = await self.get_coin_spend(next_coin_record)
                assert last_spend is not None

                pool_state: Optional[PoolState] = solution_to_pool_state(last_spend)

                if pool_state is not None:
                    last_not_none_state = pool_state
                peak_height = await self.get_peak_height()
                if peak_height - confirmation_security_threshold >= next_coin_record.spent_block_index:
                    # There is a state transition, and it is sufficiently buried
                    saved_spend = last_spend
                    saved_state = last_not_none_state

            return saved_spend, saved_state, last_not_none_state
        except Exception as e:
            logging.error(f"Error getting singleton: {e}")
            return None

    async def get_coin_spend(self, coin_record: CoinRecord) -> Optional[CoinSpend]:
        if not coin_record.spent:
            return None
        return await self.client.get_puzzle_and_solution(
            coin_record.coin.name(), coin_record.spent_block_index)

    async def push_tx(self, spend_bundle: SpendBundle) -> Dict:
        return await self.client.push_tx(spend_bundle)

    async def push_tx_mock(self, spend_bundle: SpendBundle) -> Dict:
        # Run and ignore DOUBLE_SPEND error to simulate blockchain calls.
        try:
            await self.client.push_tx(spend_bundle)
        except ValueError as e:
            # TODO: Use API constant reference instead.
            if "DOUBLE_SPEND" not in str(e):
                raise e
        return {"status": "SUCCESS"}

    async def get_coin_record_by_name(self, launcher_id) -> Optional[CoinRecord]:
        return await self.client.get_coin_record_by_name(launcher_id)

    async def create_absorb_transaction(
        self,
        farmer_record: FarmerRecord,
        reward_coin_records: List[CoinRecord],
        genesis_challenge: bytes32,
        fee_amount: Optional[uint64] = 0,
        fee_target_puzzle_hash: Optional[bytes32] = None,
        wallet_rpc = None
    ) -> Optional[SpendBundle]:
        singleton_state_tuple: Optional[Tuple[CoinSpend, PoolState, PoolState]] = await self.get_singleton_state(
            farmer_record.launcher_id, farmer_record, 0, genesis_challenge
        )
        if singleton_state_tuple is None:
            logging.info(f"Invalid singleton {farmer_record.launcher_id}.")
            return None
        last_spend, last_state, last_state_2 = singleton_state_tuple
        # Here the buried state is equivalent to the latest state, because we use 0 as the security_threshold
        assert last_state == last_state_2

        if last_state.state == PoolSingletonState.SELF_POOLING:
            logging.info(f"Don't try to absorb from former farmer {farmer_record.launcher_id}.")
            return None

        launcher_coin_record: Optional[CoinRecord] = await self.get_coin_record_by_name(
            farmer_record.launcher_id)
        assert launcher_coin_record is not None
        coin_announcements: List[Announcement] = []

        all_spends: List[CoinSpend] = []
        for reward_coin_record in reward_coin_records:
            found_block_index: Optional[uint32] = get_farmed_height(reward_coin_record, genesis_challenge)
            if not found_block_index:
                # The puzzle does not allow spending coins that are not a coinbase reward.
                logging.info(f"Received reward {reward_coin_record.coin} that is not a pool reward.")
                continue
            absorb_spend: List[CoinSpend] = create_absorb_spend(
                last_spend,
                last_state,
                launcher_coin_record.coin,
                found_block_index,
                genesis_challenge,
                farmer_record.delay_time,
                farmer_record.delay_puzzle_hash,
            )
            if fee_amount > 0 and wallet_rpc is not None:
                coin_announcements.append(Announcement(reward_coin_record.coin.name(), b"$"))
            else:
                logging.warning(f"Not using fee for create_absorb_transaction.  Fee: {fee_amount}. wallet_rpc: {wallet_rpc is not None}")

            last_spend = absorb_spend[0]
            all_spends += absorb_spend

            # TODO(pool): handle the case where the cost exceeds the size of the block
            # TODO(pool): If you want to add a fee, you should do the following:
            #  - only absorb one reward at a time
            #  - spend the coin that you are receiving in the same spend bundle that it is created
            #  - create an output with slightly less XCH, to yourself. for example, 1.7499 XCH
            #  - The remaining value will automatically be used as a fee

        if len(coin_announcements) > 0:
            # address can be anything
            signed_transaction: TransactionRecord = await wallet_rpc.create_signed_transaction(
                additions=[{"amount": uint64(1), "puzzle_hash": fee_target_puzzle_hash}],
                fee=uint64(fee_amount * len(coin_announcements)),
                coin_announcements=coin_announcements,
            )
            fee_spend_bundle: Optional[SpendBundle] = signed_transaction.spend_bundle
        else:
            fee_spend_bundle = None

        if len(all_spends) == 0:
            return None

        spend_bundle: SpendBundle = SpendBundle(all_spends, G2Element())
        # No use for fee_spend_bundle at this time.  Atm, we assume spend_bundle contains 1.75 coin found.
        #if fee_spend_bundle is not None:
        #    spend_bundle = SpendBundle.aggregate([spend_bundle, fee_spend_bundle])
        return spend_bundle


    async def create_absorb_transaction_mock(
        self,
        farmer_record: FarmerRecord,
        reward_coin_records: List[CoinRecord],
        genesis_challenge: bytes32,
    ) -> Optional[SpendBundle]:
        # Call but do nothing to simulate blockchain query to be the same as in create_absorb_transaction().
        await self.get_coin_record_by_name(farmer_record.launcher_id)
        spend_bundle = SpendBundle.from_json_dict(self.test_coin["spend_bundle"])
        return spend_bundle


def get_farmed_height(reward_coin_record: CoinRecord, genesis_challenge: bytes32) -> Optional[uint32]:
    # Returns the height farmed if it's a coinbase reward, otherwise None
    for block_index in range(
        reward_coin_record.confirmed_block_index, reward_coin_record.confirmed_block_index - 128, -1
    ):
        if block_index < 0:
            break
        pool_parent = pool_parent_id(uint32(block_index), genesis_challenge)
        if pool_parent == reward_coin_record.coin.parent_coin_info:
            return uint32(block_index)
    return None


def validate_puzzle_hash(
    launcher_id: bytes32,
    delay_ph: bytes32,
    delay_time: uint64,
    pool_state: PoolState,
    outer_puzzle_hash: bytes32,
    genesis_challenge: bytes32,
) -> bool:
    inner_puzzle: Program = pool_state_to_inner_puzzle(pool_state, launcher_id, genesis_challenge, delay_time, delay_ph)
    new_full_puzzle: Program = create_full_puzzle(inner_puzzle, launcher_id)
    return new_full_puzzle.get_tree_hash() == outer_puzzle_hash
