"""Validate partials and distribute collected coins based on farmer partials."""

import asyncio
import logging
import pathlib
import time
import traceback
from asyncio import Task
from math import floor
from typing import Dict, Optional, Set, List, Tuple, Callable
from unittest import mock

from blspy import AugSchemeMPL, G1Element
from chia.consensus.block_rewards import calculate_pool_reward
from chia.pools.pool_wallet_info import PoolState, PoolSingletonState
from chia.protocols.pool_protocol import (
    PoolErrorCode,
    PostPartialRequest,
    POOL_PROTOCOL_VERSION,
)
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

from . import util, node  # For mocking.
from .store.abstract import AbstractPoolStore
from .store.sqlite_store import SqlitePoolStore
from .store.mysql_store import MySqlPoolStore
from .record import FarmerRecord, PendingPartialRecord, FarmerPointRecord
from .util import error_dict, RequestMetadata
from .live_test_case import LiveTest, LiveStat, Level
from .node import Node
from . import pool


from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.util.config import load_config


class PartialProcessor(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(PartialProcessor, self).__init__(blockchain_config, constants)
        # Indexes of last fetched database rows.
        self.pending_partial_index = 0

        # The highest number of farmers we expect to hit our server.
        self.recent_points_added: LRUCache = LRUCache(60000)

        # Tasks (infinite While loops) for different purposes
        self.confirm_partials_loop_task: Optional[asyncio.Task] = None
        self.distribute_block_reward_loop_task: Optional[asyncio.Task] = None

        # The exact amount we expect to collect for each block win.
        self.pool_coin_portion_to_collect = 1.75 * (10**12)

        self.all_farmer_partials = None
        self.invalid_partials = []
        self.valid_partials = []

    async def start(self):
        await super().start()
        self.test = LiveTest("PartialProcessor", self.store, self.pool_config)
        self.stat = LiveStat("PartialProcessor", self.store, self.pool_config)
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store, self.args)
        await self.test.start()
        await self.stat.start()
        await self.node.start()
        if self.args.mode == 'sim':
            self.setup_mock()

        # There is always a risk of a reorg, in which case we cannot reward farmers that submitted
        # partials in that reorg. That is why we have a time delay before changing any account points.
        self.partial_confirmation_delay: int = self.pool_config["partial_confirmation_delay"]
        # After this many confirmations, a transaction is considered final and irreversible
        self.confirmation_security_threshold = self.pool_config["confirmation_security_threshold"]
        # The time window that we keep the partials for.
        self.partial_window_time_secs = self.pool_config["partial_window_time_mins"] * 60
        self.pool_fee = self.pool_config["pool_fee"]

        self.all_farmer_partials = await self.store.get_all_partials(self.partial_window_time_secs)
        self.confirm_partials_loop_task = asyncio.create_task(self.confirm_partials_loop())  # Node.
        self.distribute_block_reward_loop_task = asyncio.create_task(self.distribute_block_reward_loop())
        self.save_partial_loop_task = asyncio.create_task(self.save_partial_loop())

        await self.test.passed()
        logging.info('Partial Processor started.')

    async def stop(self):
        if self.confirm_partials_loop_task is not None:
            self.confirm_partials_loop_task.cancel()
        if self.distribute_block_reward_loop_task is not None:
            self.distribute_block_reward_loop_task.cancel()
        if self.save_partial_loop_task is not None:
            self.save_partial_loop_task.cancel()
        await self.node.stop()
        await self.test.stop()
        await self.stat.stop()
        await super().stop()
        logging.info('Partial Processor stopped.')

    def setup_mock(self):
        mock.patch.object(node.Node, 'get_recent_signage_point_or_eos',
                          new=self.node.get_recent_signage_point_or_eos_mock).start()

    async def confirm_partials_loop(self):
        """
        Pulls new partials from database and create check_and_confirm_partial tasks.
        """
        while True:
            try:
                # The points are based on the difficulty at the time of partial submission, not at
                # the time of confirmation.
                # Wait a few minutes to check if partial is still valid in the blockchain (no reorgs)
                start_time = self.stat.start_time()
                pending_partials, self.pending_partial_index = await self.store.get_pending_point_partials(
                    self.partial_confirmation_delay, self.pending_partial_index)
                logging.info("Pending partials: %s, %s", len(pending_partials), self.pending_partial_index)
                if pending_partials:
                    for partial in pending_partials:
                      asyncio.create_task(self.check_and_confirm_partial(partial))
                    await self.test.passed()
                    await self.stat.add("confirm_partials_loop", start_time, count=len(pending_partials))
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                logging.info("Cancelled confirm partials loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                erro_msg = f"Unexpected error in confirm_partials_loop: {e} {error_stack}"
                logging.error(error_msg)
                await asyncio.sleep(10)

    async def save_partial_loop(self):
        """Bulk save any checked valid and invalid partials."""
        interval_secs = 10
        while True:
            try:
                if self.valid_partials:
                    async with self.store.lock:
                        await self.store.confirm_partials(self.valid_partials)
                        self.valid_partials.clear()
                if self.invalid_partials:
                    async with self.store.lock:
                        await self.store.invalidate_partials(self.invalid_partials)
                        self.invalid_partials.clear()
                await asyncio.sleep(interval_secs)
            except asyncio.CancelledError:
                logging.info("Cancelled save_partial_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                erro_msg = f"Unexpected error in save_partial_loop: {e} {error_stack}"
                logging.error(error_msg)
                await asyncio.sleep(interval_secs)

    async def check_and_confirm_partial(self, partial: PendingPartialRecord) -> None:
        """Check the remaining verifiction for this partial and optionally update points."""
        try:
            start_time = self.stat.start_time()
            response = await self.node.get_recent_signage_point_or_eos(
                partial.sp_hash, partial.end_of_sub_slot)
            if response is None or response["reverted"]:
                async with self.store.lock:
                    self.invalid_partials.append(partial)
                logging.info(f"Partial SP/EOS reverted: {partial.sp_hash}")
                return

            # Now we know that the partial came on time, but also that the signage point / EOS is still in the
            # blockchain. We need to check for double submissions.
            if self.recent_points_added.get(partial.proof_of_space_hash):
                logging.info(f"Double signage point submitted for proof: {partial}")
                return
            self.recent_points_added.put(partial.proof_of_space_hash, uint64(1))

            # Now we need to check to see that the singleton in the blockchain is still assigned to this pool
            singleton_state_tuple: Optional[
                Tuple[CoinSpend, PoolState, bool]
            ] = await self.node.get_and_validate_singleton_state(partial.launcher_id)

            if singleton_state_tuple is None:
                logging.info(f"Invalid singleton {partial.launcher_id}")
                return

            _, _, is_member = singleton_state_tuple
            if not is_member:
                logging.debug(f"Singleton is not assigned to this pool")
                return

            farmer_record: Optional[FarmerRecord] = await self.store.get_farmer_record(partial.launcher_id)
            if partial.pool_contract_puzzle_hash != farmer_record.p2_singleton_puzzle_hash:
                error_msg = "partial.pool_contract_puzzle_hash != farmer_record.p2_singleton_puzzle_hash"
                await self.test.failed(error_msg)
                raise Exception(error_msg)
            if not farmer_record.is_pool_member:
                logging.debug(f"Farmer is not a pool member.")
                return

            # Use store lock to serialize |self.all_farmer_partials| update.
            async with self.store.lock:
                launcher_id = farmer_record.launcher_id.hex()
                now_time = time.time()
                if launcher_id in self.all_farmer_partials:
                    self.all_farmer_partials[launcher_id].append((now_time, partial.points_received))
                else:
                    self.all_farmer_partials[launcher_id] = [(now_time, partial.points_received)]

                self.valid_partials.append(partial)
                logging.debug(
                    f"Confirmed {partial.points_received} points for farmer "
                    f"{farmer_record.launcher_id}."
                )
            await self.test.passed()
            await self.stat.add("check_and_confirm_partial", start_time)
        except Exception as e:
            error_stack = traceback.format_exc()
            error_msg = f"Exception in confirming partial: {e} {error_stack}"
            await self.test.failed(f"test_check_and_confirm_partial: {error_msg}")
            logging.error(error_msg)

    async def get_point_sum_and_update_partials(self, has_coin_to_distribute: bool):
        """For all partials, move partial time window over and return the point sums."""
        # If there's no coin to distribute, keep all farmer points up to now;
        # otherwise keep points within |partial_window_time_secs| window.
        if has_coin_to_distribute:
            start_window_time = time.time() - self.partial_window_time_secs
        else:
            start_window_time = 0
        point_sum_dict = {}
        total_point = 0
        for launcher_id in self.all_farmer_partials:
            self.all_farmer_partials[launcher_id] = [
                p for p in self.all_farmer_partials[launcher_id] if p[0] > start_window_time]
            point_sum_dict[launcher_id] = sum([p[1] for p in self.all_farmer_partials[launcher_id]])
            total_point += point_sum_dict[launcher_id]
        await self.store.update_farmer_points(point_sum_dict)
        return point_sum_dict, total_point

    async def distribute_block_reward_loop(self):
        """
        Distribute collected coin to all farmers.

        Calculates the points of each farmer, and split the coin into XCH for each farmer
        proportionally to what they own and total pool points.
        """
        distribute_block_reward_interval = 60
        while True:
            try:
                coin_records = await self.store.get_collected_coins()
                total_amount_claimed = sum([c.amount for c in coin_records])
                pre_pool_coin_fee_amount = int(total_amount_claimed * self.pool_fee)

                # Always update points.
                # TODO: Handle long period with no coin earn.
                has_coin_to_distribute = total_amount_claimed >= calculate_pool_reward(uint32(1))
                point_sum_dict, total_point = await self.get_point_sum_and_update_partials(
                    has_coin_to_distribute)

                if not has_coin_to_distribute:
                    logging.debug(f"No coin to distribute: {total_amount_claimed}, skipping payout.")
                    await asyncio.sleep(distribute_block_reward_interval)
                    continue

                logging.info(f"Total amount claimed: {total_amount_claimed / (10 ** 12)}")
                logging.info(f"Pre-discount pool fee coin amount (includes blockchain fee) "
                             f"{pre_pool_coin_fee_amount  / (10 ** 12)}")
                logging.info(f"Total amount to distribute: {total_amount_claimed  / (10 ** 12)}")

                if total_point > 0:
                    start_time = self.stat.start_time()
                    mojo_per_point = floor(total_amount_claimed / total_point)
                    logging.info(f"Paying out {mojo_per_point} mojo / point")

                    payout_list: List(Tuple) = []
                    pool_fee_total = 0
                    for launcher_id, point in point_sum_dict.items():
                        if point > 0:
                            xch_payout_amount = point * mojo_per_point
                            pool_fee = xch_payout_amount * self.pool_fee
                            xch_payout_amount -= pool_fee
                            pool_fee_total += pool_fee
                            payout_list.append((xch_payout_amount, launcher_id))

                            logging.info(f"Paying farmer {xch_payout_amount}. Discounted fee: {pool_fee}.")

                    logging.info(f"Total pool fee collected (after discount) (includes blockchain fee)"
                                 f"{pool_fee_total  / (10 ** 12)}")
                    async with self.store.lock:
                        await self.store.mark_coin_distributed(coin_records)
                        await self.store.add_pool_fee(pool_fee_total)
                        await self.store.increment_farmer_xch(payout_list)
                        await self.test.passed()
                        # TODO: Add better test assertions here.
                        await self.stat.add("distribute_block_reward_loop", start_time,
                                            count=len(point_sum_dict))
                else:
                    logging.info(f"No points for any farmer.")

                # Here we wait awhile before distributing xch.
                # We probable don't want to distribute coin right after collecting,
                # because two coins may be back to back; and farmers may not have time
                # to earn points.
                await asyncio.sleep(distribute_block_reward_interval)
            except asyncio.CancelledError:
                logging.info("Cancelled distribute_block_reward_loop, closing.")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                error_msg = f"Unexpected error in distribute_block_reward_loop: {e} {error_stack}"
                await self.test.failed(error_msg)
                logging.error(error_msg)
                await asyncio.sleep(distribute_block_reward_interval)


def main():
    try:
        asyncio.run(pool.start_pool_processor(PartialProcessor))
    except KeyboardInterrupt:
        asyncio.run(pool.stop())


if __name__ == "__main__":
    main()
