"""Validate partials and distribute collected coins based on farmer partials."""

import asyncio
import logging
import time
import traceback
from asyncio import Task
from math import floor
from typing import Dict, Optional, Set, List, Tuple, Callable
from unittest import mock
import json

from chia.consensus.block_rewards import calculate_pool_reward
from chia.pools.pool_wallet_info import PoolState
from chia.types.blockchain_format.coin import Coin
from chia.types.coin_record import CoinRecord
from chia.types.coin_spend import CoinSpend
from chia.consensus.constants import ConsensusConstants
from chia.util.ints import uint8, uint16, uint32, uint64
from chia.util.byte_types import hexstr_to_bytes
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.lru_cache import LRUCache
from chia.pools.pool_puzzles import get_most_recent_singleton_coin_from_coin_spend
from .difficulty_adjustment import get_new_difficulty

from . import util, node  # For mocking.
from .record import FarmerRecord, PendingPartialRecord
from .util import error_dict, RequestMetadata, ExitWatcher, StopWatch
from .live_test_case import LiveTest, LiveStat, Level
from .node import Node
from . import pool
from .api_protocol import FarmerInfo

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

        self.all_farmer_difficulties = None
        # Another check to make sure we don't re-disitrubte coin that's already distributed.
        self.distributed_coin_hashes: Set[bytes32] = set()
        self.first_run = self.args.mode in ("test", "sim")

    async def start(self):
        await super().start()
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store, self.args)
        await self.node.start()
        if self.args.mode == 'sim':
            self.setup_mock()

        # There is always a risk of a reorg, in which case we cannot reward farmers that submitted
        # partials in that reorg. That is why we have a time delay before changing any account points.
        self.partial_confirmation_delay: int = self.pool_config["partial_confirmation_delay"]
        # After this many confirmations, a transaction is considered final and irreversible
        self.confirmation_security_threshold = self.pool_config["confirmation_security_threshold"]
        # The time window that we keep the partials and use for calculating farmer shares.
        self.partial_window_time_secs = self.pool_config["partial_window_time_mins"] * 60
        self.pool_fee = self.pool_config["pool_fee"]
        self.number_of_partials_target: int = self.pool_config["number_of_partials_target"]
        self.difficulty_time_target: int = self.pool_config["difficulty_time_target"]
        self.default_difficulty: uint64 = uint64(self.pool_config["default_difficulty"])

        await self.node.wait_for_sync(self.exit_event)
        self.all_farmer_partials = await self.store.get_all_partials(self.partial_window_time_secs)
        self.all_farmer_difficulties = await self.store.get_all_difficulties()
        self.all_harvester_ids = await self.store.get_all_harvester_ids()
        self.add_task(self.confirm_partials_loop)
        self.add_task(self.distribute_block_reward_loop)
        self.add_task(self.save_partial_loop)
        self.add_task(self.update_farmer_difficulty_loop)

        await self.test.passed()
        logging.info("Partial Processor started.")

    def setup_mock(self):
        mock.patch.object(node.Node, "get_recent_signage_point_or_eos",
                          new=self.node.get_recent_signage_point_or_eos_mock).start()

    async def confirm_partials_loop(self):
        """
        Pulls new partials from database and create check_and_confirm_partial tasks.
        """
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=10)
        while not await exit_watcher.is_set():
            try:
                # The points are based on the difficulty at the time of partial submission, not at
                # the time of confirmation.
                # Wait a few minutes to check if partial is still valid in the blockchain (no reorgs)
                start_time = self.stat.start_time()
                pending_partials, self.pending_partial_index = await self.store.get_pending_point_partials(
                    self.partial_confirmation_delay, self.pending_partial_index)
                logging.debug("Pending partials: %s, %s", len(pending_partials), self.pending_partial_index)
                if pending_partials:
                    for partial in pending_partials:
                        asyncio.create_task(self.check_and_confirm_partial(partial))
                    await self.test.passed()
                    await self.stat.add("confirm_partials_loop", start_time, count=len(pending_partials))
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def save_partial_loop(self):
        """Bulk save any checked valid and invalid partials."""
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=10)
        while not await exit_watcher.is_set():
            try:
                if self.valid_partials:
                    async with self.store.lock:
                        await self.store.confirm_partials(self.valid_partials)
                        self.valid_partials.clear()
                if self.invalid_partials:
                    async with self.store.lock:
                        await self.store.invalidate_partials(self.invalid_partials)
                        self.invalid_partials.clear()
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def update_farmer_difficulty_loop(self):
        """Periodically update farmer difficulty.

        For each farmer, get the minimum difficulty of all its harvesters.
        """
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=300, first_run=self.first_run)
        while not await exit_watcher.is_set():
            try:
                pending_new_difficulties = []
                time_now = time.time()
                for launcher_id, current_difficulty in self.all_farmer_difficulties.items():
                    recent_partials = self.all_farmer_partials.get(launcher_id, [])
                    harvester_ids = set([p[2] for p in recent_partials])
                    new_difficulties = []
                    for harvester_id in harvester_ids:
                        # Decide whether to update the difficulty.
                        partials = [p for p in recent_partials if p[2] == harvester_id]
                        partials = sorted(partials, key=lambda tup: tup[0], reverse=True)
                        partials = partials[:self.number_of_partials_target]
                        if partials:
                            # Only update the difficulty if we meet certain conditions.
                            new_difficulty = get_new_difficulty(
                                partials,
                                self.number_of_partials_target,
                                self.difficulty_time_target,
                                current_difficulty,
                                time_now,
                                self.default_difficulty,
                            )
                            new_difficulties.append(int(new_difficulty))
                    if new_difficulties and min(new_difficulties) != current_difficulty:
                        pending_new_difficulties.append((min(new_difficulties), launcher_id))

                if pending_new_difficulties:
                    await self.store.update_difficulties(pending_new_difficulties)
            except Exception as e:
                self.print_loop_error(e)
                raise e

    async def check_and_confirm_partial(self, partial: PendingPartialRecord) -> None:
        """Check the remaining verification for this partial and optionally update points."""
        try:
            start_time = self.stat.start_time()
            response = await self.node.get_recent_signage_point_or_eos(
                partial.sp_hash, partial.end_of_sub_slot)
            if response is None or response["reverted"]:
                async with self.store.lock:
                    self.invalid_partials.append(partial)
                logging.debug(f"Partial SP/EOS reverted: {partial.sp_hash}")
                return

            # Now we know that the partial came on time, but also that the signage point / EOS
            # is still in the blockchain. We need to check for double submissions.
            if self.recent_points_added.get(partial.proof_of_space_hash):
                async with self.store.lock:
                    self.invalid_partials.append(partial)
                logging.debug(f"Double signage point submitted for proof: {partial}")
                return
            self.recent_points_added.put(partial.proof_of_space_hash, uint64(1))

            # Now we need to check to see that the singleton in the blockchain is still assigned to this pool
            singleton_state_tuple: Optional[
                Tuple[CoinSpend, PoolState, bool]
            ] = await self.node.get_and_validate_singleton_state(partial.launcher_id)

            if singleton_state_tuple is None:
                async with self.store.lock:
                    self.invalid_partials.append(partial)
                logging.debug(f"Invalid singleton {partial.launcher_id}")
                return

            _, _, is_member = singleton_state_tuple
            if not is_member:
                async with self.store.lock:
                    self.invalid_partials.append(partial)
                logging.debug(f"Singleton is not assigned to this pool")
                return

            farmer_record: Optional[FarmerRecord] = await self.store.get_farmer_record(partial.launcher_id)
            if partial.pool_contract_puzzle_hash != farmer_record.p2_singleton_puzzle_hash:
                async with self.store.lock:
                    self.invalid_partials.append(partial)
                error_msg = "partial.pool_contract_puzzle_hash != farmer_record.p2_singleton_puzzle_hash"
                await self.test.failed(error_msg)
                return
            if not farmer_record.is_pool_member:
                async with self.store.lock:
                    self.invalid_partials.append(partial)
                logging.debug(f"Farmer is not a pool member.")
                return

            # Use store lock to serialize |self.all_farmer_partials| update.
            launcher_id = farmer_record.launcher_id.hex()
            harvester_id = partial.harvester_id.hex()
            async with self.store.lock:
                now_time = time.time()
                if launcher_id in self.all_farmer_partials:
                    self.all_farmer_partials[launcher_id].append(
                        (now_time, partial.points_received, harvester_id))
                else:
                    self.all_farmer_partials[launcher_id] = [
                        (now_time, partial.points_received, harvester_id)]
                self.valid_partials.append(partial)

            if launcher_id not in self.all_farmer_difficulties:
                self.all_farmer_difficulties[launcher_id] = self.default_difficulty
            if harvester_id not in self.all_harvester_ids:
                await self.store.add_harvester(launcher_id, harvester_id)
                self.all_harvester_ids.add(harvester_id)

            logging.debug(
                f"Confirmed {partial.points_received} points for farmer "
                f"{farmer_record.launcher_id}."
            )
            await self.test.passed()
            await self.stat.add("check_and_confirm_partial", start_time)
        except Exception as e:
            error_msg = self.print_loop_error(e)
            await self.test.failed(error_msg)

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
        # TODO: Reduce the number of calls to update_farmer_points.
        await self.store.update_farmer_points(point_sum_dict)
        # Clear farmer with no partials.
        async with self.store.lock:
            for k in list(self.all_farmer_partials.keys()):
                if not self.all_farmer_partials[k]:
                    del self.all_farmer_partials[k]
        return point_sum_dict, total_point

    async def distribute_block_reward_loop(self):
        """Distribute collected coin to all farmers.

        We do this in partial_processor.py because we already loaded all the partials data.

        Calculates the points of each farmer, and split the coin into XCH for each farmer
        proportionally to what they own and total pool points.
        """
        fetch_discount_watch = StopWatch(mins=30, first_run=True)
        # Here we wait awhile before distributing xch.
        # We probable don't want to distribute coin right after collecting,
        # because two coins may be back to back; and farmers may not have time
        # to earn points.
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60)
        while not await exit_watcher.is_set():
            try:
                if fetch_discount_watch.expired():
                    farmer_discounts = await self.store.get_farmer_discounts()
                # Process a single coin at a time allowing pool_service.py to pick up farmer pool reward data.
                coin = await self.store.get_collected_coin()

                # Always call to update points despite coin or no coin.
                point_sum_dict, total_point = await self.get_point_sum_and_update_partials(
                    coin is not None)

                if not coin:
                    logging.debug(f"No coin to distribute: Skipping payout.")
                    continue

                if coin.coin_hash in self.distributed_coin_hashes:
                    raise Exception("Unexpected distributed coin found.")

                pre_pool_coin_fee_amount = int(coin.amount * self.pool_fee)

                logging.info(f"Total amount claimed: {coin.amount / (10 ** 12)}")
                logging.info(f"Pre-discount pool fee coin amount (includes blockchain fee) "
                             f"{pre_pool_coin_fee_amount  / (10 ** 12)}")
                logging.info(f"Total amount to distribute: {coin.amount  / (10 ** 12)}")

                if total_point <= 0:
                    logging.info(f"No points for any farmer.")
                    continue

                start_time = self.stat.start_time()
                mojo_per_point = floor(coin.amount / total_point)
                logging.info(f"Paying out {mojo_per_point} mojo / point")

                payout_list: List(Tuple) = []
                pool_fee_total = 0
                for launcher_id, point in point_sum_dict.items():
                    if point > 0:
                        xch_payout_amount = point * mojo_per_point
                        discount = farmer_discounts.get(launcher_id, 0)
                        pool_fee = xch_payout_amount * (self.pool_fee - (discount * self.pool_fee))
                        xch_payout_amount -= pool_fee
                        pool_fee_total += pool_fee

                        share_percent = point / float(total_point) * 100
                        block_reward = FarmerInfo.BlockReward(
                            coin.confirmed_block,
                            coin.timestamp,
                            xch_payout_amount / (10 ** 12),
                            share_percent,
                            pool_fee / (10 ** 12))
                        payout_list.append((xch_payout_amount, block_reward.to_json(), launcher_id))

                        logging.debug(f"Paying farmer {xch_payout_amount}. Discounted fee: {pool_fee}.")

                logging.info(f"Total pool fee collected (after discount) (includes blockchain fee)"
                             f"{pool_fee_total  / (10 ** 12)}")
                async with self.store.lock:
                    await self.store.mark_coin_distributed(coin)
                    self.distributed_coin_hashes.add(coin.coin_hash)
                    await self.store.add_pool_fee(pool_fee_total)
                    await self.store.increment_farmer_xch(payout_list)
                    await self.store.update_pool_data("pool_point", total_point)
                    await self.test.passed()
                    # TODO: Add better test assertions here.
                    await self.stat.add("distribute_block_reward_loop", start_time,
                                        count=len(point_sum_dict))

            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)


def main():
    asyncio.run(pool.start_pool_processor(PartialProcessor))


if __name__ == "__main__":
    main()
