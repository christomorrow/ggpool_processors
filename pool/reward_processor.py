"""Collect coins from farmer winning block."""

import asyncio
import logging
import os
import pathlib
import time
import traceback
from asyncio import Task
from math import floor
from typing import Dict, Optional, Set, List, Tuple, Callable
import pprint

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
from chia.full_node.signage_point import SignagePoint
from chia.types.end_of_slot_bundle import EndOfSubSlotBundle
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.lru_cache import LRUCache
from chia.util.chia_logging import initialize_logging
from chia.wallet.transaction_record import TransactionRecord
from chia.pools.pool_puzzles import get_most_recent_singleton_coin_from_coin_spend
from chia.types.spend_bundle import SpendBundle

from .record import FarmerRecord, PendingPartialRecord
from .util import error_dict, RequestMetadata, update_json_file, ExitWatcher, StopWatch
from .live_test_case import LiveTest, LiveStat, Level
from .node import Node
from . import pool
from .tools import discord_bot

from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.util.config import load_config
from .wallet import Wallet


class RewardProcessor(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(RewardProcessor, self).__init__(blockchain_config, constants)

        # These are the phs that we want to look for on chain, that we can claim to our pool
        self.scan_p2_singleton_puzzle_hashes: Set[bytes32] = set()

        # The exact amount we expect to collect for each block win.
        self.pool_coin_portion_to_collect = 1.75 * (10**12)

        # Coin discovered but waiting for confirmation.
        self.pending_coin_records = {}

        # Coin hash we successfully collected.
        self.collected_coin_hashes = set()

        self.block_claim_fee: uint64 = uint64(self.pool_config.get("block_claim_fee", 0))

        self.pending_collected_coins = {}

        self.claim_fee = 0.0000000001 * (10**12)  # 100 mojos.

    async def start(self):
        await super().start()
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store, self.args)
        self.wallet = Wallet(
            self.blockchain_config,
            self.pool_config,
            self.store,
            self.pool_config["wallet_fingerprint"],
            self.pool_config["wallet_id"])
        await self.node.start()
        await self.wallet.start()

        # Using wallet 3844841818 for staging.
        # This is where the block rewards will get paid out to. The pool needs to support this
        # address forever, since the farmers will encode it into their singleton on the blockchain.
        self.default_target_puzzle_hash: bytes32 = bytes32(decode_puzzle_hash(self.pool_config["default_target_address"]))

        # Don't scan anything before this height, for efficiency (for example pool start date)
        last_win_block_num = await self.store.get_last_win_block_number()
        self.scan_start_height: uint32 = uint32(last_win_block_num or self.pool_config["scan_start_height"]) + 1

        # After this many confirmations, a transaction is considered final and irreversible
        # TODO: Add node check confirmation.
        # TODO: Add wallet check confirmation.
        # This number is lower to make sure we absorb.
        self.height_to_wait_to_coin_absorb = self.pool_config["height_to_wait_to_coin_absorb"]

        self.add_task(self.get_pay_to_singleton_phs_loop)
        self.add_task(self.collect_pool_rewards_loop)
        await self.test.passed()
        logging.info('Reward Processor started.')

    async def collect_pool_rewards_loop(self):
        """
        Iterates through the blockchain, looking for pool rewards, and claims them, creating a
        transaction to the pool's puzzle_hash.
        """
        print_info_watch = StopWatch(mins=1, first_run=True)
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=15)
        while not await exit_watcher.is_set():
            try:
                if not self.node.is_synced():
                    continue

                coin_collected = 0
                start_time = self.stat.start_time()
                rpc = self.node.get_client()
                peak_height = await rpc.get_peak_height()

                # Only get puzzle hashes with a minimum number of confirmations to avoid reorg issues.
                coin_records: List[CoinRecord] = await rpc.get_coin_records_by_puzzle_hashes(
                    self.scan_p2_singleton_puzzle_hashes,
                    include_spent_coins=False,
                    start_height=self.scan_start_height,
                )
                found_block_heights = [cr.confirmed_block_index for cr in coin_records]

                if print_info_watch.expired() or found_block_heights:
                    logging.info(
                        f"Scanning {len(self.scan_p2_singleton_puzzle_hashes)} farmers for block rewards "
                        f"from {self.scan_start_height} to {peak_height}. "
                        f"Found: {len(coin_records)} at heights: {found_block_heights}."
                    )

                ph_to_amounts: Dict[bytes32, int] = {}
                ph_to_coins: Dict[bytes32, List[CoinRecord]] = {}
                not_buried_amounts = 0
                for cr in coin_records:
                    if cr.coin.get_hash() in self.collected_coin_hashes:
                        logging.info(f"Coin %s already collected, ignoring.")
                        continue
                    if not cr.coinbase:
                        logging.info(f"None coinbase coin: {cr.coin}, ignoring.")
                        continue

                    # Wait for enough confirmation before collecting.
                    if cr.confirmed_block_index > peak_height - self.height_to_wait_to_coin_absorb:
                        not_buried_amounts += cr.coin.amount
                        continue

                    if cr.coin.puzzle_hash not in ph_to_amounts:
                        ph_to_amounts[cr.coin.puzzle_hash] = 0
                        ph_to_coins[cr.coin.puzzle_hash] = []
                    ph_to_amounts[cr.coin.puzzle_hash] += cr.coin.amount
                    ph_to_coins[cr.coin.puzzle_hash].append(cr)

                    logging.debug("coin_records amount %s %s", cr.coin.amount, cr.coin.amount == self.pool_coin_portion_to_collect)
                    logging.debug("coin_records pending %s",  cr.coin.get_hash() in self.pending_coin_records)
                    if (cr.coin.amount == self.pool_coin_portion_to_collect
                        and cr.coin.get_hash() not in self.pending_coin_records):
                        logging.info("reward_processor coin hash %s", cr.coin.get_hash().hex())
                        await self.store.add_coin_to_be_collected(cr)
                        self.pending_coin_records[cr.coin.get_hash()] = cr

                # For each p2sph, get the FarmerRecords.
                farmer_records = await self.store.get_farmer_records_for_p2_singleton_phs(
                    set(ph for ph in ph_to_amounts.keys())
                )

                # For each singleton, create, submit, and save a claim transaction.
                claimable_amounts = 0
                not_claimable_amounts = 0
                for farmer in farmer_records:
                    if farmer.is_pool_member:
                        claimable_amounts += ph_to_amounts[farmer.p2_singleton_puzzle_hash]
                    else:
                        not_claimable_amounts += ph_to_amounts[farmer.p2_singleton_puzzle_hash]

                if len(coin_records) > 0:
                    logging.info(f"Claimable amount: {claimable_amounts / (10**12)}")
                    logging.info(f"Not claimable amount: {not_claimable_amounts / (10**12)}")
                    logging.info(f"Pending confirmation amounts: {not_buried_amounts / (10**12)}")
                    logging.info(f"farmer_records count: {len(farmer_records)}")
                    logging.debug(coin_records)

                for farmer in farmer_records:
                    logging.debug("farmer_records %s", farmer)
                    if farmer.is_pool_member:
                        singleton_tip: Optional[Coin] = get_most_recent_singleton_coin_from_coin_spend(
                            farmer.singleton_tip
                        )
                        if singleton_tip is None:
                            logging.debug("singleton_tip is None")
                            continue

                        # This is not the coin_spend.  This coin is to verify farmer founded block is available
                        # for pool to absorb.
                        singleton_coin_record: Optional[
                            CoinRecord
                        ] = await rpc.get_coin_record_by_name(singleton_tip.name())
                        if singleton_coin_record is None:
                            logging.debug("singleton_coin_record is None: %s", singleton_tip.name())
                            continue

                        if singleton_coin_record.spent:
                            # Note: for simulation, farmer must still be a member of pool, otherwise coin = spent.
                            logging.warning(
                                f"Singleton coin {singleton_coin_record.coin.name()} height {singleton_coin_record.confirmed_block_index} is spent, will "
                                f"not claim rewards"
                            )
                            continue

                        try:
                            wallet_rpc = self.wallet.get_client()
                        except ValueError as e:
                            # If wallet is connected and wallet is synced.
                            wallet_rpc = None

                        spend_bundle = await rpc.create_absorb_transaction(
                            farmer,
                            ph_to_coins[farmer.p2_singleton_puzzle_hash],
                            self.constants.GENESIS_CHALLENGE,
                            self.claim_fee,
                            self.default_target_puzzle_hash,
                            wallet_rpc
                        )
                        if spend_bundle is None:
                            logging.debug("spend_bundle is None")
                            continue

                        push_tx_response: Dict = await rpc.push_tx(spend_bundle)
                        if push_tx_response["status"] == "SUCCESS":
                            self.scan_start_height = peak_height + 1
                            logging.info(f"Submitted transaction successfully: {spend_bundle.name().hex()}")
                            for coin_spend in spend_bundle.coin_spends:
                                if coin_spend.coin.amount == self.pool_coin_portion_to_collect:

                                    coin_record = None
                                    coin_hash = coin_spend.coin.get_hash()
                                    if coin_spend.coin.get_hash() in self.pending_coin_records:
                                        coin_record = self.pending_coin_records[coin_hash]
                                        del self.pending_coin_records[coin_hash]
                                        self.collected_coin_hashes.add(coin_hash)
                                    else:
                                        logging.error("Coin hash %s not found in pending_coin_records: %s", coin_spend.coin.get_hash(), self.pending_coin_records)

                                    confirmed_block_index = coin_record.confirmed_block_index if coin_record else singleton_coin_record.confirmed_block_index
                                    await self.store.update_collected_coin(
                                        coin_spend.coin, True, farmer.launcher_id, confirmed_block_index)

                                    debug_coin = {
                                        "amount": coin_spend.coin.amount,
                                        "puzzle_hash": coin_spend.coin.puzzle_hash,
                                        "parent_coin_info": coin_spend.coin.parent_coin_info,
                                        "launcher_id": farmer.launcher_id,
                                        "singleton_coin_record.confirmed_block_index": singleton_coin_record.confirmed_block_index,
                                        "coin_record": coin_record.confirmed_block_index if coin_record else 0
                                    }
                                    logging.debug(f"Collected coin: {debug_coin}")
                                    coin_collected += 1

                                    # Uncomment to enable for collecting coin data for each farmer.
                                    #self.collect_test_coin(farmer, spend_bundle)

                                    webhook_url = os.getenv("GGPOOL_DISCORD_STAGING_WEBHOOK")
                                    if self.args.mode == "prod":
                                        webhook_url = (
                                            os.getenv("GGPOOL_DISCORD_WEBHOOK")
                                            or self.pool_config.get("discord_block_win_webhook")
                                        )
                                    account_info = await self.store.get_bare_account_info(farmer.launcher_id.hex())
                                    await discord_bot.send_block_win(
                                        webhook_url,
                                        confirmed_block_index,
                                        farmer.launcher_id.hex(),
                                        account_info
                                    )

                            await self.test.passed()
                        else:
                            error_msg = f"Error submitting transaction: {push_tx_response}"
                            await self.test.failed(error_msg)
                            logging.error(error_msg)

                if coin_collected:
                    await self.stat.add("collect_pool_rewards_loop", start_time, count=coin_collected)
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def get_pay_to_singleton_phs_loop(self):
        """Periodically checks database for new farmer singleton puzzle hashes.

        These are hashes from new farmers joining the pool.
        """
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=300, first_run=True)
        while not await exit_watcher.is_set():
            try:
                start_time = self.stat.start_time()
                self.scan_p2_singleton_puzzle_hashes = await self.store.get_pay_to_singleton_phs()
                await self.stat.add("get_pay_to_singleton_phs_loop", start_time,
                                    count=len(self.scan_p2_singleton_puzzle_hashes), level=Level.BASIC)
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    def collect_test_coin(self, farmer: FarmerRecord, spend_bundle: SpendBundle):
        sample_spend_bundle = {
            "p2_singleton_puzzle_hash": farmer.p2_singleton_puzzle_hash.hex(),
            "spend_bundle": spend_bundle.to_json_dict(),
            "available": ""
        }
        update_json_file("test_coins.json", sample_spend_bundle, is_update=False)


def main():
    asyncio.run(pool.start_pool_processor(RewardProcessor))


if __name__ == "__main__":
    main()
