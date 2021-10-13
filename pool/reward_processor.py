"""Collect coins from farmer winning block."""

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

from .store.abstract import AbstractPoolStore
from .store.sqlite_store import SqlitePoolStore
from .store.mysql_store import MySqlPoolStore
from .record import FarmerRecord, PendingPartialRecord, FarmerPointRecord
from .util import error_dict, RequestMetadata, update_json_file
from .live_test_case import LiveTest, LiveStat, Level
from .node import Node
from . import node  # For mocking.
from . import pool

from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.util.config import load_config


class RewardProcessor(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(RewardProcessor, self).__init__(blockchain_config, constants)
        # Indexes of last fetched database rows.
        self.phs_latest_index = 0

        # These are the phs that we want to look for on chain, that we can claim to our pool
        self.scan_p2_singleton_puzzle_hashes: Set[bytes32] = set()

        # The exact amount we expect to collect for each block win.
        self.pool_coin_portion_to_collect = 1.75 * (10**12)

        self.discovered_coin_hashes: Set[bytes32] = set()
        self.collect_pool_rewards_loop_task: Optional[asyncio.Task] = None
        self.get_pay_to_singleton_phs_task: Optional[asyncio.Task] = None

    async def start(self):
        await super().start()
        self.test = LiveTest("RewardProcessor", self.store, self.pool_config)
        self.stat = LiveStat("RewardProcessor", self.store, self.pool_config)
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store, self.args)
        await self.test.start()
        await self.stat.start()
        await self.node.start()
        if self.args.mode == 'sim':
            self.setup_mock()

        # Don't scan anything before this height, for efficiency (for example pool start date)
        self.scan_start_height: uint32 = uint32(self.pool_config["scan_start_height"])

        # Interval for scanning and collecting the pool rewards
        self.collect_pool_rewards_interval = self.pool_config["collect_pool_rewards_interval"]

        # After this many confirmations, a transaction is considered final and irreversible
        self.confirmation_security_threshold = self.pool_config["confirmation_security_threshold"]

        # This is where the block rewards will get paid out to. The pool needs to support this
        # address forever, since the farmers will encode it into their singleton on the blockchain.
        # WARNING: the default pool code completely spends this wallet and distributes it to users,
        # do don't put any additional funds in here that you do not want to distribute. Even if the
        # funds are in a different address than this one, they WILL be spent by this code! So only
        # put funds that you want to distribute to pool members here.
        self.default_target_puzzle_hash: bytes32 = bytes32(decode_puzzle_hash(
            self.pool_config["default_target_address"]))

        self.get_pay_to_singleton_phs_task = asyncio.create_task(self.get_pay_to_singleton_phs_loop())
        self.collect_pool_rewards_loop_task = asyncio.create_task(self.collect_pool_rewards_loop())
        await self.test.passed()
        logging.info('Reward Processor started.')

    async def stop(self):
        await self.node.stop()
        await self.test.stop()
        await self.stat.stop()
        if self.collect_pool_rewards_loop_task is not None:
            self.collect_pool_rewards_loop_task.cancel()
        await super().stop()
        logging.info('Reward Processor stopped.')

    def setup_mock(self):
        mock.patch.object(node.Node, 'get_coin_records_by_puzzle_hashes',
                          new=self.node.get_coin_records_by_puzzle_hashes_mock).start()
        mock.patch.object(node.Node, 'create_absorb_transaction',
                          new=self.node.create_absorb_transaction_mock).start()
        mock.patch.object(node.Node, 'push_tx', new=self.node.push_tx_mock).start()

    async def collect_pool_rewards_loop(self):
        """
        Iterates through the blockchain, looking for pool rewards, and claims them, creating a
        transaction to the pool's puzzle_hash.
        """
        while True:
            try:
                if not self.node.blockchain_state["sync"]["synced"]:
                    await asyncio.sleep(60)
                    continue
                coin_collected = 0

                start_time = self.stat.start_time()
                scan_phs: List[bytes32] = list(self.scan_p2_singleton_puzzle_hashes)
                peak_height = self.node.blockchain_state["peak"].height

                # Only get puzzle hashes with a minimum number of confirmations to avoid reorg issues.
                coin_records: List[CoinRecord] = await self.node.get_coin_records_by_puzzle_hashes(
                    scan_phs,
                    include_spent_coins=False,
                    start_height=self.scan_start_height,
                )
                logging.info(
                    f"Scanning for block rewards from {self.scan_start_height} to {peak_height}. "
                    f"Found: {len(coin_records)}"
                )
                ph_to_amounts: Dict[bytes32, int] = {}
                ph_to_coins: Dict[bytes32, List[CoinRecord]] = {}
                not_buried_amounts = 0
                for cr in coin_records:
                    if not cr.coinbase:
                        logging.info(f"None coinbase coin: {cr.coin}, ignoring")
                        continue

                    # Wait for enough confirmation before collecting.
                    if cr.confirmed_block_index > peak_height - self.confirmation_security_threshold:
                        not_buried_amounts += cr.coin.amount
                        continue
                    if cr.coin.puzzle_hash not in ph_to_amounts:
                        ph_to_amounts[cr.coin.puzzle_hash] = 0
                        ph_to_coins[cr.coin.puzzle_hash] = []
                    ph_to_amounts[cr.coin.puzzle_hash] += cr.coin.amount
                    ph_to_coins[cr.coin.puzzle_hash].append(cr)

                    if (cr.coin.amount == self.pool_coin_portion_to_collect
                        and cr.coin.get_hash() not in self.discovered_coin_hashes):
                        print('reward_processor:', cr.coin.get_hash().hex())
                        await self.store.add_coin_to_be_collected(cr)
                        self.discovered_coin_hashes.add(cr.coin.get_hash())

                # For each p2sph, get the FarmerRecords.
                farmer_records = await self.store.get_farmer_records_for_p2_singleton_phs(
                    set(ph for ph in ph_to_amounts.keys())
                )

                # For each singleton, create, submit, and save a claim transaction.
                claimable_amounts = 0
                not_claimable_amounts = 0
                for rec in farmer_records:
                    if rec.is_pool_member:
                        claimable_amounts += ph_to_amounts[rec.p2_singleton_puzzle_hash]
                    else:
                        not_claimable_amounts += ph_to_amounts[rec.p2_singleton_puzzle_hash]

                if len(coin_records) > 0:
                    logging.info(f"Claimable amount: {claimable_amounts / (10**12)}")
                    logging.info(f"Not claimable amount: {not_claimable_amounts / (10**12)}")
                    logging.info(f"Not buried amounts: {not_buried_amounts / (10**12)}")

                for rec in farmer_records:
                    if rec.is_pool_member:
                        singleton_tip: Optional[Coin] = get_most_recent_singleton_coin_from_coin_spend(
                            rec.singleton_tip
                        )
                        if singleton_tip is None:
                            continue

                        # This is not the coin_spend.  This coin is to verify farmer founded block is available
                        # for pool to absorb.
                        singleton_coin_record: Optional[
                            CoinRecord
                        ] = await self.node.rpc_client.get_coin_record_by_name(singleton_tip.name())
                        if singleton_coin_record is None:
                            continue
                        if singleton_coin_record.spent:
                            logging.warning(
                                f"Singleton coin {singleton_coin_record.coin.name()} is spent, will "
                                f"not claim rewards"
                            )
                            continue

                        spend_bundle = await self.node.create_absorb_transaction(
                            rec,
                            self.node.blockchain_state["peak"].height,
                            ph_to_coins[rec.p2_singleton_puzzle_hash],
                            self.constants.GENESIS_CHALLENGE,
                        )

                        # Enable for collecting spend_bundle for each farmer (for simulation only).
                        #sample_spend_bundle = {
                        #    rec.p2_singleton_puzzle_hash: "spend_bundle": spend_bundle.to_json_dict()
                        #}
                        #update_json_file("sample_spend_bundle", sample_spend_bundle, is_update=True)

                        if spend_bundle is None:
                            continue

                        push_tx_response: Dict = await self.node.push_tx(spend_bundle)
                        if push_tx_response["status"] == "SUCCESS":
                            for coin_spend in spend_bundle.coin_spends:
                                if coin_spend.coin.amount == self.pool_coin_portion_to_collect:

                                    await self.store.update_collected_coin(coin_spend.coin, True)

                                    logging.info(f"Collected coin: {coin_spend}")
                                    coin_collected += 1
                                else:
                                    logging.info(f"Collected coin (not tracked): {coin_spend}")
                            await self.test.passed()
                            logging.info(f"Submitted transaction successfully: {spend_bundle.name().hex()}")
                        else:
                            error_msg = f"Error submitting transaction: {push_tx_response}"
                            await self.test.failed(error_msg)
                            logging.error(error_msg)

                if coin_collected:
                    await self.stat.add("collect_pool_rewards_loop", start_time, count=coin_collected)

                await asyncio.sleep(self.collect_pool_rewards_interval)
            except asyncio.CancelledError:
                logging.info("Cancelled collect_pool_rewards_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                erro_msg = f"Unexpected error in collect_pool_rewards_loop: {e} {error_stack}"
                await self.test.failed(erro_msg)
                logging.error(erro_msg)
                await asyncio.sleep(self.collect_pool_rewards_interval)

    async def get_pay_to_singleton_phs_loop(self):
        """
        Periodically checks database for new singleton puzzle hashes.
        """
        while True:
            try:
                start_time = self.stat.start_time()
                new_puzzle_hashes, self.phs_latest_index = await self.store.get_pay_to_singleton_phs(
                    self.phs_latest_index)
                if new_puzzle_hashes:
                    self.scan_p2_singleton_puzzle_hashes.update(new_puzzle_hashes)
                    await self.test.passed()
                    await self.stat.add("get_pay_to_singleton_phs_loop", start_time,
                                        count=len(new_puzzle_hashes), level=Level.BASIC)
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                logging.info("Cancelled get_pay_to_singleton_phs_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                error_msg = f"Unexpected error in get_pay_to_singleton_phs_loop: {e} {error_stack}"
                await self.test.failed(error_msg)
                logging.error(error_msg)
                await asyncio.sleep(1)


def main():
    try:
        asyncio.run(pool.start_pool_processor(RewardProcessor))
    except KeyboardInterrupt:
        asyncio.run(pool.stop())


if __name__ == "__main__":
    main()
