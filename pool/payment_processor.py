"""Send payment to farmer that reaches the payout threshold."""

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
from chia.rpc.full_node_rpc_client import FullNodeRpcClient
from chia.full_node.signage_point import SignagePoint
from chia.types.end_of_slot_bundle import EndOfSubSlotBundle
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.chia_logging import initialize_logging
from chia.wallet.transaction_record import TransactionRecord
from chia.pools.pool_puzzles import get_most_recent_singleton_coin_from_coin_spend

from .store.abstract import AbstractPoolStore
from .store.mysql_store import MySqlPoolStore
from .record import FarmerRecord, PendingPartialRecord, FarmerPointRecord
from .util import error_dict, RequestMetadata
from .node import Node
from .wallet import Wallet
from . import pool
from .live_test_case import LiveTest, LiveStat, Level


class PaymentProcessor(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(PaymentProcessor, self).__init__(blockchain_config, constants)

        # This is the list of payments that we have not sent yet, to farmers
        self.pending_payments: Optional[asyncio.Queue] = None

        # Tasks (infinite While loops) for different purposes
        self.create_payment_loop_task: Optional[asyncio.Task] = None
        self.submit_payment_loop_task: Optional[asyncio.Task] = None
        self.distribute_block_reward_loop_task: Optional[asyncio.Task] = None
        self.blockchain_fee: uint64 = 0.00001 * (10 ** 12)

    async def start(self):
        await super().start()
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store)
        self.wallet = Wallet(self.blockchain_config, self.pool_config)
        self.test = LiveTest("PaymentProcessor", self.store, self.pool_config)
        self.stat = LiveStat("PaymentProcessor", self.store, self.pool_config)
        await self.test.start()
        await self.stat.start()
        await self.node.start()
        await self.wallet.start()

        # The pool fees will be sent to this address. This MUST be on a different key than the
        # target_puzzle_hash, otherwise, the fees will be sent to the users. Using 690783650
        self.pool_fee_puzzle_hash: bytes32 = bytes32(decode_puzzle_hash(self.pool_config["pool_fee_address"]))
        # After this many confirmations, a transaction is considered final and irreversible
        self.confirmation_security_threshold = self.pool_config["confirmation_security_threshold"]
        # We will not make transactions with more targets than this, to ensure our transaction gets
        # into the blockchain faster.
        self.max_additions_per_transaction = self.pool_config["max_additions_per_transaction"]
        self.pool_fee_payout_threshold = self.pool_config["pool_fee_payout_threshold"] * (10**12)
        self.payout_threshold: uint64 = self.pool_config["payout_threshold"] * (10**12)

        self.pending_payments = asyncio.Queue()
        # These 3 needs to be serialized since they modify farmer.xch.
        self.create_payment_loop_task = asyncio.create_task(self.create_payment_loop())  # Node.
        self.submit_payment_loop_task = asyncio.create_task(self.submit_payment_loop())  # Node.

        await self.test.passed()
        logging.info('Payment Processor started.')

    async def stop(self):
        if self.create_payment_loop_task is not None:
            self.create_payment_loop_task.cancel()
        if self.submit_payment_loop_task is not None:
            self.submit_payment_loop_task.cancel()

        await self.node.stop()
        await self.wallet.stop()
        await self.test.stop()
        await self.stat.stop()
        await super().stop()
        logging.info('Payment Processor stopped.')

    async def create_payment_loop(self):
        """
        Selects farmers that reach `payout_threshold` and make payments.
        Save the transactions that we should make to `amount_to_distribute`.
        """
        payment_interval = 60
        while True:
            try:
                # We wait for sync so there's no bottleneck making payments.
                if not self.node.blockchain_state["sync"]["synced"]:
                    warming_msg = "Node not synced, waiting..."
                    await self.test.failed(warming_msg)
                    logging.warning(warming_msg)
                    await asyncio.sleep(10)
                    continue

                if self.pending_payments.qsize() != 0:
                    logging.warning(f"Pending payments ({self.pending_payments.qsize()}), waiting.")
                    await asyncio.sleep(5)
                    continue

                logging.info("Starting to create payment")

                # TODO: Add function to follow-up with pending payment.  Retry if necessary.
                start_time = self.stat.start_time()
                async with self.store.lock:

                    # Make pool fee payout in a separate spend bundle so it can't be easily tracked.
                    pool_fee_amount, pool_fee_id = await self.store.get_pool_fee_payment(
                        self.pool_fee_payout_threshold)
                    if pool_fee_amount:
                        await self.pending_payments.put([{
                            "puzzle_hash": self.pool_fee_puzzle_hash,
                            "amount": pool_fee_amount - self.blockchain_fee,
                            "pool_fee_id": pool_fee_id
                        }])

                    # Get the points of each farmer, as well as payout instructions. Here a chia address is used,
                    # but other blockchain addresses can also be used.
                    farmer_xch_records: List[FarmerXchRecord
                    ] = await self.store.get_farmer_xch_and_payout_instructions(self.payout_threshold)
                    if farmer_xch_records:
                        batch_size = self.max_additions_per_transaction
                        for i in range(0, len(farmer_xch_records), batch_size):
                            # It's ok to clear them out now, we will track payment in |payouts| table.
                            farmer_batch = farmer_xch_records[i:i+batch_size]
                            batch_id = await self.store.clear_farmer_xch_and_insert_payouts(farmer_batch)
                            payment_list: List[Dict] = []
                            for farmer in farmer_batch:
                                payment_list.append({
                                    "puzzle_hash": farmer.payout_instructions,
                                    "amount": farmer.xch - self.blockchain_fee,
                                    "batch_id": batch_id
                                })
                            await self.pending_payments.put(payment_list)

                        await self.test.passed()
                        await self.stat.add("create_payment_loop", start_time, count=len(farmer_xch_records))
                        await self.stat.add("pending_payments", self.pending_payments.qsize())

                await asyncio.sleep(payment_interval)
            except asyncio.CancelledError:
                logging.info("Cancelled create_payments_loop, closing.")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                error_msg = f"Unexpected error in create_payments_loop: {e} {error_stack}"
                await self.test.failed(error_msg)
                logging.error(error_msg)
                await asyncio.sleep(payment_interval)

    async def wait_for_wallet_sync(self):
        while True:
            await self.wallet.log_in_and_skip()
            if self.node.blockchain_state["sync"]["synced"] and self.wallet.synced:
                return
            logging.info("Waiting for wallet to be synced...")
            await asyncio.sleep(60)

    async def submit_payment_loop(self):
        """Pull payments from queue and submit payment in bulk to blockchain."""
        await self.wait_for_wallet_sync()
        logging.info("Wallet synced.")
        await self.test.passed()
        while True:
            try:
                peak_height = self.node.blockchain_state["peak"].height
                await self.wait_for_wallet_sync()

                payment_targets = await self.pending_payments.get()
                assert len(payment_targets) > 0

                logging.info(f"Submitting a payment: {payment_targets}")

                try:
                    start_time = self.stat.start_time()
                    transaction: TransactionRecord = await self.wallet.rpc_client.send_transaction_multi(
                        self.wallet.id, payment_targets, fee=self.blockchain_fee
                    )
                    await self.stat.add("submit_payment_loop.send_transaction_multi", start_time)
                except ValueError as e:
                    error_msg = f"Error making payment: {e}"
                    await self.test.failed(error_msg)
                    logging.error(error_msg)
                    await asyncio.sleep(10)
                    await self.pending_payments.put(payment_targets)
                    continue

                logging.debug(f"Transaction: {transaction}")

                while (
                    not transaction.confirmed
                    or not (peak_height - transaction.confirmed_at_height) > self.confirmation_security_threshold
                ):
                    start_time = self.stat.start_time()
                    transaction = await self.wallet.rpc_client.get_transaction(self.wallet.id, transaction.name)
                    peak_height = self.node.blockchain_state["peak"].height
                    logging.info(f"Waiting for transaction to obtain {self.confirmation_security_threshold} confirmations")
                    if not transaction.confirmed:
                        logging.info(f"Not confirmed. In mempool? {transaction.is_in_mempool()}")
                    else:
                        logging.info(f"Confirmations: {peak_height - transaction.confirmed_at_height}")
                    await self.stat.add("submit_payment_loop.get_transaction", start_time, count=len(payment_targets))
                    await asyncio.sleep(10)

                await self.store.update_payment_status(payment_targets, True, transaction.confirmed_at_height)
                logging.info(f"Successfully confirmed payments {payment_targets}")
                await self.test.passed()

            except asyncio.CancelledError:
                logging.info("Cancelled submit_payment_loop, closing")
                return
            except Exception as e:
                # TODO(pool): retry transaction if failed.
                await self.store.update_payment_status(payment_targets, False)
                error_msg = f"Unexpected error in submit_payment_loop: {e}"
                await self.test.failed(error_msg)
                logging.error(error_msg)
                await asyncio.sleep(10)


def main():
    try:
        asyncio.run(pool.start_pool_processor(PaymentProcessor))
    except KeyboardInterrupt:
        asyncio.run(pool.stop())


if __name__ == "__main__":
    main()
