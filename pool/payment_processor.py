"""Send payment to farmer that reaches the payout threshold."""

import asyncio
import logging
import pathlib
import time
import traceback
from asyncio import Task
from math import floor
from typing import Dict, Optional, Set, List, Tuple, Callable

from chia.types.blockchain_format.coin import Coin
from chia.types.coin_record import CoinRecord
from chia.types.coin_spend import CoinSpend
from chia.util.bech32m import decode_puzzle_hash
from chia.consensus.constants import ConsensusConstants
from chia.util.ints import uint8, uint16, uint32, uint64
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.wallet.transaction_record import TransactionRecord

from .util import ExitWatcher
from .node import Node
from .wallet import Wallet
from .record import FarmerXchRecord, PendingPayoutRecord
from . import pool
from .live_test_case import LiveTest, LiveStat, Level


class PaymentProcessor(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(PaymentProcessor, self).__init__(blockchain_config, constants)

        # This is the list of payments that we have not sent yet, to farmers
        self.pending_payments: Optional[asyncio.Queue] = None
        self.blockchain_fee: uint64 = 0.0000000001 * (10 ** 12)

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
        self.add_task(self.create_payment_loop)
        self.add_task(self.submit_payment_loop)
        self.add_task(self.create_mojo_payment_loop)

        await self.test.passed()
        logging.info('Payment Processor started.')

    async def create_mojo_payment_loop(self):
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60)
        await self.node.wait_for_sync(self.exit_event)
        MOJO_FEES = 1
        MOJO_CONFIRMATION_SECURITY_THRESHOLD = 4
        while not await exit_watcher.is_set():
            try:
                # We wait for sync so there's no bottleneck making payments.
                await self.wallet.wait_for_sync(self.exit_event)

                mojo_payouts: List[MojoPayoutRecord] = await self.store.get_mojo_payout()
                pending_mojo_payments = []
                for mojo in mojo_payouts:
                    pending_mojo_payments.append(
                        {
                            "puzzle_hash": mojo.payout_instructions,
                            "amount": mojo.xch,
                            "id": mojo.id,
                            "label": mojo.label,
                            "launcher_id": mojo.launcher_id.hex()
                        }
                    )

                for mojo_payment in pending_mojo_payments:
                    logging.info("Submitting 1 mojo payment: %s", mojo_payment)
                    try:
                        wallet_rpc = self.wallet.get_client()
                    except ValueError as e:
                        self.print_loop_error(e)
                        continue

                    # Don't add failed payment back incase we did submit the payment.
                    transaction: TransactionRecord = await wallet_rpc.send_transaction_multi(
                        [mojo_payment], fee=MOJO_FEES
                    )

                    logging.debug(f"Mojo transaction: {transaction}")
                    peak_height = await self.node.get_peak_height()

                    fail_get_transaction_attemp = 0
                    while (
                        not transaction.confirmed
                        or not (peak_height - transaction.confirmed_at_height) > MOJO_CONFIRMATION_SECURITY_THRESHOLD
                    ):
                        start_time = self.stat.start_time()
                        try:
                            transaction = await wallet_rpc.get_transaction(transaction.name)
                        except Exception as e:
                            logging.debug("mojo fail_get_transaction_attemp: %s", fail_get_transaction_attemp)
                            logging.warning(e)
                            fail_get_transaction_attemp += 1
                            if fail_get_transaction_attemp > 3:
                                await self.store.update_mojo_payment_fail(mojo_payment["id"])
                                raise e
                            await asyncio.sleep(10)
                            continue
                        peak_height = await self.node.get_peak_height()
                        await asyncio.sleep(10)

                    await self.store.update_mojo_payment_success(mojo_payment, transaction)
                    logging.info("Successfully confirmed 1 mojo payment")

            except Exception as e:
                error_msg = self.print_loop_error(e)

    async def create_payment_loop(self):
        """Selects farmers that reach `payout_threshold` and make payments.

        Save the transactions that we should make to `amount_to_distribute`.
        """
        # TODO: Reduce this time if we have too many payments to make.
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=180)
        await self.node.wait_for_sync(self.exit_event)

        while not await exit_watcher.is_set():
            try:
                # We wait for sync so there's no bottleneck making payments.
                if not self.node.is_synced():
                    warming_msg = "Node not synced, waiting..."
                    await self.test.failed(warming_msg)
                    logging.warning(warming_msg)
                    continue

                if self.pending_payments.qsize() != 0:
                    logging.warning(f"Pending payments ({self.pending_payments.qsize()}), waiting.")
                    continue

                # TODO: Add function to follow-up with pending payment.  Retry if necessary.
                start_time = self.stat.start_time()
                batch_size = self.max_additions_per_transaction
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

                    await self.create_payout_from_pending_payouts()

                    # Get the points of each farmer, as well as payout instructions. Here a chia address is used,
                    # but other blockchain addresses can also be used.
                    farmer_xch_records: List[FarmerXchRecord
                    ] = await self.store.get_farmer_xch_and_payout_instructions(self.payout_threshold)

                    while farmer_xch_records:
                        logging.info("Starting to create payment for %s farmers.", len(farmer_xch_records))
                        duplicate_farmer_xch_records = []
                        to_send_farmer_xch_records = []
                        for farmer in farmer_xch_records:
                            if any(d for d in to_send_farmer_xch_records if d.payout_instructions == farmer.payout_instructions):
                                duplicate_farmer_xch_records.append(farmer)
                            else:
                                to_send_farmer_xch_records.append(farmer)
                        await self.create_payment_list(to_send_farmer_xch_records)
                        farmer_xch_records = duplicate_farmer_xch_records

                        await self.test.passed()
                        await self.stat.add("create_payment_loop", start_time, count=len(to_send_farmer_xch_records))
                        await self.stat.add("pending_payments", self.pending_payments.qsize())
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def create_payment_list(self, farmer_xch_records):
        for i in range(0, len(farmer_xch_records), self.max_additions_per_transaction):
            # It's ok to clear them out now, we will track payment in |payouts| table.
            farmer_batch = farmer_xch_records[i:i+self.max_additions_per_transaction]
            batch_id = await self.store.clear_farmer_xch_and_insert_payouts(farmer_batch)
            payment_list: List[Dict] = []
            for farmer in farmer_batch:
                payment_list.append({
                    "puzzle_hash": farmer.payout_instructions,
                    "amount": farmer.xch,
                    "batch_id": batch_id,
                    "launcher_id": farmer.launcher_id.hex()
                })
            await self.pending_payments.put(payment_list)

    async def create_payout_from_pending_payouts(self):
        # Create pending payouts (promo..etc).
        pending_payouts: List[PendingPayoutRecord] = await self.store.get_pending_payout()
        while pending_payouts:
            duplicate_pending_payouts = []
            to_send_pending_payouts = []
            for payout in pending_payouts:
                if any(d for d in to_send_pending_payouts if d.payout_instructions == payout.payout_instructions):
                    duplicate_pending_payouts.append(payout)
                else:
                    to_send_pending_payouts.append(payout)
            await self.create_payment_list_from_pending_payouts(to_send_pending_payouts)
            pending_payouts = duplicate_pending_payouts

    async def create_payment_list_from_pending_payouts(self, pending_payouts: List[PendingPayoutRecord]):
        for i in range(0, len(pending_payouts), self.max_additions_per_transaction):
            # It's ok to clear them out now, we will track payment in |payouts| table.
            payout_batch = pending_payouts[i:i+self.max_additions_per_transaction]
            batch_id = await self.store.update_pending_payouts(payout_batch)
            payment_list: List[Dict] = []
            for payout in payout_batch:
                payment_list.append({
                    "puzzle_hash": payout.payout_instructions,
                    "amount": payout.xch,
                    "batch_id": batch_id,
                    "launcher_id": payout.launcher_id.hex()
                })
            await self.pending_payments.put(payment_list)

    async def submit_payment_loop(self):
        """Pull payments from queue and submit payment in bulk to blockchain."""
        await self.wallet.wait_for_sync(self.exit_event)
        logging.info("Wallet synced.")
        await self.test.passed()
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=10)
        while not await exit_watcher.is_set():
            try:
                if not self.pending_payments.qsize():
                    continue
                await self.wallet.wait_for_sync(self.exit_event)
                payment_targets = self.pending_payments.get_nowait()
                total_xch = sum([f["amount"] for f in payment_targets]) / (10 ** 12)
                logging.info("Submitting %s payments of %s XCH:", len(payment_targets), total_xch)

                start_time = self.stat.start_time()

                try:
                    wallet_rpc = self.wallet.get_client()
                except ValueError as e:
                    error_msg = self.print_loop_error(e)
                    await self.test.failed(error_msg)
                    await self.pending_payments.put(payment_targets)
                    continue

                # Don't add failed payment back incase we did submit the payment.
                transaction: TransactionRecord = await wallet_rpc.send_transaction_multi(
                    payment_targets, fee=self.blockchain_fee
                )

                await self.stat.add("submit_payment_loop.send_transaction_multi", start_time)

                logging.debug(f"Transaction: {transaction}")
                peak_height = await self.node.get_peak_height()

                fail_get_transaction_attemp = 0
                while (
                    not transaction.confirmed
                    or not (peak_height - transaction.confirmed_at_height) > self.confirmation_security_threshold
                ):
                    start_time = self.stat.start_time()
                    try:
                        transaction = await wallet_rpc.get_transaction(transaction.name)
                    except Exception as e:
                        logging.debug("fail_get_transaction_attemp: %s", fail_get_transaction_attemp)
                        logging.warning(e)
                        fail_get_transaction_attemp += 1
                        if fail_get_transaction_attemp > 3:
                            raise e
                        await asyncio.sleep(10)
                        continue
                    peak_height = await self.node.get_peak_height()
                    logging.debug(f"Waiting for transaction to obtain {self.confirmation_security_threshold} confirmations")
                    if not transaction.confirmed:
                        logging.debug(f"Not confirmed. In mempool? {transaction.is_in_mempool()}")
                        logging.debug(f"Transaction: {transaction}")
                    else:
                        logging.debug(f"Confirmations: {peak_height - transaction.confirmed_at_height}")
                    await self.stat.add("submit_payment_loop.get_transaction", start_time, count=len(payment_targets))
                    await asyncio.sleep(20)

                await self.store.update_payment_status(payment_targets, transaction)
                logging.info("Successfully confirmed %s payments.", len(payment_targets))
                await self.test.passed()

            except Exception as e:
                # TODO(pool): retry transaction if failed.
                if payment_targets:
                    await self.store.update_failed_payment_status(payment_targets)
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)


def main():
    asyncio.run(pool.start_pool_processor(PaymentProcessor))


if __name__ == "__main__":
    main()
