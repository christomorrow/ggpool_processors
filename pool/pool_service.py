"""Private pool REST service

This class:
  1. Provides tools for our services to pull information, e.g. admin dashboard.
  2. Manage backup node/wallet database.
  3. Clear old records from database.
"""

import asyncio
import logging
import os
import ssl
import time
import traceback
from typing import Dict, Callable, Optional
import yaml

from chia.util.hash import std_hash
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.consensus.constants import ConsensusConstants
from chia.util.json_util import obj_to_response
from chia.util.ints import uint8, uint64, uint32
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.config import load_config

from .node import Node
from .wallet import Wallet
from .util import error_response, allow_cors, RequestMetadata, ExitWatcher
from .live_test_case import LiveTest, LiveStat, Level
from . import pool


class PoolService(pool.Pool):

    async def start(self):
        await super().start()
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store)
        self.wallet = Wallet(self.blockchain_config, self.pool_config, self.store)
        await self.node.start()
        await self.wallet.start()
        self.add_task(self.wallet_report_loop)
        self.add_task(self.clean_database_loop)
        self.add_task(self.computer_farmer_luck_loop)
        await self.test.passed()
        logging.info('PoolService started.')

    async def wallet_report_loop(self):
        """Periodically report wallet account."""
        await asyncio.sleep(10)  # Wait a little for wallet client to spin up.
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=900)  # Every 15 minutes.
        while not await exit_watcher.is_set():
            try:
                await self.wait_for_wallet_sync()
                response = await self.wallet.get_wallet_balance()
                await self.store.update_pool_data('wallet_balance', json_data=response)
                logging.info("Wallet balance:", response)
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def clean_database_loop(self):
        """Periodically clean database."""
        # TODO: switch first_run=False.
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60*24, first_run=True) # Every day.
        while not await exit_watcher.is_set():
            try:
                await self.store.delete_stale_data()
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def computer_farmer_luck_loop(self):
        """Periodically computer farmer luck and update database."""
        # TODO: switch first_run=False.
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=3600, first_run=True) # Every hour.
        while not await exit_watcher.is_set():
            try:
                pass
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def wait_for_wallet_sync(self):
        while not self.exit_event.is_set():
            if self.wallet.is_synced():
                return
            logging.info("Waiting for wallet to be synced...")
            await asyncio.sleep(3)


def main():
    asyncio.run(pool.start_pool_processor(PoolService))


if __name__ == "__main__":
    main()
