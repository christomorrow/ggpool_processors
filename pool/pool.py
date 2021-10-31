"""Base class for pool processors."""

import os
import asyncio
import yaml
import logging
import pathlib
import argparse
from multiprocessing import Queue
import logging_loki
import re
import socket
import traceback
import inspect
from pathlib import Path

from typing import Dict, Optional, Set, List, Tuple, Callable, Type

from .store.mysql_store import MySqlPoolStore
from .live_test_case import Level

from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.chia_logging import initialize_logging
from chia.consensus.constants import ConsensusConstants
from chia.util.config import load_config
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from .util import deep_update, ExitSignal, StopWatch, ExitWatcher
from . import loki_logger
from .live_test_case import LiveTest, LiveStat, Level

command_args = None
parser = argparse.ArgumentParser(description='Run pool processor.')
parser.add_argument('--mode', type=str, default="test", choices=["test", "sim", "prod"],
                    nargs='?', help='Mode to run.  Default None for test mode.')


class Pool:

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        self.blockchain_config = blockchain_config
        self.constants = constants
        self.store = MySqlPoolStore(db_name='chia')
        self.hostname = socket.gethostname()
        self.exit_event = asyncio.Event()
        self.tasks = []
        self.node = None
        self.wallet = None
        self.update_progress_watch = StopWatch(45)  # Dashboard shows idle after 60 seconds limit.

        # Load local static config.
        with open(os.getcwd() + "/config.yaml") as f:
            self.pool_config: Dict = yaml.safe_load(f)

        self.pool_config_timestamp = 0
        self.args, _ = parser.parse_known_args()
        self.process_name = re.sub(r'(?<!^)(?=[A-Z])', '_', self.__class__.__name__)

    async def start(self):
        await self.store.connect(mode=self.args.mode)
        await self.load_pool_configs(is_first_load=True)
        self.store.set_vm_name(self.pool_config["vm_name"])
        self.setup_logging()  # We need vm_name from database.
        self.test = LiveTest(self.__class__.__name__, self.store, self.pool_config)
        self.stat = LiveStat(self.__class__.__name__, self.store, self.pool_config)
        await self.test.start()
        await self.stat.start()
        self.tasks.append(asyncio.create_task(self.get_pool_configs_loop()))

    async def stop(self):
        # Stop tasks in an orderly manner.
        logging.info("Stoppping process.")
        self.exit_event.set()
        await self.test.stop()
        await self.stat.stop()
        if self.tasks:
            await asyncio.gather(*self.tasks)
            logging.info("Stopped tasks.")
        if self.wallet:
            await self.wallet.stop()
            logging.info("Stopped wallet.")
        if self.node:
            await self.node.stop()
            logging.info("Stopped node.")
        # Stop database last.
        await self.store.update_process_status(self.process_name, "stopped")
        await self.store.close()
        logging.info(self.__class__.__name__ + ' stopped.')

    def setup_logging(self):
        loki_logger.enable_logging(
            self.pool_config,
            self.store.vm_name,
            self.__class__.__name__,
            self.args.mode)
        self.update_log_level()
        initialize_logging("pool", self.pool_config["blockchain_logging"],
                           pathlib.Path(self.pool_config["blockchain_logging"]["log_path"]))

    def update_log_level(self):
        """Update log level from config."""
        level = logging.getLevelName(self.pool_config["log_level"].upper())
        logger = logging.getLogger()
        logger.setLevel(level)
        for handler in logger.handlers:
            handler.setLevel(level)

    async def load_pool_configs(self, is_first_load: bool):
        """Loads config from database if there are any recent modification."""
        configs, timestamp = await self.store.get_pool_configs(self.hostname, self.pool_config_timestamp)
        if configs:
            log_level_changed = configs["log_level"] != self.pool_config["log_level"]
            self.pool_config_timestamp = timestamp
            deep_update(self.pool_config, configs)
            if log_level_changed:
                self.update_log_level()
        elif is_first_load:
            raise Exception("Fail to load pool config.")

    async def get_pool_configs_loop(self):
        """Periodically checks for new config."""
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60)
        while not await exit_watcher.is_set():
            try:
                await self.load_pool_configs(is_first_load=False)
            except Exception as e:
                logging.error(f"Unexpected error in get_pool_configs_loop: {e}")

    def add_task(self, task: Callable):
        self.tasks.append(asyncio.create_task(task()))

    def print_loop_error(self, e):
        error_stack = traceback.format_exc()
        loop_function_name = inspect.stack()[1].function
        error_msg = f"Unexpected error in {loop_function_name}: {e} {error_stack}"
        logging.error(error_msg)
        return error_msg

    async def update_task_state(self):
        if self.update_progress_watch.expired():
            # All loop tasks should be running, if not, add report.
            num_done = len(t for t in self.tasks if not t.done())
            num_task = len(self.tasks)
            if num_done < num_task:
                status = f"{num_tasks - num_done}/{num_tasks}"
            else:
                status = "running"
            await self.store.update_process_status(self.process_name, status)


async def start_pool_processor(processor_cls: Type[Pool]):
    # If you want to log to a file: use filename='example.log', encoding='utf-8'
    logging.basicConfig(level=logging.DEBUG)
    blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
    overrides = blockchain_config["network_overrides"]["constants"][blockchain_config["selected_network"]]
    constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)
    pool_processor = processor_cls(blockchain_config, constants)
    await pool_processor.start()

    exit_signal = ExitSignal()
    while not exit_signal.is_set():
        await asyncio.sleep(2)
        await pool_processor.update_task_state()


    await pool_processor.stop()
