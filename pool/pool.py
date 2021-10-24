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

from typing import Dict, Optional, Set, List, Tuple, Callable, Type

from .store.mysql_store import MySqlPoolStore
from .live_test_case import Level

from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.chia_logging import initialize_logging
from chia.consensus.constants import ConsensusConstants
from chia.util.config import load_config
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from .util import deep_update, ExitSignal, StopWatch
from . import loki_logger

command_args = None
parser = argparse.ArgumentParser(description='Run pool processor.')
parser.add_argument('--mode', type=str, default="test", choices=["test", "sim", "prod"],
                    nargs='?', help='Mode to run.  Default None for test mode.')


class LogLevel:
     DEBUG = 0
     INFO = 1  # For testnet only.
     WARNING = 2  # Temporary enabling only.  Should be able to handle high traffic.
     ERROR = 3  # Always on.
     CRITICAL = 4  # Always on.


class Pool:

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        self.blockchain_config = blockchain_config
        self.constants = constants
        self.store = MySqlPoolStore(db_name='chia')
        self.hostname = socket.gethostname()
        # Load local static config.
        with open(os.getcwd() + "/config.yaml") as f:
            self.pool_config: Dict = yaml.safe_load(f)

        self.pool_config_timestamp = 0
        self.get_pool_configs_task: Optional[asyncio.Task] = None
        self.args, _ = parser.parse_known_args()
        self.process_name = re.sub(r'(?<!^)(?=[A-Z])', '_', self.__class__.__name__)
        self.setup_logging()

    def setup_logging(self):
        loki_logger.enable_logging(self.pool_config, self.__class__.__name__)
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

    async def start(self):
        await self.store.connect()
        # Don't override pool config.yaml if this is in test mode, otherwise load config from database.
        if self.args.mode == "prod":
            logging.info("Using database config.")
            await self.load_pool_configs(is_first_load=True)
            self.get_pool_configs_task = asyncio.create_task(self.get_pool_configs_loop())
        else:
            logging.info("Using test_config.yaml.")
            with open(os.getcwd() + "/test_config.yaml") as f:
                test_config: Dict = yaml.safe_load(f)
                self.pool_config.update(test_config)
        self.pool_url = self.pool_config["pool_url"]
        await self.store.update_process_status(self.process_name, "running")

    async def stop(self):
        if self.get_pool_configs_task is not None:
            self.get_pool_configs_task.cancel()
        await self.store.update_process_status(self.process_name, "stopped")
        await self.store.close()

    async def load_pool_configs(self, is_first_load: bool):
        """Loads config from database if there are any recent modification."""
        configs, timestamp = await self.store.get_pool_configs(self.pool_url, self.pool_config_timestamp)
        if configs:
            log_level_changed = configs.log_level != self.pool_config.log_level
            self.pool_config_timestamp = timestamp
            deep_update(self.pool_config, configs)
            if log_level_changed:
                self.update_log_level()
        elif is_first_load:
            raise Exception("Fail to load pool config.")

    async def get_pool_configs_loop(self):
        """
        Periodically checks for new config.
        """
        interval_secs = 60
        while True:
            try:
                await asyncio.sleep(interval_secs)
                await self.load_pool_configs(is_first_load=False)
            except asyncio.CancelledError:
                logging.info("Cancelled get_pool_configs_loop, closing")
                return
            except Exception as e:
                logging.error(f"Unexpected error in get_pool_configs_loop: {e}")
                await asyncio.sleep(interval_secs)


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
        await asyncio.sleep(3)

    await pool_processor.stop()
