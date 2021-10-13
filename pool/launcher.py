"""Entry point to launch pool processes based on virtual machine's roles."""

import os
import asyncio
import yaml
import logging
import pathlib
import argparse
import socket
import psutil

from typing import Dict, Optional, Set, List, Tuple, Callable, Type

from .store.mysql_store import MySqlPoolStore
from .live_test_case import Level

from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.chia_logging import initialize_logging
from chia.consensus.constants import ConsensusConstants
from chia.util.config import load_config
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from .util import deep_update, StopWatch, run_command

command_args = None
launcher_instance = None
parser = argparse.ArgumentParser(description='Run pool launcher.')
parser.add_argument('--mode', type=str, default="test", choices=["test", "sim", "prod"],
                    nargs='?', help='Mode to run.  Default None for test mode.')


class Launcher:

    def __init__(self, blockchain_config: Dict):
        self.blockchain_config = blockchain_config
        self.store = MySqlPoolStore(db_name='chia')

        # If you want to log to a file: use filename='example.log', encoding='utf-8'
        logging.basicConfig(level=logging.DEBUG)
        # Load local static config.
        with open(os.getcwd() + "/config.yaml") as f:
            self.pool_config: Dict = yaml.safe_load(f)

        self.args, _ = parser.parse_known_args()
        self.main_loop_task = None
        self.task_loop_dict = {}
        self.hostname = socket.gethostname()

    async def start(self):
        loop = asyncio.get_event_loop()
        await self.store.connect(loop)
        self.resource_stat = LiveStat("SystemResource", self.store, self.pool_config)
        self.process_stat = LiveStat("ProcessStatus", self.store, self.pool_config)
        await self.resource_stat.start()
        self.launcher_loop_task = asyncio.create_task(self.launcher_loop())
        self.system_resource_task = asyncio.create_task(self.system_resource_loop())

    async def stop(self):
        if self.launcher_loop_task is not None:
            self.launcher_loop_task.cancel()
        if self.system_resource_task is not None:
            self.system_resource_task.cancel()

        # Only cancel node/wallet task but not close the process.
        # exit_event meanwhile, will close the process (which can only be done through dashboard).
        for role, task in self.task_loop_dict.items():
            if role in ["node", "wallet"]:
                task["task"].cancel()
            else:
                task["exit_event"].set()
        await asyncio.wait(*self.task_loop_dict.values())
        await self.resource_stat.stop()
        await self.process_stat.stop()
        await self.store.close()

    async def check_for_update(self):
        """Check and fetch Github updates and restart program."""
        # TODO: check database for version, download the new source and exit program.
        # TODO: bash program check for update remove old source, extract new source.
        pass

    async def launcher_loop(self):
        """Periodically checks for new config and stop/start processes."""
        interval_secs = 30
        last_timestamp = 0
        current_role_states = {}
        while True:
            try:
                await asyncio.sleep(interval_secs)
                configs, timestamp = await self.store.get_vm_configs(self.hostname, last_timestamp)
                if not configs:
                    continue

                for role, state in configs.role_states.items():
                    if current_role_states[role] != state:
                        if state == "stop":
                            await self.stop_task(role)
                        elif state == "start":
                            await self.start_task(role)

            except asyncio.CancelledError:
                logging.info("Cancelled main_loop, closing")
                return
            except Exception as e:
                logging.error(f"Unexpected error in main_loop: {e}")
                await asyncio.sleep(interval_secs)

    async def stop_task(self, role: str):
        if role in self.task_loop_dict:
            self.task_loop_dict[role]["exit_event"].set()

    async def start_task(self, role: str):
        exit_event = asyncio.Event()
        if role == "node":
            task = self.node_loop()
        elif role == "wallet":
            task = self.wallet_loop()
        else:
            task = self.pool_process_loop(role, exit_event)
        self.task_loop_dict[role] = {
            "task": asyncio.create_task(task),
            "exit_event": exit_event
        }

    async def node_loop(self, exit_event: asyncio.Event):
        """Run and monitor a node or wallet process."""
        result = await chia_command("chia start node", run_init=True)
        if ("chia_full_node: started" in result or "Already running" in result):
            # TODO: Report successful/fail node start.
            logging.info("Node started.")

        while not exit_event.is_set():
            # TODO: Monitor node.
            await asyncio.sleep(30)

        # TODO: shutdown node.
        result = await chia_command("chia stop -d node")
        if "success" in result:
            logging.info("Node stopped.")
        else:
            logging.error("Failed to shutdown node.")

    async def wallet_loop(self, exit_event: asyncio.Event):
        """Run and monitor a node or wallet process."""
        result = await chia_command("chia start wallet-only", run_init=True)
        if ("chia_wallet: started" in result or "Already running" in result):
            # TODO: Report successful/fail node start.
            logging.info("Wallet started.")

        while not exit_event.is_set():
            # TODO: Monitor node.
            await asyncio.sleep(30)

        result = await chia_command("chia stop -d wallet")
        if "success" in result:
            logging.info("Wallet stopped.")
        else:
            logging.error("Failed to shutdown wallet.")

    async def pool_process_loop(self, process_name: str,  exit_event: asyncio.Event):
        """Run and monitor a process."""
        args = [
            "./venv/bin/python",
            "-m",
            "pool." + process_name,
            "--mode",
            self.args.mode
        ]
        process = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )

        while not exit_event.is_set():
            if self.process.poll() is not None:
                logging.error('Process %s unexpectedly exited with error code %s' %
                              (process_name, process.returncode))
                return

            await asyncio.sleep(1)

        # Gracefully stop process.
        os.killpg(os.getpgid(process.pid), signal.SIGTERM)
        process.wait()

    async def system_resource_loop(self):
        """Report system resources."""
        hdd_update_watch = StopWatch(360, first_run=True)
        while True:
            try:
                await self.resource_stat.add(
                    "cpu", start_time, count=len(pending_partials))
                await self.resource_stat.add(
                    "core", start_time, count=len(pending_partials))
                await self.resource_stat.add(
                    "ram", start_time, count=len(pending_partials))

                if hdd_update_watch.expired():
                    hdd = psutil.disk_usage('/')
                    await self.resource_stat.add(
                        "disk_total", start_time, count=len(pending_partials))
                    await self.resource_stat.add(
                        "disk_used", start_time, count=len(pending_partials))

                await asyncio.sleep(10)
            except asyncio.CancelledError:
                logging.info("Cancelled system_resource_loop, closing")
                return

    async def chia_command(self, command: str, run_init=False):
        """Executes a chia CLI command."""
        blockchain_path = os.path.expanduser(self.pool_config["blockchain_path"])
        chia_root = os.path.expanduser(self.pool_config["chia_root"])
        env = {"CHIA_ROOT": chia_root}
        args = [
            "./venv/bin/python",
            "chia configure -t true",
        ]
        if run_init:
            args += ["&& chia init --fix-ssl-permissions"]
        args += ["&& " + command]
        return await run_command(" ".join(args), env=env, shell=True)


async def start_launcher():
    global launcher_instance
    logging.basicConfig(level=logging.DEBUG)
    blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
    overrides = blockchain_config["network_overrides"]["constants"][blockchain_config["selected_network"]]
    launcher_instance = Launcher(blockchain_config)
    await pool_processor.start()

    while True:
        await asyncio.sleep(3600)


async def stop():
    await launcher_instance.stop()


def main():
    try:
        asyncio.run(start_launcher())
    except KeyboardInterrupt:
        asyncio.run(stop())


if __name__ == "__main__":
    main()
