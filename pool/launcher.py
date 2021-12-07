"""Entry point to launch pool processes based on assigned machine's roles.

Periodically polls database for configuration changes and stop/start processes.
"""

import os
import aiohttp
import asyncio
import yaml
import logging
import pathlib
import argparse
import socket
import psutil
import traceback
import signal
from pathlib import Path
from typing import Dict, Optional, Set, List, Tuple, Callable, Type

from .store.pool_store import PoolStore
from .live_test_case import LiveTest, LiveStat, Level

from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.chia_logging import initialize_logging
from chia.consensus.constants import ConsensusConstants
from chia.util.config import load_config
from chia.rpc.full_node_rpc_client import FullNodeRpcClient
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from .util import deep_update, StopWatch, run_command, is_process_running, ExitSignal, ExitWatcher
from .tools import git_tool
from chia.util.ints import uint16
from chia.rpc.wallet_rpc_client import WalletRpcClient

command_args = None
launcher_instance = None
parser = argparse.ArgumentParser(description='Run pool launcher.')
parser.add_argument('--mode', type=str, default="test", choices=["test", "sim", "prod"],
                    help='Mode to run.  Default None for test mode.')

PROCESS_PATHS = {
    "default": [".", "pool"],
    "api_server":  ["~/ggpool_api_server/", "server"],
}


class Launcher:

    def __init__(self):
        self.store = PoolStore()

        # If you want to log to a file: use filename='example.log', encoding='utf-8'
        logging.basicConfig(level=logging.DEBUG)
        # Load local static config.
        with open(os.getcwd() + "/config.yaml") as f:
            self.pool_config: Dict = yaml.safe_load(f)

        self.args, _ = parser.parse_known_args()
        if self.is_prod():
            self.args.mode = "prod"
        logging.info("Launcher running in %s mode." % self.args.mode)
        self.main_loop_task = None
        self.task_loop_dict = {}
        self.hostname = socket.gethostname()
        self.ip_address = socket.gethostbyname(self.hostname)
        self.exit_event = asyncio.Event()
        self.blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
        assert self.args.mode

    async def start(self):
        loop = asyncio.get_event_loop()
        db_name = "chia" if self.args.mode == "prod" else "chia_staging"
        await self.store.connect(db_name=db_name)
        configs, _ = await self.store.get_pool_configs()
        deep_update(self.pool_config, configs)
        self.resource_stat = LiveStat("SystemResource", self.store, self.pool_config)
        self.process_stat = LiveStat("ProcessStatus", self.store, self.pool_config)
        await self.resource_stat.start()
        self.launcher_loop_task = asyncio.create_task(self.launcher_loop())
        self.monitor_system_resource_task = asyncio.create_task(self.monitor_system_resource_loop())

    async def stop(self):
        self.exit_event.set()
        if self.monitor_system_resource_task is not None:
            self.monitor_system_resource_task.cancel()
        await self.resource_stat.stop()
        await self.process_stat.stop()
        for role, task in self.task_loop_dict.items():
            task["exit_event"].set()
        if self.task_loop_dict:
            await asyncio.gather(*[t["task"] for t in self.task_loop_dict.values()])
        await self.store.close()

    async def launcher_loop(self):
        """Periodically checks for new config and stop/start processes."""
        logging.info("Starting launcher.")
        last_timestamp = 0
        task_states = {}
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=20)
        while not await exit_watcher.is_set(exit_check_secs=3):
            try:
                configs, last_timestamp = await self.store.get_process_configs(last_timestamp)
                if not configs:
                    continue

                logging.info("Found new configs.")

                # Handle any src updates first.
                need_src_update = False
                for name, (setting, type, status) in configs.role_states.items():
                    if type == "src":
                        current_version = await self.get_and_update_src_version(name, status)
                        # If not version is set in db, do nothing.
                        if setting and current_version != setting:
                            if setting == "latest":
                                await self.store.update_process_setting(name, "")
                            git_tool.mark_project_for_update(name, setting)
                            need_src_update = True
                if need_src_update:
                    logging.debug("Found new src updates. Exitting loop.")
                    self.exit_event.set()
                    return

                for name, (setting, type, status) in configs.role_states.items():
                    if type == "process" and setting != task_states.get(name):
                        if setting == "stop":
                            await self.stop_task(name)
                        elif setting == "start":
                            await self.start_task(name)
                        elif setting == "restart":
                            await self.store.update_process_setting(name, "start")
                            await self.stop_task(name)
                            await self.start_task(name)
                        task_states[name] = setting

            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in launcher_loop: {error_stack}")

    async def stop_task(self, role: str):
        logging.info("Stopping task: %s", role)
        # Only node & wallet run background process, so we want to directly stop them.
        if role in self.task_loop_dict:
            self.task_loop_dict[role]["exit_event"].set()
        elif role == "node":
            await self.stop_node()
        elif role == "wallet":
            await self.stop_wallet()

    async def start_task(self, role: str):
        # TODO: Make sure new event don't override old event.
        logging.info("Starting task: %s", role)
        exit_event = asyncio.Event()
        if role == "node":
            task = asyncio.create_task(self.node_loop(exit_event))
        elif role == "wallet":
            task = asyncio.create_task(self.wallet_loop(exit_event))
        else:
            task = asyncio.create_task(self.pool_process_loop(role, exit_event))
        task.add_done_callback(_handle_task_result)
        self.task_loop_dict[role] = {
            "task": task,
            "exit_event": exit_event
        }

    async def node_loop(self, exit_event: asyncio.Event):
        """Run and monitor node process."""
        result = await self.chia_command("chia show -s")
        if "Current Blockchain Status" in result:
            logging.info("Node already started.")
        else:
            await self.chia_command("chia start node", run_init=True, background=True, wait=False)
        await self.store.update_process_status("node", "started", self.ip_address)
        rpc_client = await FullNodeRpcClient.create(
            "127.0.0.1",
            uint16(self.pool_config["node_rpc_port"]),
            DEFAULT_ROOT_PATH, self.blockchain_config)

        while not exit_event.is_set():
            await asyncio.sleep(30)
            try:
                blockchain_state = await rpc_client.get_blockchain_state()
                is_synced = blockchain_state["sync"]["synced"]
                if is_synced:
                    await self.store.update_process_status("node", "synced")
                else:
                    progress_height = blockchain_state["sync"]["sync_progress_height"]
                    tip_height = blockchain_state["sync"]["sync_tip_height"]
                    if tip_height > 0:
                        synced_percent = "%.1f%%" % ((progress_height / float(tip_height)) * 100)
                        await self.store.update_process_status("node", synced_percent)
                    else:
                        await self.store.update_process_status("node", "unkown")
            except aiohttp.client_exceptions.ClientConnectorError:
                await self.store.update_process_status("node", "retrying")
                logging.error("Launcher failed to connect to node.  Retrying...")
            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in monitor_system_resource_loop: {error_stack}")

        # TODO: This may hang if node/wallet fail to connect.
        rpc_client.close()
        await rpc_client.await_closed()

    async def wallet_loop(self, exit_event: asyncio.Event):
        """Run and monitor wallet process."""
        result = await self.chia_command("echo '1' | chia wallet show")
        if "Sync status:" in result:
            logging.info("Wallet already started.")
        else:
            # Wallet may take a minute to start.
            await self.chia_command("chia start wallet-only", run_init=True, background=True)
            # TODO: Check and log when wallet starts up.
        await self.store.update_process_status("wallet", "started", self.ip_address)
        rpc_client = await WalletRpcClient.create(
            "127.0.0.1", uint16(self.pool_config["wallet_rpc_port"]),
            DEFAULT_ROOT_PATH, self.blockchain_config)
        logged_in = False
        while not exit_event.is_set():
            await asyncio.sleep(30)
            try:
                if not logged_in:
                    response = await rpc_client.log_in_and_skip(self.pool_config["wallet_fingerprint"])
                    if response["success"]:
                        logged_in = True
                    else:
                        logged_in = False
                        logging.error(f"Error logging in: {response['error']}. "
                                      "Make sure your config fingerprint is correct.")
                    logging.info(f"Logging in: {response}")
                if logged_in:
                    sync_status = "synced" if await rpc_client.get_synced() else "not synced"
                    await self.store.update_process_status("wallet", sync_status)
                else:
                    await self.store.update_process_status("wallet", "Not logged")
            except aiohttp.client_exceptions.ClientConnectorError as e:
                logging.error(f"{e}\nLauncher failed to connect to wallet. Retrying...")
                await self.store.update_process_status("wallet", "retrying")
            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in monitor_system_resource_loop: {error_stack}")
        rpc_client.close()
        await rpc_client.await_closed()

    async def stop_wallet(self):
        result = await self.chia_command("chia stop wallet-only")
        if "chia_wallet: Stopped" in result or "chia_wallet: Not running" in result:
            await self.store.update_process_status("wallet", "stopped")
            logging.info("Wallet stopped.")
        else:
            logging.error("Failed to shutdown wallet.")

    async def stop_node(self):
        result = await self.chia_command("chia stop node")
        if "chia_full_node: Stopped" in result or "chia_full_node: Not running" in result:
            await self.store.update_process_status("node", "stopped")
            logging.info("Node stopped.")
        else:
            logging.error("Failed to shutdown node.")

    async def pool_process_loop(self, process_name: str,  exit_event: asyncio.Event):
        """Start up a pool process and monitor its execution."""
        process_paths = PROCESS_PATHS.get(process_name, PROCESS_PATHS["default"])
        cwd = os.path.expanduser(process_paths[0])
        module = process_paths[1]
        args = [
            cwd + "/venv/bin/python",
            "-m",
            module + "." + process_name,
            "--mode",
            self.args.mode
        ]
        process = await asyncio.create_subprocess_exec(*args, cwd=cwd)
        logging.debug("Executing command: %s, pid=%s" % (" ".join(args), process.pid))
        await self.store.update_process_status(process_name, "started", self.ip_address)

        while not exit_event.is_set():
            await asyncio.sleep(5)
            if not await is_process_running(process) and not exit_event.is_set():
                logging.error("Process %s unexpectedly exited with error code %s" %
                              (process_name, process.returncode))
                return

        # Gracefully stop process.
        if process.returncode is None:
            process.terminate()
        # Just incase we're running under another process.
        os.system("pkill -15 -P " + str(process.pid))
        await process.wait()
        await self.store.update_process_status(process_name, "stopped")

    async def monitor_system_resource_loop(self):
        def convert_to_gbit(value):
            return value/1024./1024./1024.*8
        hdd_update_watch = StopWatch(secs=360, first_run=True)
        update_interval_secs = 20
        net_value = 0
        while True:
            try:
                await self.resource_stat.add(
                    "cpu", "%.1f" % psutil.cpu_percent(), method="avg", type="resource")
                await self.resource_stat.add(
                    "ram", "%.1f" % psutil.virtual_memory().percent, method="avg", type="resource")

                new_net_value = psutil.net_io_counters().bytes_sent + psutil.net_io_counters().bytes_recv
                net_value = new_net_value - net_value
                await self.resource_stat.add(
                    "net", "%.2f" % (convert_to_gbit(net_value) / 1000), method="avg", type="resource")

                if hdd_update_watch.expired():
                    hdd = psutil.disk_usage('/')
                    used_percent = hdd.used / float(hdd.total) * 100
                    await self.resource_stat.add("disk", used_percent, type="resource")

                await asyncio.sleep(update_interval_secs)
            except asyncio.CancelledError:
                logging.info("Cancelled monitor_system_resource_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in monitor_system_resource_loop: {error_stack}")
                await asyncio.sleep(update_interval_secs)

    async def chia_command(self, command: str, run_init=False, background=False, wait=True):
        """Executes a chia CLI command."""
        blockchain_path = os.path.expanduser(self.pool_config["blockchain_path"])
        activate = ". venv/bin/activate && "
        if run_init:
            await run_command(activate + "chia init --fix-ssl-permissions", cwd=blockchain_path)
            if not self.is_prod():
                await run_command(activate + "chia configure -t true", cwd=blockchain_path, wait=wait)
        return await run_command(activate + command, cwd=blockchain_path, background=background, wait=wait)

    def is_task_running(self, role: str):
        if role in self.task_loop_dict:
            return not self.task_loop_dict[role]["task"].done()
        return False

    def get_chia_root_path(self):
        if self.is_prod():
            root_path = os.path.expanduser(self.pool_config["mainnet_path"])
        else:
            root_path = os.path.expanduser(self.pool_config["testnet_path"])
        return Path(root_path).resolve()

    def is_prod(self):
        return self.args.mode == "prod" or not os.environ.get("CHIA_ROOT", "").endswith("testnet")

    async def get_and_update_src_version(self, project: str, stored_version: str):
        current_version = await git_tool.get_current_version(project)
        if current_version != stored_version:
            await self.store.update_process_status(project, current_version)
        return current_version


def _handle_task_result(task: asyncio.Task) -> None:
    """Handle child task exceptions.

    Child tasks raise silent exception if we don't have a done_callback attached.
    """
    try:
        task.result()
    except asyncio.CancelledError:
        pass  # Task cancellation should not be logged as an error.
    except Exception:  # pylint: disable=broad-except
        logging.exception('Exception raised by task = %r', task)


async def start_launcher():
    global launcher_instance
    logging.basicConfig(level=logging.DEBUG)
    launcher_instance = Launcher()
    await launcher_instance.start()

    exit_signal = ExitSignal()
    while not exit_signal.is_set() and not launcher_instance.exit_event.is_set():
        await asyncio.sleep(3)

    await launcher_instance.stop()


def main():
    asyncio.run(start_launcher())


if __name__ == "__main__":
    main()
