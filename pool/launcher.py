"""Entry point to launch pool processes based on assigned machine's roles.

Periodically polls database for configuration changes and stop/start processes.
"""

import os
import asyncio
import yaml
import logging
import pathlib
import argparse
import socket
import psutil
import traceback
import signal

from typing import Dict, Optional, Set, List, Tuple, Callable, Type

from .store.mysql_store import MySqlPoolStore
from .live_test_case import LiveTest, LiveStat, Level

from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.chia_logging import initialize_logging
from chia.consensus.constants import ConsensusConstants
from chia.util.config import load_config
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from .util import deep_update, StopWatch, run_command, is_process_running, ExitSignal
from . import git_tool

command_args = None
launcher_instance = None
parser = argparse.ArgumentParser(description='Run pool launcher.')
parser.add_argument('--mode', type=str, default="test", choices=["test", "sim", "prod"],
                    nargs='?', help='Mode to run.  Default None for test mode.')


class Launcher:

    def __init__(self):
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
        self.exit_event = asyncio.Event()

    async def start(self):
        loop = asyncio.get_event_loop()
        await self.store.connect(loop)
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
        await asyncio.gather(*[t["task"] for t in self.task_loop_dict.values()])
        await self.store.close()

    async def launcher_loop(self):
        """Periodically checks for new config and stop/start processes."""
        logging.info("Starting launcher.")
        interval_secs = 10
        last_timestamp = 0
        task_states = {}
        while not self.exit_event.is_set():
            try:
                configs, last_timestamp = await self.store.get_vm_configs(last_timestamp)
                if not configs:
                    await asyncio.sleep(interval_secs)
                    continue

                logging.info("Found new configs.")

                # Handle any src updates first.
                has_src_update = False
                for name, (setting, type, status) in configs.role_states.items():
                    if type == "src" and await self.has_src_update(name, setting, status):
                        git_tool.mark_project_for_update(name, setting)
                        has_src_update = True
                if has_src_update:
                    logging.debug("Found new src updates. Exitting loop.")
                    self.exit_event.set()
                    return

                for name, (setting, type, status) in configs.role_states.items():
                    if setting == task_states.get(name) or type != "process":
                        continue
                    if setting == "stop":
                        await self.stop_task(name)
                    elif setting == "start":
                        self.start_task(name)
                    task_states[name] = setting

                await asyncio.sleep(interval_secs)
            except asyncio.CancelledError:
                logging.info("Cancelled launcher_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in launcher_loop: {error_stack}")
                await asyncio.sleep(interval_secs)

    async def has_src_update(self, project: str, expected_version: str, stored_version: str):
        current_version = await git_tool.get_current_version(project)
        if current_version != stored_version:
            await self.store.update_process_status(project, current_version)
        # If not version is set in db, do nothing.
        if not expected_version:
            return False
        return current_version != expected_version

    async def stop_task(self, role: str):
        logging.info("Stopping task: %s", role)
        # Only node & wallet run background process, so we want to directly stop them.
        if role in self.task_loop_dict:
            self.task_loop_dict[role]["exit_event"].set()
        elif role == "node":
            await self.stop_node()
        elif role == "wallet":
            await self.stop_wallet()

    def start_task(self, role: str):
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
        """Run and monitor a node or wallet process."""
        result = await self.chia_command("chia show -s")
        if "Current Blockchain Status" in result:
            logging.info("Node already started.")
        else:
            result = await self.chia_command("chia start node", run_init=True, background=True)
            if ("chia_full_node: started" in result or "Already running" in result):
                # TODO: Report successful/fail node start in loop below.
                logging.info("Node started.")
        await self.store.update_process_status("node", "started")

        while not exit_event.is_set():
            # TODO: Monitor node.
            await asyncio.sleep(10)

    async def wallet_loop(self, exit_event: asyncio.Event):
        """Run and monitor a node or wallet process."""
        result = await self.chia_command("echo '1' | chia wallet show")
        if "Sync status:" in result:
            logging.info("Wallet already started.")
        else:
            # Wallet may take a minute to start.
            await self.chia_command("chia start wallet-only", run_init=True, background=True)
            # TODO: Check and log when wallet starts up.
        await self.store.update_process_status("wallet", "started")

        while not exit_event.is_set():
            # TODO: Monitor node sync height.
            await asyncio.sleep(10)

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
        args = [
            "sudo",
            "CHIA_ROOT=%s" % self.get_chia_root_path(),
            "./venv/bin/python",
            "-m",
            "pool." + process_name,
            self.args.mode
        ]
        process = await asyncio.create_subprocess_exec(*args)
        logging.debug("Executing command: %s, pid=%s" % (" ".join(args), process.pid))
        await self.store.update_process_status(process_name, "started")

        while not exit_event.is_set():
            await asyncio.sleep(5)
            if not await is_process_running(process) and not exit_event.is_set():
                logging.error("Process %s unexpectedly exited with error code %s" %
                              (process_name, process.returncode))
                return

        # Gracefully stop process.
        os.system("sudo pkill -15 -P " + str(process.pid))
        await process.wait()
        await self.store.update_process_status(process_name, "stopped")

    async def monitor_system_resource_loop(self):
        hdd_update_watch = StopWatch(360, first_run=True)
        def convert_to_gbit(value):
            return value/1024./1024./1024.*8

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
                    "net", "%.2f" % convert_to_gbit(net_value), method="avg", type="resource")

                if hdd_update_watch.expired():
                    hdd = psutil.disk_usage('/')
                    used_percent = hdd.used / float(hdd.total) * 100
                    await self.resource_stat.add("disk", used_percent, type="resource")

                await asyncio.sleep(10)
            except asyncio.CancelledError:
                logging.info("Cancelled monitor_system_resource_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in monitor_system_resource_loop: {error_stack}")
                await asyncio.sleep(10)

    async def chia_command(self, command: str, run_init=False, background=False):
        """Executes a chia CLI command."""
        blockchain_path = os.path.expanduser(self.pool_config["blockchain_path"])
        env = {"CHIA_ROOT": self.get_chia_root_path()}
        activate = ". venv/bin/activate && "
        if run_init:
            await run_command(
                activate + "chia init --fix-ssl-permissions",
                env=env, cwd=blockchain_path)
            await run_command(
                activate + "chia configure -t true",
                env=env, cwd=blockchain_path)
        return await run_command(activate + command, env=env, cwd=blockchain_path,
                                 background=background)

    def is_task_running(self, role: str):
        if role in self.task_loop_dict:
            return not self.task_loop_dict[role]["task"].done()
        return False

    def get_chia_root_path(self):
        if self.args.mode == "prod":
            return os.path.expanduser(self.pool_config["mainnet_path"])
        else:
            return os.path.expanduser(self.pool_config["testnet_path"])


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
