from abc import ABC, abstractmethod
import asyncio
import re
from typing import Optional, Set, List, Tuple, Type
import logging
import traceback

from .util import create_task, ExitWatcher, StopWatch


class RpcClient(ABC):

    def __init__(self, pool_config, store, ip_address):
        self.pool_config = pool_config
        self.store = store
        self.ip_address = ip_address
        self.connection_ok = False

    @abstractmethod
    def is_synced(self) -> bool:
        """Whether client blockchain is synced."""


class RpcPool:
    """Manage pool of available nodes/wallets to connect to.

    Use with statement to get the next available client in round-robin maner.
    """
    def __init__(self, client_cls: Type[RpcClient], pool_config, store, **client_kwargs):
        self.client_cls = client_cls
        self.client_kwargs = client_kwargs
        self.pool_config = pool_config
        self.store = store
        self.region = pool_config["region"]
        self.clients = []
        self.client_index = 0
        self.exit_event = asyncio.Event()
        self.lock = asyncio.Lock()
        self.process_name = self.client_cls.process_name

    async def start(self):
        self.add_client_loop_task = create_task(self.add_client_loop)

    async def stop(self):
        self.exit_event.set()
        if self.clients:
            await asyncio.wait([c.stop() for c in self.clients])
        await self.add_client_loop_task

    async def add_client_loop(self):
        """Periodically check if new client is available and remove dead client."""
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60)
        log_watch = StopWatch(mins=5)
        while not await exit_watcher.is_set():
            try:
                if log_watch.expired():
                    num_connection = len([c for c in self.clients if c.is_synced()])
                    ips = [hide_ip(c.ip_address) for c in self.clients]
                    logging.info(f"%s/%s server connected: {ips}", num_connection, len(self.clients))

                available_ips = await self.store.get_rpc_client_ips(self.process_name, self.region)
                if not available_ips:
                    continue
                existing_ips = set(c.ip_address for c in self.clients)
                if available_ips == existing_ips:
                    continue
                new_ips = available_ips - existing_ips
                # Remove obsolete clients.
                obsolete_clients = [c for c in self.clients if c.ip_address not in available_ips]
                self.clients = [c for c in self.clients if c.ip_address in available_ips]

                # Add new clients.
                new_clients = []
                for ip_address in new_ips:
                    self.client_kwargs["ip_address"] = ip_address
                    client_obj = self.client_cls(self.pool_config, self.store, **self.client_kwargs)
                    new_clients.append(client_obj)

                if obsolete_clients:
                    await asyncio.wait([c.stop() for c in obsolete_clients])
                if new_clients:
                    await asyncio.wait([c.start() for c in new_clients])
                    self.clients.extend(new_clients)
            except Exception as e:
                logging.error(f"Unexpected error: {e} %s" % traceback.format_exc())

    def is_synced(self):
        return any(c for c in self.clients if c.is_synced())

    def _get_next_client(self):
        self.client_index += 1
        size = len(self.clients)
        for i in range(self.client_index, self.client_index + size):  # Circular loop.
            index = i % size
            client = self.clients[index]
            if client.connection_ok and client.is_synced():
                self.client_index = index
                return client
        return None

    def __enter__(self):
        """Returns next available client and remove dead clients.

        Caller should wait for is_synced() first.

        Raises:
            ValueError: on no client available or client is not synced.
        """
        current_index = self.client_index
        while True:
            try:
                client = self._get_next_client()
                if not client:
                    raise ValueError("No %s client available." % self.process_name)
                return client
            except Exception as e: # TODO: Handle specific exception.
                # Mark failed client, so sub-sequent calls will skip this client.
                # Client loop will update |connection_ok| upon re-connection.
                if client:
                    client.connection_ok = False
                raise e

    def __exit__(self, exc_type, exc, tb):
        pass


def hide_ip(ip_address):
  return 'xxx.xx.x.' + ip_address.split('.')[-1]
