"""
pool.sh test pool.tools.tool update_firewall

"""

import time
import logging
import asyncio
import json
import os
import argparse
from aiohttp import ClientSession, ClientResponseError
import socket
import subprocess
import aiomysql

from ..store.pool_store import PoolStore

logging.getLogger().setLevel(logging.INFO)


async def query(store, *query_str):
    async with store.pool(aiomysql.DictCursor) as (connection, cursor):
        print(query_str)
        await cursor.execute(*query_str)
        rows = await cursor.fetchall()
        return rows


async def update_firewall():
    store = PoolStore()
    await store.connect(db_name="chia")
    hostname = socket.gethostname()
    region = await query(
        store, "SELECT value FROM pool_configs WHERE name='region' AND hostname=%s", hostname)
    assert region, "Region not found."
    region = region[0]["value"]

    hostnames = await query(
        store, "SELECT hostname FROM pool_configs WHERE name='region' AND value=%s", region)
    assert hostnames, "No hostname found."
    hostnames = [h["hostname"] for h in hostnames]

    # Node/Wallet dedicated VMs will specify "region" field, otherwise NULL.
    client_ips = await query(
        store,
        f'SELECT ip_address FROM process_configs WHERE vm_name IN ({"%s," * (len(hostnames) - 1)}%s) '
        'AND region is NULL', hostnames)
    client_ips = set([c["ip_address"] for c in client_ips if c["ip_address"]])
    print(f"Adding to firewall: {client_ips}")
    for ip in client_ips:
        for port in [8555, 9256, 55400]:
            subprocess.check_call(
                "sudo ufw allow from %s to any port %s proto tcp" % (ip, port), shell=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Run tool.')
    parser.add_argument('function', type=str, help='A function to run.')
    parser.add_argument('--iteration', type=int, help='Number of iterations.')
    args = parser.parse_args()

    if args.function == 'update_firewall':
        asyncio.run(update_firewall())
    else:
        raise Exception("Unkown args.")
