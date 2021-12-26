import asyncio
from typing import Optional, Set, List, Tuple, Sequence
import ssl
import aiomysql
import warnings
from contextlib import asynccontextmanager
import os
import socket

from . import key_gen

# Ignore spams from aiomysql.
# Specifically when using INSERT IGNORE queries.
# https://github.com/google/grr/issues/451
warnings.filterwarnings("ignore", module=r"aiomysql")

USER = "dbmasteruser"
# Production requires SSL and encrypted password from locally stored file ~/.keys/db_key
HOST = "ls-24617b01bb80bdae0035c6191c50c1811c7d04b1.ce5uedqhqlam.us-west-2.rds.amazonaws.com"
ENCRYPTED_KEY = (b"gAAAAABhfPOa1NieJip1etkBQ2OhP1tTTosfMeGEUldayW3BkTSJSM37ZB4kR_zG7dmvck7Bx-"
                 b"THp9AnHuNvMOKzanh3VlDxaNWwK_T-2RV5ybIXnsyhZlWCeDrrE6DS8hbZVhCmzwuI")
KEY_FILEPATH = os.path.expanduser("~/.ssh/db_key")
OPTIMAL_UPDATE_SIZE = 500  # Optimal number of queries per connection 4GB ram.


class MysqlStore:

    def __init__(self):
        super().__init__()
        self.db_pool = None
        self.hostname = socket.gethostname()
        self.lock = asyncio.Lock()

    async def connect(self, loop=None, db_name: str=None, enable_ssl=True, min_connection=3):
        async with self.lock:
            if self.db_pool:
                return
            pass_wd = key_gen.decrypt_message(KEY_FILEPATH, ENCRYPTED_KEY)
            ctx = None
            if enable_ssl:
                pem_path = os.path.join(os.path.expanduser("~"), ".ssh/rds-combined-ca-bundle.pem")
                ctx = ssl.create_default_context(cafile=pem_path)
            if not loop:
                loop = asyncio.get_event_loop()
            self.db_pool = await aiomysql.create_pool(host=HOST, port=3306,
                                                      user=USER, password=pass_wd,
                                                      db=db_name, loop=loop,
                                                      minsize=min_connection,
                                                      maxsize=2*min_connection,
                                                      autocommit=True,
                                                      pool_recycle=360,
                                                      ssl=ctx)

    async def execute_query(self, query: str, rows: Sequence[Tuple]):
        async with self.pool() as (connection, cursor):
            await cursor.executemany(query, rows)
            await connection.commit()

    async def execute_multi(self, query: str, rows: Sequence[Tuple]):
        """
        Executes multiple queries using multiple connections.

        This is useful for queries larger than 500.  See mysql_store.update_farmer_points
        for example usuage.
        """
        num_row = len(rows)
        if num_row <= OPTIMAL_UPDATE_SIZE:
            await self.execute_query(query, rows)
        else:
            num_connection = MIN_CONNECTION - 1
            num_bucket = min(num_row // OPTIMAL_UPDATE_SIZE, num_connection)
            chunks = [rows[i::num_bucket] for i in range(num_bucket)]  # Divide rows evenly into buckets.
            tasks = [asyncio.create_task(self.execute_query(query, chunk)) for chunk in chunks]
            await asyncio.wait(tasks)

    async def close(self):
        self.db_pool.close()
        await self.db_pool.wait_closed()

    @asynccontextmanager
    async def pool(self, *args):
        async with self.db_pool.acquire() as connection:
            async with connection.cursor(*args) as cursor:
                yield (connection, cursor)
