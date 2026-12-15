"""Sample Mysql class for making MySQL queries."""

from typing import Optional, Set, List, Tuple, Dict, Sequence
from contextlib import asynccontextmanager
import asyncio
import os
import warnings
import aiomysql

# Ignore unimportant warning spam.
warnings.filterwarnings('ignore', module=r"aiomysql")

# staging database.
HOST = "ls-a90751c0c73a541369f0f823d72e7a2f408419f0.ce5uedqhqlam.us-west-2.rds.amazonaws.com"

USER = 'dbmasteruser'
DATABASE = 'chia'
MIN_CONNECTION = 6
OPTIMAL_NUM_QUERIES = 500  # Optimal number of queries per connection.


class MySqlStore:

    def __init__(self, db_name=''):
        super().__init__()
        self.db_pool = None
        self.db_name = db_name

    async def connect(self, loop=None):
        if not loop:
            loop = asyncio.get_event_loop()
        self.db_pool = await aiomysql.create_pool(host=HOST, port=3306,
                                                  user=USER, password=os.environ["GGPOOL_SAMPLE_DB_PASSWORD"],
                                                  db=self.db_name, loop=loop,
                                                  minsize=MIN_CONNECTION, maxsize=30,
                                                  autocommit=True)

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
        if num_row <= OPTIMAL_NUM_QUERIES:
            await self.execute_query(query, rows)
        else:
            # Executes multi-connections if number of queries is >= 2 x OPTIMAL_NUM_QUERIES.
            num_connection = MIN_CONNECTION - 1
            num_bucket = min(num_row // OPTIMAL_NUM_QUERIES, num_connection)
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

    async def get_mysql_version(self):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SHOW VARIABLES LIKE %s", "version%",
            )
            row = await cursor.fetchone()
            return row
