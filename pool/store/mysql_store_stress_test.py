import time

import unittest
import asyncio
from unittest import IsolatedAsyncioTestCase
from .mysql_store import MySqlPoolStore
from . import mysql_store
from .mysql_store_create import db_connection
from contextlib import asynccontextmanager



class MysqlStoreStressTest(IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.loop = asyncio.get_event_loop()
        self.loop.run_until_complete(self.setUpAsync())

    async def setUpAsync(self):
        start_time = time.time()
        self.store = MySqlPoolStore(db_name=mysql_store.DATABASE)
        await self.store.connect(self.loop)
        print ("setUpAsync time:", time.time() - start_time)

    async def test_create_table(self):
        async with db_connection(self.loop) as connection:
            async with connection.cursor() as cursor:
                await cursor.execute("DROP TABLE IF EXISTS test_pending_partials;")
                await cursor.execute(
                    "CREATE TABLE IF NOT EXISTS test_pending_partials("
                    "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                    "inserted_time int NOT NULL,"
                    "launcher_id VARCHAR(100),"
                    "sp_hash text,"
                    "pool_contract_puzzle_hash VARCHAR(100),"
                    "proof_of_space_hash text,"
                    "end_of_sub_slot tinyint,"
                    "points_received bigint)"
                )
                await connection.commit()

    async def test_empty_testdata(self):
        async with self.store.pool() as (connection, cursor):
            await cursor.execute("TRUNCATE TABLE pending_partials")
            await connection.commit()

    def get_testdata(self, num_row):
        row = ['7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7171', # Truncated 7 char for 1 million unique ids
               '2d7109ea5f19157bae2aca64bd6a06a0f289efac394e39df852942e396c64b31',
               '84168ddae241da56efbb8db49334384096c23d08ce2540cbe06d234784f6aef9',
               'f81b996c7861618d5425efdbacf247accba16ea1f1d432cdc29df5807f743655',
               0,
               10]
        data = []
        # Append unique id for |launcher_id|.
        for i in range(num_row):
            farmer = row.copy()
            farmer[0] = format(i, '07d') + farmer[0]
            data.append(tuple(farmer))
        return data

    async def test_insert_testdata(self):
        data = self.get_testdata(30000)
        start_time = time.time()
        async def execute_query(rows):
            async with self.store.pool() as (connection, cursor):
                await cursor.executemany(
                    "INSERT into pending_partials (inserted_time, launcher_id, sp_hash, pool_contract_puzzle_hash, proof_of_space_hash, end_of_sub_slot, points_received) "
                    "values (UNIX_TIMESTAMP(), %s,%s,%s,%s,%s,%s)", rows)
                await connection.commit()
        max_connection = mysql_store.MIN_CONNECTION
        chunk_size = int(len(data) / max_connection)
        chunks = [data[i * chunk_size:(i + 1) * chunk_size] for i in range((len(data) + chunk_size - 1) // chunk_size)]
        print('Chunk size:', chunk_size)
        print('Chunks num:', len(chunks))
        tasks = [asyncio.create_task(execute_query(chunk)) for chunk in chunks]
        await asyncio.wait(tasks)
        print ("test_insert_testdata time:", time.time() - start_time)

    async def test_insert_testdata_optimal(self):
        data = self.get_testdata(1000)
        start_time = time.time()
        await self.store.execute_multi("INSERT into pending_partials (inserted_time, launcher_id, sp_hash, pool_contract_puzzle_hash, proof_of_space_hash, end_of_sub_slot, points_received) "
        "values (UNIX_TIMESTAMP(), %s,%s,%s,%s,%s,%s)", data)
        print ("test_insert_testdata_optimal time:", time.time() - start_time)

    async def test_get_pending_point_partials(self):
        recent_record_seconds = 3
        start_time = time.time()
        results = await self.store.get_pending_point_partials(recent_record_seconds)
        print('Result size: ', len(results))
        print ("test_get_pending_point_partials time:", time.time() - start_time)

    async def test_executemany(self):
        """
        - Slow, but can execute 30k queries.
        - 30k queries = 20.1s
        """
        test_data = self.get_testdata(30000)
        data = [f[0] for f in test_data]
        start_time = time.time()
        async with self.store.pool() as (connection, cursor):
            await cursor.executemany(
                f'UPDATE pending_partials set end_of_sub_slot=0 WHERE launcher_id=%s', data)
            await connection.commit()
        print ("test_executemany time:", time.time() - start_time)

    async def test_execute_in(self):
        """
        - Very quick, with warning: Memory capacity of 8388608 bytes for 'range_optimizer_max_mem_size'
        - 30k values = 0.4s
        """
        test_data = self.get_testdata(30000)
        data = [f[0] for f in test_data]
        start_time = time.time()
        async with self.store.pool() as (connection, cursor):
            await cursor.execute(
                f'UPDATE pending_partials set end_of_sub_slot=1 WHERE launcher_id in ({"%s," * (len(data) - 1)}%s)', data)
            await connection.commit()
        print ("test_execute_in time:", time.time() - start_time)


    async def asyncTearDown(self):
        await self.store.close()


if __name__ == "__main__":
    unittest.main()
