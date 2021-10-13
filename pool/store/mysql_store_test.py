import time
import unittest.mock


import unittest
import asyncio
from unittest import IsolatedAsyncioTestCase
from .mysql_store import MySqlPoolStore
from . import mysql_store
from .mysql_store_create import db_connection
from contextlib import asynccontextmanager


class PartialMock:

    def __init__(self, launcher_id, sp_hash, pool_contract_puzzle_hash,
                 proof_of_space_hash, end_of_sub_slot):
        self.payload = unittest.mock.Mock()
        self.payload.launcher_id = bytes.fromhex(launcher_id)
        self.payload.sp_hash = bytes.fromhex(sp_hash)
        self.payload.end_of_sub_slot = end_of_sub_slot
        self.payload.proof_of_space = unittest.mock.Mock()
        self.payload.proof_of_space.pool_contract_puzzle_hash = bytes.fromhex(pool_contract_puzzle_hash)
        self.payload.proof_of_space.get_hash = unittest.mock.Mock(return_value=bytes.fromhex(proof_of_space_hash))


class MysqlStoreStressTest(IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.loop = asyncio.get_event_loop()
        self.loop.run_until_complete(self.setUpAsync())

    async def setUpAsync(self):
        start_time = time.time()
        self.store = MySqlPoolStore(db_name=mysql_store.DATABASE)
        await self.store.connect(self.loop)

    async def _empty_testdata(self, table):
        async with self.store.pool() as (connection, cursor):
            await cursor.execute("TRUNCATE TABLE %s" % table)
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


    async def test_add_pending_point_partials(self):
        await self._empty_testdata("partials")
        partials = [
            (PartialMock(
                "20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173",
                "638b1cfbcd90ac9afd65a9583ef2c7bd9ab581c705494abd792eb8d9b33133a5",
                "84168ddae241da56efbb8db49334384096c23d08ce2540cbe06d234784f6aef9",
                "c7eed85a79b5e4ace4b5145ada98af99b2d6fd8071dc56c6603687ea83e33015",
                0
             ),
            11),
            (PartialMock(
                "20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173",
                "2e92502018ec5efeb5ad06010afaab145ef2d7f1e2129d92e91d1ce1af85597b",
                "84168ddae241da56efbb8db49334384096c23d08ce2540cbe06d234784f6aef9",
                "1f09ca94ae16de35e1ac5a7ca62cad164a916e94a535059abb41e4c549a1fc6e",
                0
             ),
            11),
        ]
        await self.store.add_pending_point_partials(partials)
        time.sleep(3)
        partial_records, last_index = await self.store.get_pending_point_partials(
            partial_confirmation_delay=2,
            last_index=0
        )
        print("\nPartials: %s" % len(partial_records), last_index)


    async def asyncTearDown(self):
        await self.store.close()


if __name__ == "__main__":
    unittest.main()
