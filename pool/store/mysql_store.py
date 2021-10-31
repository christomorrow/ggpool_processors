from pathlib import Path
import time
from typing import Optional, Set, List, Tuple, Dict, Sequence
from contextlib import asynccontextmanager
import asyncio
import warnings
from collections import OrderedDict
import socket
import json
import aiomysql
import logging
import ssl

from blspy import G1Element
from chia.pools.pool_wallet_info import PoolState
from chia.types.coin_spend import CoinSpend
from chia.util.ints import uint64, uint32
from chia.types.blockchain_format.coin import Coin
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.types.coin_record import CoinRecord

from .abstract import AbstractPoolStore
from ..record import (
    FarmerRecord, PendingPartialRecord, CollectedCoinRecord, FarmerPointRecord,
    FarmerXchRecord, TestResultRecord, StatResultRecord, VmConfig)
from ..util import RequestMetadata, maybe_to_number

# Ignore spams from aiomysql.
warnings.filterwarnings('ignore', module=r"aiomysql")

USER = "dbmasteruser"
DATABASE = "chia"

# Production requires SSL and encrypted password from locally stored file ~/.keys/db_key
PROD_HOST = "ls-831503ad0e7b4008f6d3eee7c778d6415e017808.ce5uedqhqlam.us-west-2.rds.amazonaws.com"
ENCRYPTED_KEY = b'gAAAAABhfPOa1NieJip1etkBQ2OhP1tTTosfMeGEUldayW3BkTSJSM37ZB4kR_zG7dmvck7Bx-THp9AnHuNvMOKzanh3VlDxaNWwK_T-2RV5ybIXnsyhZlWCeDrrE6DS8hbZVhCmzwuI'
KEY_NAME = 'db_key'

STAGING_HOST = "ls-a90751c0c73a541369f0f823d72e7a2f408419f0.ce5uedqhqlam.us-west-2.rds.amazonaws.com"
STAGING_PASS = "Pi3UD~rMo]TR-&ELBi(d{,C%>yv0*E?*"
MIN_CONNECTION = 6
OPTIMAL_UPDATE_SIZE = 250  # Optimal number of queries per connection 2GB ram.


class MySqlPoolStore(AbstractPoolStore):

    def __init__(self, db_name=''):
        super().__init__()
        self.db_pool = None
        self.db_name = db_name
        self.hostname = socket.gethostname()

    async def connect(self, loop=None, init_vm_name=False, mode=None):
        if mode == "prod":
            host = PROD_HOST
            pass_wd = key_gen.decrypt_message(KEY_NAME, ENCRYPTED_KEY)
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLSv1)
            ctx.check_hostname = False
            pem_path = os.path.join(os.path.expanduser("~"), ".ssh/rds-combined-ca-bundle.pem")
            ctx.load_verify_locations(cafile="~/.ssh/ca.pem")
        else:
            host = STAGING_HOST
            pass_wd = STAGING_PASS
        if not loop:
            loop = asyncio.get_event_loop()
        self.db_pool = await aiomysql.create_pool(host=host, port=3306,
                                                  user=USER, password=pass_wd,
                                                  db=self.db_name, loop=loop,
                                                  minsize=MIN_CONNECTION, maxsize=30,
                                                  autocommit=True,
                                                  pool_recycle=360)
        self.vm_name = ""
        if init_vm_name:
            await self.set_vm_name()

    async def set_vm_name(self):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT value FROM pool_configs WHERE hostname=%s AND name='vm_name'",
                (self.hostname),
            )
            row = await cursor.fetchone()
            if not row:
                raise ValueError("vm_name not defined for %s" % self.hostname)
            self.vm_name = row[0]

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

    @staticmethod
    def _row_to_farmer_record(row) -> FarmerRecord:
        return FarmerRecord(
            bytes.fromhex(row[1]),
            bytes.fromhex(row[2]),
            row[3],
            bytes.fromhex(row[4]),
            G1Element.from_bytes(bytes.fromhex(row[5])),
            CoinSpend.from_bytes(row[6]),
            PoolState.from_bytes(row[7]),
            row[8],
            row[9],
            row[10],
            True if row[11] == 1 else False,
            row[12],
            row[13]
        )

    async def add_farmer_record(self, farmer_record: FarmerRecord, metadata: RequestMetadata):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "INSERT INTO farmers VALUES(NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL)",
                (
                    farmer_record.launcher_id.hex(),
                    farmer_record.p2_singleton_puzzle_hash.hex(),
                    str(farmer_record.delay_time),
                    farmer_record.delay_puzzle_hash.hex(),
                    bytes(farmer_record.authentication_public_key).hex(),
                    bytes(farmer_record.singleton_tip),
                    bytes(farmer_record.singleton_tip_state),
                    str(farmer_record.points),
                    str(farmer_record.difficulty),
                    farmer_record.payout_instructions,
                    int(farmer_record.is_pool_member),
                    str(farmer_record.xch),
                    farmer_record.discount,
                ),
            )
            await connection.commit()

    async def update_farmer_record(self, farmer_record: FarmerRecord, metadata: RequestMetadata):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "UPDATE farmers SET "
                "p2_singleton_puzzle_hash=%s, "
                "delay_time=%s, "
                "delay_puzzle_hash=%s, "
                "authentication_public_key=%s, "
                "singleton_tip=%s, "
                "singleton_tip_state=%s, "
                "difficulty=%s, "
                "payout_instructions=%s, "
                "is_pool_member=%s "
                "WHERE launcher_id=%s",
                (
                    farmer_record.p2_singleton_puzzle_hash.hex(),
                    str(farmer_record.delay_time),
                    farmer_record.delay_puzzle_hash.hex(),
                    bytes(farmer_record.authentication_public_key).hex(),
                    bytes(farmer_record.singleton_tip),
                    bytes(farmer_record.singleton_tip_state),
                    str(farmer_record.difficulty),
                    farmer_record.payout_instructions,
                    int(farmer_record.is_pool_member),
                    farmer_record.launcher_id.hex(),
                ),
            )
            await connection.commit()

    async def get_farmer_record(self, launcher_id: bytes32) -> Optional[FarmerRecord]:
        # TODO(pool): use cache
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT * from farmers where launcher_id=%s",
                (launcher_id.hex(),),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            return self._row_to_farmer_record(row)

    async def update_difficulty(self, launcher_id: bytes32, difficulty: uint64):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                f"UPDATE farmers SET difficulty=%s WHERE launcher_id=%s", (str(difficulty), launcher_id.hex())
            )
            await connection.commit()

    async def update_singleton(
        self,
        launcher_id: bytes32,
        singleton_tip: CoinSpend,
        singleton_tip_state: PoolState,
        is_pool_member: bool,
    ):
        if is_pool_member:
            entry = (bytes(singleton_tip), bytes(singleton_tip_state), 1, launcher_id.hex())
        else:
            entry = (bytes(singleton_tip), bytes(singleton_tip_state), 0, launcher_id.hex())

        async with self.pool() as (connection, cursor):
            await cursor.execute(
                f"UPDATE farmers SET singleton_tip=%s, singleton_tip_state=%s, is_pool_member=%s WHERE launcher_id=%s",
                (entry),
            )
            await connection.commit()

    async def get_pay_to_singleton_phs(self, start_index: int) -> Set[bytes32]:
        async with self.pool() as (connection, cursor):
            # Order by descending so we can grab the index in the first row.
            # TODO: filter out obsolete farmers.
            await cursor.execute("SELECT p2_singleton_puzzle_hash, id from farmers WHERE id > %s ORDER BY id DESC", start_index)
            rows = await cursor.fetchall()
            all_phs: Set[bytes32] = set()
            for row in rows:
                all_phs.add(bytes32(bytes.fromhex(row[0])))
            if rows:
              start_index = int(rows[0][1])
            return all_phs, start_index

    async def get_farmer_records_for_p2_singleton_phs(self, puzzle_hashes: Set[bytes32]) -> List[FarmerRecord]:
        if len(puzzle_hashes) == 0:
            return []
        puzzle_hashes_db = tuple([ph.hex() for ph in list(puzzle_hashes)])
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                f'SELECT * from farmers WHERE p2_singleton_puzzle_hash in ({"%s," * (len(puzzle_hashes_db) - 1)}%s)',
                (puzzle_hashes_db),
            )
            rows = await cursor.fetchall()
            return [self._row_to_farmer_record(row) for row in rows]

    async def get_farmer_points_info(self) -> List[FarmerPointRecord]:
        async with self.pool() as (connection, cursor):
            await cursor.execute(f"SELECT launcher_id, points, discount from farmers WHERE points > 0")
            rows = await cursor.fetchall()
            return [FarmerPointRecord(
                bytes.fromhex(launcher_id), points, discount
            ) for launcher_id, points, discount in rows]

    async def get_farmer_xch_and_payout_instructions(self, payout_threshold: uint64) -> List[Tuple[uint64, bytes]]:
        async with self.pool() as (connection, cursor):
            await cursor.execute(f"SELECT launcher_id, xch, payout_instructions from farmers WHERE xch>%s", str(payout_threshold))
            rows = await cursor.fetchall()
            return [FarmerXchRecord(
                bytes.fromhex(launcher_id), xch, bytes.fromhex(payout_instructions)
            ) for launcher_id, xch, payout_instructions in rows]

    async def increment_farmer_xch(self, payout_list: List[Tuple]):
        """
        This query executes on all farmers with xch > 0.
        """
        await self.execute_multi(
            "UPDATE farmers set xch=xch+%s WHERE launcher_id=%s", payout_list)

    async def clear_farmer_xch_and_insert_payouts(self, farmer_xch_records: List[FarmerXchRecord]):
        """Clear farmer's xch and add to payouts records for processing payment."""
        async with self.pool() as (connection, cursor):
            launcher_ids = [farmer.launcher_id.hex() for farmer in farmer_xch_records]
            await cursor.execute(
                f'UPDATE farmers SET xch=0 WHERE launcher_id IN ({"%s," * (len(launcher_ids) - 1)}%s)',
                launcher_ids)

            #  Add pending payouts.
            batch_id = time.time_ns()
            data = [(
                farmer.launcher_id.hex(),
                farmer.payout_instructions.hex(),
                str(farmer.xch),
                batch_id
                ) for farmer in farmer_xch_records]
            await cursor.executemany(
                "INSERT into payouts (launcher_id, payout_instructions, xch, batch_id) VALUES(%s, %s, %s, %s)", data)
            await connection.commit()
            return batch_id

    async def update_payment_status(self, payment_targets: List, is_confirmed: bool, confirmed_block: uint32=None):
        async with self.pool() as (connection, cursor):
            launcher_ids = [target["launcher_id"] for target in payment_targets if "launcher_id" in target]
            batch_id = payment_targets[0].get("batch_id")
            if batch_id:
                await cursor.execute(
                    "UPDATE payouts SET is_confirmed=%s, confirmed_block=%s WHERE batch_id=%s",
                    (int(is_confirmed), str(confirmed_block), batch_id))
            else:
                pool_fee_ids = [target["pool_fee_id"] for target in payment_targets if "pool_fee_id" in target]
                if pool_fee_ids:
                    await cursor.execute(
                        f'UPDATE pool_fee_payouts SET is_confirmed=%s, confirmed_block=%s WHERE id IN ({"%s," * (len(pool_fee_ids) - 1)}%s)',
                        [int(is_confirmed), str(confirmed_block)] + pool_fee_ids)

    async def confirm_partials(self, partials: List[PendingPartialRecord]):
        partial_ids = [str(partial.id) for partial in partials]
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                f'UPDATE partials SET is_valid=1 WHERE id IN ({"%s," * (len(partial_ids) - 1)}%s)',
                partial_ids)
            await connection.commit()

    async def invalidate_partials(self, partials: List[PendingPartialRecord]):
        partial_ids = [str(partial.id) for partial in partials]
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                f'UPDATE partials SET is_valid=-1 WHERE id IN ({"%s," * (len(partial_ids) - 1)}%s)',
                partial_ids)
            await connection.commit()

    async def update_farmer_points(self, farmer_to_points: Dict):
        data = [(point, launcher_id) for launcher_id, point in farmer_to_points.items()]
        await self.execute_multi(
            "UPDATE farmers SET points=%s WHERE launcher_id=%s", data)

    async def add_pending_point_partials(self, pending_partials):
        """
        TODO: Optimize for multiple connections.
        """
        data = []
        for partial, points_received in pending_partials:
          data.append((
              partial.payload.launcher_id.hex(),
              partial.payload.sp_hash.hex(),
              partial.payload.proof_of_space.pool_contract_puzzle_hash.hex(),
              partial.payload.proof_of_space.get_hash().hex(),
              int(partial.payload.end_of_sub_slot),
              str(points_received)
          ))
        async with self.pool() as (connection, cursor):
            await cursor.executemany(
                "INSERT into partials (timestamp_epoc, launcher_id, sp_hash, "
                "pool_contract_puzzle_hash, proof_of_space_hash, end_of_sub_slot, points_received) "
                "VALUES (UNIX_TIMESTAMP(), %s,%s,%s,%s,%s,%s)", data)
            await connection.commit()

    async def get_pending_point_partials(self, partial_confirmation_delay: int, last_index: int):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT id, launcher_id, sp_hash, pool_contract_puzzle_hash, proof_of_space_hash, "
                "end_of_sub_slot, points_received FROM partials WHERE timestamp_epoc < (UNIX_TIMESTAMP() - %s) "
                "AND is_valid=0 AND id > %s ORDER BY id ASC",
                (partial_confirmation_delay, last_index)
            )
            rows = await cursor.fetchall()
            partial_records = [
                PendingPartialRecord(
                    row[0],
                    bytes.fromhex(row[1]),
                    bytes.fromhex(row[2]),
                    bytes.fromhex(row[3]),
                    bytes.fromhex(row[4]),
                    True if row[5] == 1 else False,
                    row[6]
                ) for row in rows]
            if rows:
                last_index = rows[-1][0]
            return partial_records, last_index

    async def get_recent_partials(self, launcher_id: bytes32, count: int) -> List[Tuple[uint64, uint64]]:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT timestamp_epoc, points_received from partials WHERE launcher_id=%s ORDER BY timestamp_epoc DESC LIMIT %s",
                (launcher_id.hex(), count),
            )
            rows = await cursor.fetchall()
            ret: List[Tuple[uint64, uint64]] = [(uint64(timestamp_epoc), uint64(points_received)) for timestamp_epoc, points_received in rows]
            return ret

    async def get_all_partials(self, partial_window_time_secs: int):
        start_window_time = time.time() - partial_window_time_secs
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT launcher_id, timestamp_epoc, points_received from partials "
                "WHERE timestamp_epoc > %s AND is_valid=1 ORDER BY timestamp_epoc ASC",
                (start_window_time)
            )
            rows = await cursor.fetchall()
            partial_dict = dict((row[0], []) for row in rows)
            for row in rows:
                partial_dict[row[0]].append((row[1], row[2]))
            return partial_dict

    async def add_coin_to_be_collected(self, coin_record: CoinRecord):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "INSERT IGNORE INTO collected_coins (coin_hash, amount, confirmed_block) "
                "values (%s,%s,%s)",
                (coin_record.coin.get_hash().hex() , str(coin_record.coin.amount), str(coin_record.confirmed_block_index)))
            await connection.commit()

    async def update_collected_coin(self, coin: Coin, is_confirmed: bool):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "UPDATE collected_coins SET is_confirmed=%s WHERE coin_hash=%s", (int(is_confirmed), coin.get_hash().hex()))
            await connection.commit()

    async def get_collected_coins(self):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT coin_hash, amount from collected_coins WHERE distributed is NULL AND is_confirmed=1")
            rows = await cursor.fetchall()
            ret: List[CollectedCoinRecord] = [
                CollectedCoinRecord(bytes.fromhex(coin_hash), uint64(amount)) for coin_hash, amount in rows]
            return ret

    async def mark_coin_distributed(self, collected_coins: List[CollectedCoinRecord]):
        data = [str(coin.coin_hash) for coin in collected_coins]
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                f'UPDATE collected_coins SET distributed=1 WHERE coin_hash IN ({"%s," * (len(data) - 1)}%s)', data)
            await connection.commit()

    async def add_pool_fee(self, xch: uint64):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT id from pool_fee_payouts WHERE is_confirmed != 1")
            row = await cursor.fetchone()
            if row:
                await cursor.execute(
                    "UPDATE pool_fee_payouts SET xch=xch+%s WHERE id=%s", (str(xch), row[0]))
            else:
                await cursor.execute(
                    "INSERT into pool_fee_payouts (xch) VALUES (%s)", str(xch))
            await connection.commit()

    async def get_pool_fee_payment(self, pool_fee_payout_threshold: uint64):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT id, xch from pool_fee_payouts WHERE is_confirmed != 1 AND xch>%s",
                str(pool_fee_payout_threshold))
            row = await cursor.fetchone()
            if row:
                return uint64(row[1]), row[0]
            return 0, None

    async def get_pool_configs(self, hostname: str, timestamp: int=0) -> Dict:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT name, value, UNIX_TIMESTAMP(timestamp) FROM pool_configs WHERE "
                "(hostname=%s OR hostname='global') AND UNIX_TIMESTAMP(timestamp) > %s",
                (hostname, timestamp),
            )
            rows = await cursor.fetchall()
            if rows:
                timestamp = int(rows[0][2])
                return dict([(row[0], maybe_to_number(row[1])) for row in rows]), timestamp
            return None, None

    async def get_test_case_id(self, case_name: str) -> int:
        """Creates or get current test case."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT group_id FROM test_cases WHERE vm_name=%s AND case_name=%s AND is_complete is NULL",
                (self.vm_name, case_name))
            row = await cursor.fetchone()
            if row:
              return int(row[0])
            now = int(time.time())
            return now

    async def init_test_names(self, group_id: uint64, case_name: str, test_names: List[str]):
        """Creates or get current test case."""
        query = ("INSERT IGNORE INTO test_cases (vm_name, group_id, case_name, test_name) "
                 "VALUES(%s, %s, %s, %s)")
        data = [(self.vm_name, str(group_id), case_name, name) for name in test_names]
        async with self.pool() as (connection, cursor):
            await cursor.executemany(query, data)
            await connection.commit()

    async def update_test_results(self, results: List[TestResultRecord]):
        """Creates or get current test case."""
        query = ("UPDATE test_cases SET message=%s, passes=passes+%s, fails=fails+%s, result=%s "
                 "WHERE vm_name=%s AND group_id=%s AND case_name=%s AND test_name=%s")
        data = [(
            result.message or 'NULL',
            int(result.result == 'pass'),
            int(result.result == 'fail'),
            result.result,
            self.vm_name,  # WHERE begins.
            str(result.group_id),
            result.case_name,
            result.test_name
            ) for result in results]
        async with self.pool() as (connection, cursor):
            await cursor.executemany(query, data)
            await connection.commit()

    async def add_stat_results(self, stats: List[StatResultRecord]):
        """Creates or get current test case."""
        query = ("INSERT INTO statistics (vm_name, case_name, stat_name,"
                "timestamp_epoc, value, unit, count, type) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)")
        data = [(
            self.vm_name,
            stat.case_name,
            stat.stat_name,
            str(stat.timestamp),
            str(stat.value),
            stat.unit,
            str(stat.count),
            stat.type
            ) for stat in stats]
        async with self.pool() as (connection, cursor):
            await cursor.executemany(query, data)
            await connection.commit()

    async def get_vm_configs(self, timestamp: int) -> Tuple[VmConfig, int]:
        """Creates or get current test case."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT UNIX_TIMESTAMP(timestamp), name, setting, type, status "
                "FROM vm_configs WHERE vm_name=%s AND UNIX_TIMESTAMP(timestamp)>%s",
                (self.vm_name, timestamp))
            rows = await cursor.fetchall()
            if not rows:
                return None, timestamp
            timestamp = max(int(r[0]) for r in rows)
            configs = OrderedDict()  # More predicatable process launch order.
            for row in rows:
                configs[row[1]] = (row[2], row[3], row[4])
            return VmConfig(configs), timestamp

    async def update_process_status(self, process_name: str, status: str, ip_address: str=None):
        async with self.pool() as (connection, cursor):
            # Don't allow |timestamp| to auto-update so we don't trigger new config event.
            if ip_address:
                await cursor.execute(
                    "UPDATE vm_configs SET status=%s, timestamp=timestamp, last_update=now(), "
                    "ip_address=%s WHERE vm_name=%s AND name=%s",
                    (status, ip_address, self.vm_name, process_name))
            else:
                await cursor.execute(
                    "UPDATE vm_configs SET status=%s, timestamp=timestamp, last_update=now() WHERE "
                    "vm_name=%s AND name=%s",
                    (status, self.vm_name, process_name))
            await connection.commit()

    async def get_rpc_client_ips(self, process_name:str, region: str) -> List[str]:
        """Returns a list of rpc clients available for this machine."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT ip_address FROM vm_configs WHERE name=%s AND setting='start' "
                "AND status!='stopped' AND (region=%s OR vm_name=%s)",
                (process_name, region, self.vm_name))
            rows = await cursor.fetchall()
            return set(r[0] for r in rows if r[0])

    async def update_pool_data(self, name: str, value: str=None, json_value: Dict=None, type: str=None):
        """Update abitrary data in pool_data table."""
        json_value = json.dumps(json_value) if json_value else '{}'
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "INSERT INTO TABLE pool_data (name, value, json_value, type) VALUES(%s, %s, %s, %s) "
                "ON DUPLICATE KEY UPDATE value=%s, json_value=%s, type=%s",
                (name, value, json_value, type))

    async def delete_stale_data(self) -> List[str]:
        """Update abitrary data in pool_data table."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "DELETE FROM partials WHERE from_unixtime(timestamp_epoc) < now() - interval 3 DAY")
            await connection.commit()
            if cursor.rowcount:
                logging.info("Cleared %s obsolete partial rows.", cursor.rowcount)
            await cursor.execute(
                "DELETE FROM statistics WHERE from_unixtime(timestamp_epoc) < now() - interval 14 DAY")
            await connection.commit()
            if cursor.rowcount:
                logging.info("Cleared %s obsolete statistics rows.", cursor.rowcount)
