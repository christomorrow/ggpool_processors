from pathlib import Path
import time
from typing import Optional, Set, List, Tuple, Dict, Sequence
from collections import OrderedDict
import socket
import json
import aiomysql
import os
import logging
import pprint
from datetime import datetime, timedelta
import gzip
import traceback
from blspy import G1Element
from aiocache import cached, Cache
import warnings

from chia.pools.pool_wallet_info import PoolState
from chia.types.coin_spend import CoinSpend
from chia.util.ints import uint64, uint32
from chia.types.blockchain_format.coin import Coin
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.types.coin_record import CoinRecord
from chia.wallet.transaction_record import TransactionRecord
from chia.protocols.pool_protocol import PostPartialRequest

from ..record import (
    FarmerRecord, PendingPartialRecord, CollectedCoinRecord,
    FarmerXchRecord, TestResultRecord, StatResultRecord, VmConfig, PendingPayoutRecord, MojoPayoutRecord)
from ..util import maybe_to_number, datetime_format_iso, datetime_utcnow_iso, datetime_format
from ..api_protocol import FarmerInfo, PoolInfo, AccountInfo, AccountSetting
from .promotion_record import Promotion
from . import promotion_record
from .. import api_protocol
from .mysql_store import MysqlStore
from . import pool_data_record

warnings.filterwarnings("ignore", module=r"aiocache")
logging.getLogger("aiocache.base").setLevel(logging.WARNING)


class PoolStore(MysqlStore):

    @staticmethod
    def _row_to_farmer_record(row) -> FarmerRecord:
        return FarmerRecord(
            bytes.fromhex(row[0]),
            bytes.fromhex(row[1]),
            row[2],
            bytes.fromhex(row[3]),
            G1Element.from_bytes(bytes.fromhex(row[4])),
            CoinSpend.from_bytes(row[5]),
            PoolState.from_bytes(row[6]),
            row[7],
            row[8],
            row[9],
            bool(row[10]),
            row[11],
            row[12],
            row[13]
        )

    async def add_farmer_record(self, farmer_record: FarmerRecord):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "INSERT IGNORE INTO farmers (launcher_id, p2_singleton_puzzle_hash, delay_time, "
                "delay_puzzle_hash, authentication_public_key, singleton_tip, singleton_tip_state,"
                "points, difficulty, payout_instructions, is_pool_member, region) "
                "VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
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
                    farmer_record.region
                ),
            )
            await connection.commit()

    async def update_farmer_sub_record(self, farmer_record: FarmerRecord):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "UPDATE farmers SET "
                "authentication_public_key=%s, "
                "payout_instructions=%s, "
                "region=%s "
                "WHERE launcher_id=%s",
                (
                    bytes(farmer_record.authentication_public_key).hex(),
                    farmer_record.payout_instructions,
                    farmer_record.region,
                    farmer_record.launcher_id.hex()
                ),
            )
            await connection.commit()

    @cached(ttl=30, cache=Cache.MEMORY)
    async def get_farmer_record(self, launcher_id: bytes32) -> Optional[FarmerRecord]:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT launcher_id, p2_singleton_puzzle_hash, delay_time, delay_puzzle_hash, "
                "authentication_public_key, singleton_tip, singleton_tip_state, points, difficulty,"
                "payout_instructions, is_pool_member, xch, discount, region "
                "FROM farmers WHERE launcher_id=%s", launcher_id.hex())
            row = await cursor.fetchone()
            if row is None:
                return None
            return self._row_to_farmer_record(row)

    @cached(ttl=60, cache=Cache.MEMORY)
    async def get_farmer_record_with_harvester(self, launcher_id: bytes32, harvester_id="") -> Optional[FarmerRecord]:
        """Not used ATM."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT farmers.launcher_id, p2_singleton_puzzle_hash, delay_time, delay_puzzle_hash, "
                "authentication_public_key, singleton_tip, singleton_tip_state, points, "
                "harvesters.difficulty, payout_instructions, is_pool_member, xch, discount, region "
                "FROM farmers LEFT JOIN harvesters ON farmers.launcher_id=harvesters.launcher_id "
                "AND harvesters.harvester_id=%s WHERE farmers.launcher_id=%s",
                (harvester_id, launcher_id.hex()))
            row = await cursor.fetchone()
            if row is None:
                return None
            return self._row_to_farmer_record(row)

    async def get_farmer_records_for_p2_singleton_phs(self, puzzle_hashes: Set[bytes32]) -> List[FarmerRecord]:
        if len(puzzle_hashes) == 0:
            return []
        puzzle_hashes_db = tuple([ph.hex() for ph in list(puzzle_hashes)])
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                'SELECT launcher_id, p2_singleton_puzzle_hash, delay_time, delay_puzzle_hash, '
                'authentication_public_key, singleton_tip, singleton_tip_state, points, 0, '
                'payout_instructions, is_pool_member, xch, discount, region '
                f'FROM farmers WHERE p2_singleton_puzzle_hash in ({"%s," * (len(puzzle_hashes_db) - 1)}%s)',
                (puzzle_hashes_db)
            )
            rows = await cursor.fetchall()
            return [self._row_to_farmer_record(row) for row in rows]

    async def add_harvester(self, launcher_id, harvester_id):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "INSERT IGNORE INTO harvesters (launcher_id, harvester_id) "
                "values (%s,%s)", (launcher_id, harvester_id))
            await connection.commit()

    async def update_difficulties(self, difficulties: List[Tuple]):
        await self.execute_multi(
            "UPDATE farmers SET difficulty=%s WHERE launcher_id=%s", difficulties)

    async def get_all_difficulties(self):
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT launcher_id, difficulty FROM farmers")
            rows = await cursor.fetchall()
            return dict(rows)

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
                "UPDATE farmers SET singleton_tip=%s, singleton_tip_state=%s, is_pool_member=%s "
                "WHERE launcher_id=%s", (entry),
            )
            await connection.commit()

    async def get_pay_to_singleton_phs(self) -> Set[bytes32]:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT p2_singleton_puzzle_hash from farmers WHERE points > 0")
            rows = await cursor.fetchall()
            all_phs: Set[bytes32] = set()
            for row in rows:
                all_phs.add(bytes32(bytes.fromhex(row[0])))
            return all_phs

    async def get_farmer_payout_instructions(self) -> List[FarmerXchRecord]:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT launcher_id, payout_instructions from farmers WHERE points>0")
            rows = await cursor.fetchall()
            return [FarmerXchRecord(
                bytes.fromhex(launcher_id), 0, bytes.fromhex(payout_instructions)
            ) for launcher_id, payout_instructions in rows]

    async def get_farmer_xch_and_payout_instructions(self, payout_threshold: uint64) -> List[FarmerXchRecord]:
        async with self.pool() as (connection, cursor):
            await cursor.execute(f"SELECT launcher_id, xch, payout_instructions from farmers WHERE xch>%s", str(payout_threshold))
            rows = await cursor.fetchall()

            await cursor.execute("SELECT launcher_id, payout_instruction FROM accounts WHERE payout_address_verified=1")
            payout_rows = await cursor.fetchall()
            alt_payout_addresses = {r[0]: bytes.fromhex(r[1]) for r in payout_rows if r[1]}

            farmer_records = []
            for launcher_id, xch, payout_instructions in rows:
                payout_instructions = alt_payout_addresses.get(launcher_id, bytes.fromhex(payout_instructions))
                farmer_records.append(FarmerXchRecord(bytes.fromhex(launcher_id), xch, payout_instructions))
            return farmer_records

    async def increment_farmer_xch(self, payout_list: List[Tuple]):
        """This query executes on all farmers with xch > 0."""
        await self.execute_multi(
            "UPDATE farmers set xch=xch+%s, block_reward=%s WHERE launcher_id=%s", payout_list)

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

    async def update_payment_status(self, payment_targets: List, transaction: TransactionRecord):
        async with self.pool() as (connection, cursor):
            batch_id = payment_targets[0].get("batch_id")
            pool_fee_id = payment_targets[0].get("pool_fee_id")
            confirmed_at_height = str(transaction.confirmed_at_height)
            coin_hash = transaction.additions[0].parent_coin_info.hex()
            if batch_id:
                await cursor.execute(
                    "UPDATE payouts SET is_confirmed=1, confirmed_block=%s, coin_hash=%s WHERE batch_id=%s",
                    (confirmed_at_height, coin_hash, batch_id))

                # Increment farmer total paid.
                data = [(str(p["amount"]), p["launcher_id"]) for p in payment_targets]
                await self.execute_multi(
                    "UPDATE farmers SET total_paid_xch=(total_paid_xch+%s) WHERE launcher_id=%s", data)

            elif pool_fee_id:
                await cursor.execute(
                    "UPDATE pool_fee_payouts SET is_confirmed=1, confirmed_block=%s, coin_hash=%s "
                    "WHERE id=%s", (int(is_confirmed), confirmed_at_height,
                    coin_hash, pool_fee_id))

    async def update_failed_payment_status(self, payment_targets: List):
        async with self.pool() as (connection, cursor):
            batch_id = payment_targets[0].get("batch_id")
            pool_fee_id = payment_targets[0].get("pool_fee_id")
            if batch_id:
                await cursor.execute(
                    "UPDATE payouts SET is_confirmed=-1 WHERE batch_id=%s", batch_id)
            elif pool_fee_id:
                await cursor.execute(
                    "UPDATE pool_fee_payouts SET is_confirmed=-1 WHERE id=%s", pool_fee_id)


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
        now = int(time.time())
        data = [(point, now, launcher_id) for launcher_id, point in farmer_to_points.items()]
        if data:
            await self.execute_multi(
                "UPDATE farmers SET points=%s, point_batch_id=%s WHERE launcher_id=%s", data)

        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "UPDATE farmers SET points=0 WHERE point_batch_id!=%s AND points > 0", now)
            await connection.commit()

    async def add_pending_point_partials(self, pending_partials):
        data = []
        for partial, points_received in pending_partials:
          data.append((
              partial.payload.launcher_id.hex(),
              partial.payload.sp_hash.hex(),
              partial.payload.proof_of_space.pool_contract_puzzle_hash.hex(),
              partial.payload.proof_of_space.get_hash().hex(),
              int(partial.payload.end_of_sub_slot),
              str(points_received),
              partial.payload.harvester_id.hex()
          ))
        async with self.pool() as (connection, cursor):
            await cursor.executemany(
                "INSERT IGNORE into partials (timestamp_epoc, launcher_id, sp_hash, "
                "pool_contract_puzzle_hash, proof_of_space_hash, end_of_sub_slot, "
                "points_received, harvester_id) "
                "VALUES (UNIX_TIMESTAMP(), %s,%s,%s,%s,%s,%s,%s)", data)
            await connection.commit()

    async def get_pending_point_partials(self, partial_confirmation_delay: int, last_index: int):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT id, launcher_id, sp_hash, pool_contract_puzzle_hash, proof_of_space_hash, "
                "end_of_sub_slot, points_received, harvester_id FROM partials "
                "WHERE timestamp_epoc < (UNIX_TIMESTAMP() - %s) "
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
                    bool(row[5]),
                    row[6],
                    bytes.fromhex(row[7])
                ) for row in rows]
            if rows:
                last_index = rows[-1][0]
            return partial_records, last_index

    async def get_farmer_partials(self, launcher_id: bytes32, count: int) -> List[Tuple[uint64, uint64]]:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT timestamp_epoc, points_received from partials WHERE launcher_id=%s ORDER BY "
                "timestamp_epoc DESC LIMIT %s", (launcher_id.hex(), count),
            )
            rows = await cursor.fetchall()
            ret: List[Tuple[uint64, uint64]] = [
                (uint64(timestamp_epoc), uint64(points_received)) for timestamp_epoc, points_received in rows]
            return ret

    async def get_all_partials(self, partial_window_time_secs: int) -> Dict[str, List[Tuple[uint64, uint64]]]:
        start_window_time = time.time() - partial_window_time_secs
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT launcher_id, timestamp_epoc, points_received, harvester_id from partials "
                "WHERE timestamp_epoc > %s AND is_valid=1 ORDER BY timestamp_epoc ASC",
                (start_window_time)
            )
            rows = await cursor.fetchall()
            partial_dict = dict((row[0], []) for row in rows)
            for row in rows:
                partial_dict[row[0]].append((uint64(row[1]), uint64(row[2]), row[3]))
            return partial_dict

    async def add_coin_to_be_collected(self, coin_record: CoinRecord):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "INSERT IGNORE INTO collected_coins (coin_hash, amount, confirmed_block) "
                "values (%s,%s,%s)",
                (coin_record.coin.get_hash().hex() , str(coin_record.coin.amount),
                str(coin_record.confirmed_block_index)))
            await connection.commit()

    async def update_collected_coin(self, coin: Coin, is_confirmed: bool, launcher_id: bytes32,
                                    block_index: uint32):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "UPDATE collected_coins SET is_confirmed=%s, launcher_id=%s WHERE coin_hash=%s",
                (int(is_confirmed), launcher_id.hex(), coin.get_hash().hex()))

            found_block = FarmerInfo.FoundBlock(
                block_index, datetime_utcnow_iso(), coin.get_hash().hex())
            await cursor.execute(
                "UPDATE farmers SET num_found_block=num_found_block+1, found_block=%s "
                "WHERE launcher_id=%s", (found_block.to_json(), launcher_id.hex()))
            await connection.commit()

    async def get_collected_coin(self):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT coin_hash, amount, confirmed_block, timestamp from collected_coins WHERE "
                "distributed is NULL AND is_confirmed=1 LIMIT 1")
            row = await cursor.fetchone()
            if row:
                return CollectedCoinRecord(
                    bytes.fromhex(row[0]), uint64(row[1]), row[2], datetime_format_iso(row[3]))
            return None

    async def mark_coin_distributed(self, coin_record: CollectedCoinRecord):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "UPDATE collected_coins SET distributed=1 WHERE coin_hash=%s",
                coin_record.coin_hash.hex())
            await connection.commit()

    async def add_pool_fee(self, xch: uint64):
        if xch == 0:
            return
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT id from pool_fee_payouts WHERE is_confirmed is NULL")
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
                "SELECT id, xch from pool_fee_payouts WHERE is_confirmed is NULL AND xch>%s",
                str(pool_fee_payout_threshold))
            row = await cursor.fetchone()
            if row:
                await cursor.execute(
                    "UPDATE pool_fee_payouts SET is_confirmed=0 WHERE id=%s", row[0])
                await connection.commit()
                return uint64(row[1]), row[0]
            return 0, None

    async def get_pool_configs(self, timestamp: int=0) -> Dict:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT name, value FROM pool_configs WHERE "
                "(hostname=%s OR hostname='global') AND UNIX_TIMESTAMP(timestamp) > %s",
                (self.hostname, timestamp),
            )
            rows = await cursor.fetchall()
            if rows:
                return dict([(row[0], maybe_to_number(row[1])) for row in rows]), int(time.time())
            return None, None

    async def get_test_case_id(self, case_name: str) -> int:
        """Creates or get current test case."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT group_id FROM test_cases WHERE vm_name=%s AND case_name=%s AND is_complete is NULL",
                (self.hostname, case_name))
            row = await cursor.fetchone()
            if row:
              return int(row[0])
            now = int(time.time())
            return now

    async def init_test_names(self, group_id: uint64, case_name: str, test_names: List[str]):
        """Creates or get current test case."""
        query = ("INSERT IGNORE INTO test_cases (vm_name, group_id, case_name, test_name) "
                 "VALUES(%s, %s, %s, %s)")
        data = [(self.hostname, str(group_id), case_name, name) for name in test_names]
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
            self.hostname,  # WHERE begins.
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
            self.hostname,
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

    async def get_process_configs(self, timestamp: int) -> Tuple[VmConfig, int]:
        """Creates or get current test case."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT UNIX_TIMESTAMP(timestamp), name, setting, type, status "
                "FROM process_configs WHERE vm_name=%s AND UNIX_TIMESTAMP(timestamp)>%s",
                (self.hostname, timestamp))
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
                    "UPDATE process_configs SET status=%s, timestamp=timestamp, last_update=now(), "
                    "ip_address=%s WHERE vm_name=%s AND name=%s",
                    (status, ip_address, self.hostname, process_name))
            else:
                await cursor.execute(
                    "UPDATE process_configs SET status=%s, timestamp=timestamp, last_update=now() WHERE "
                    "vm_name=%s AND name=%s",
                    (status, self.hostname, process_name))
            await connection.commit()

    async def update_process_setting(self, name: str, setting: str):
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "UPDATE process_configs SET setting=%s, timestamp=timestamp "
                "WHERE vm_name=%s AND name=%s", (setting, self.hostname, name))
            await connection.commit()

    async def get_rpc_client_ips(self, process_name:str, region: str) -> List[str]:
        """Returns a list of rpc clients available for this machine."""
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT ip_address FROM process_configs WHERE name=%s AND setting='start' "
                "AND status!='stopped' AND (region=%s OR vm_name=%s)",
                (process_name, region, self.hostname))
            rows = await cursor.fetchall()
            return set(r[0] for r in rows if r[0])

    async def update_pool_data(self, name: str, value, type: str = "str"):
        """Update abitrary data in pool_data table."""
        name_to_info_cls = pool_data_record.name_to_cls()
        if name in name_to_info_cls:
            value = value.to_json()
            type = "json"
        async with self.pool() as (connection, cursor):
            await cursor.execute("UPDATE pool_data SET value=%s, type=%s WHERE name=%s",
                                 (value, type, name))
            await connection.commit()

    async def get_pool_data(self, name: str):
        """Get computed pool data."""
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT value, type FROM pool_data WHERE name=%s", name)
            row = await cursor.fetchone()
            if row:
                name_to_info_cls = pool_data_record.name_to_cls()
                if name in name_to_info_cls:
                    return name_to_info_cls[name].from_json(row[0])
                elif row[1] == "json":
                    return json.loads(row[0])
                return row[0]
            return None

    async def get_pool_info_data(self):
        """Get last un-processed data index used to compute farmer statistics."""
        # Pool data that gets updated in pool_service.py.
        data_names = [
            "Netspace", "PoolInfo", "Leaderboard", "GlobalInfo", "block_farmed_day",
            "farmer_online", "pool_point"
        ]
        async with self.pool() as (connection, cursor):
            await cursor.execute(f'SELECT name, value, type FROM pool_data WHERE name IN ({"%s," * (len(data_names) - 1)}%s)',
                data_names)
            rows = await cursor.fetchall()
            results = {}
            name_to_info_cls = pool_data_record.name_to_cls()
            for row in rows:
                if row[0] in name_to_info_cls:
                    results[row[0]] = name_to_info_cls[row[0]].from_json(row[1])
                else:
                  results[row[0]] = json.loads(row[1]) if row[2] == 'json' else row[1]
            return results

    async def save_pool_info_data(self, pool_data):
        async with self.pool() as (connection, cursor):
            # pool_data contain all data in pool_data table, here we only save pool info data.
            name_to_info_cls = pool_data_record.name_to_cls()
            for name, value in pool_data.items():
                type = ''
                if name in name_to_info_cls:
                    value = value.to_json()
                    type = 'json'
                await cursor.execute(
                    "UPDATE pool_data SET value=%s, type=%s WHERE name=%s", (value, type, name))
            await connection.commit()

    async def init_pool_info(self):
        """Setup empty pool info json data in table if not exist."""
        name_to_info_cls = pool_data_record.name_to_cls()
        async with self.pool() as (connection, cursor):
            for name, info_cls in name_to_info_cls.items():
                value = info_cls().to_json()
                await cursor.execute(
                    "INSERT IGNORE INTO pool_data (name, value, type) VALUES(%s, %s, 'json')",
                    (name, value))
            await connection.commit()

    async def delete_stale_data(self) -> List[str]:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "DELETE FROM partials WHERE from_unixtime(timestamp_epoc) < now() - interval 14 DAY")
            await connection.commit()
            if cursor.rowcount:
                logging.info("Cleared %s obsolete partial rows.", cursor.rowcount)
            await cursor.execute(
                "DELETE FROM statistics WHERE from_unixtime(timestamp_epoc) < now() - interval 7 DAY")
            await connection.commit()
            if cursor.rowcount:
                logging.info("Cleared %s obsolete statistics rows.", cursor.rowcount)

    async def get_all_farmer_data(self, farmer_infos: List[FarmerInfo]) -> Tuple[List[FarmerInfo], Dict]:
        farmer_info_dict = {f.launcher_id: f for f in farmer_infos}
        farmers = []
        row_dict = {}
        chunk_index = 0
        chunk_size = 256
        async with self.pool(aiomysql.DictCursor) as (connection, cursor):
            while True:
                statistics_col = ", statistics " if not farmer_info_dict else ""
                await cursor.execute(
                    "SELECT launcher_id, points, is_pool_member, xch, timestamp, total_paid_xch, "
                    f"num_found_block, alias, region, payout_instructions, block_reward, found_block {statistics_col}"
                    "FROM farmers ORDER BY id LIMIT %s,%s", (chunk_index, chunk_size))
                rows = await cursor.fetchall()
                if not rows:
                    return farmers, row_dict
                for row in rows:
                    try:
                        if row.get("statistics"):
                            statistics_json = (gzip.decompress(row["statistics"]).decode('utf-8') if row["statistics"] else "{}")
                            farmer = FarmerInfo.from_json(statistics_json)
                        else:
                            farmer = farmer_info_dict.get(row["launcher_id"], FarmerInfo())
                        farmer.launcher_id = row["launcher_id"]
                        farmer.points = int(row["points"])
                        farmer.is_pool_member = bool(row["is_pool_member"])
                        farmer.xch = uint64(row["xch"]) / (10 ** 12)
                        farmer.date = datetime_format_iso(row["timestamp"])
                        farmer.total_paid_xch = uint64(row["total_paid_xch"]) / (10 ** 12)
                        farmer.num_found_block = int(row["num_found_block"])
                        farmer.alias = row["alias"]
                        farmers.append(farmer)
                        row_dict[farmer.launcher_id] = row
                    except Exception as e:
                        logging.error("Exception loading farmers statistics data with "
                                      "launcher_id: %s %s" % (row["launcher_id"], e))
                chunk_index += chunk_size

    async def update_farmer_statistics(self, farmer_infos: List[FarmerInfo], farmer_discounts: Dict, check_integrity: bool):
        # Only farmed computed value is saved to |statistics| column in farmers table.
        data = []
        for farmer in farmer_infos:
            stats = farmer.to_statistics()
            stats_json = gzip.compress(json.dumps(stats).encode('utf-8'), compresslevel=5)
            if farmer_discounts:
                data.append((stats_json, farmer_discounts[farmer.launcher_id], farmer.launcher_id))
            else:
                data.append((stats_json, farmer.launcher_id))
        if farmer_discounts:
            await self.execute_multi(
                "UPDATE farmers SET statistics=%s, discount=%s WHERE launcher_id=%s", data)
        else:
            await self.execute_multi("UPDATE farmers SET statistics=%s WHERE launcher_id=%s", data)
        if check_integrity:
            await self.check_farmer_statistics_integrity(farmer_infos)

    async def check_farmer_statistics_integrity(self, farmer_infos: List[FarmerInfo]):
        def get_farmer_info(launcher_id):
            for farmer in farmer_infos:
                if farmer.launcher_id == launcher_id:
                    return farmer
            return None

        chunk_index = 0
        chunk_size = 256
        async with self.pool(aiomysql.DictCursor) as (connection, cursor):
            while True:
                # TODO: Select only needed columns.
                await cursor.execute(
                    "SELECT launcher_id, statistics FROM farmers ORDER BY id LIMIT %s,%s", (chunk_index, chunk_size))
                rows = await cursor.fetchall()
                if not rows:
                    return
                for row in rows:
                    try:
                        statistics_json = (gzip.decompress(row["statistics"]).decode('utf-8') if row["statistics"] else "{}")
                        FarmerInfo.from_json(statistics_json)
                    except Exception as e:
                        logging.error("Integrity found bad statistics data for launcher_id: %s %s. "
                                      "Attempting to save again..." % (row["launcher_id"], e))
                        farmer = get_farmer_info(row["launcher_id"])
                        if farmer:
                            stats = farmer.to_statistics()
                            stats_json = gzip.compress(json.dumps(stats).encode('utf-8'), compresslevel=5)
                            await cursor.execute("UPDATE farmers SET statistics=%s WHERE launcher_id=%s",
                                                 (stats_json, farmer.launcher_id))
                            await connection.commit()
                        else:
                            logging.error("Integrity check failed to find launcher_id: %s", row["launcher_id"])
                chunk_index += chunk_size

    async def get_recent_partials(self, last_timestamp):
        """Get dict of farmer launcher id to partials.  Used to get farmer statistics."""
        timestamp = last_timestamp - timedelta(minutes = 30)
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT launcher_id, from_unixtime(timestamp_epoc), points_received, is_valid, harvester_id "
                "FROM partials WHERE timestamp_epoc>%s ORDER BY id ASC", timestamp.timestamp()
            )
            rows = await cursor.fetchall()
            result_dict = dict((row[0], {}) for row in rows)
            for row in rows:
                farmer_partials = result_dict[row[0]]
                if row[4] not in farmer_partials:
                    farmer_partials[row[4]] = []
                farmer_partials[row[4]].append(
                    FarmerInfo.Harvester.Partial(datetime_format_iso(row[1]), row[2], row[3]))
            if rows:
                last_timestamp = rows[-1][1]
            return result_dict, last_timestamp

    async def get_recent_payouts(self, last_timestamp):
        """Get dict of farmer launcher id to payouts.  Used to get farmer statistics."""
        # Number of rows we query again for status change.
        # Adjust base on compute_farmer_statistics.loop_interval_secs and time it takes to verify payouts.
        timestamp = last_timestamp - timedelta(minutes = 10)
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT launcher_id, timestamp, is_confirmed, coin_hash, confirmed_block, xch, label "
                "FROM payouts WHERE timestamp_update>%s ORDER BY id ASC", timestamp)
            rows = await cursor.fetchall()
            result_dict = dict((row[0], []) for row in rows)
            for row in rows:
                status = "confirmed" if row[2] == 1 else "pending"
                block = row[4] if row[2] == 1 else "pending"
                coin_id = row[3] if row[3] else "pending"
                amount = uint64(row[5]) / (10 ** 12)
                result_dict[row[0]].append(FarmerInfo.Payout(
                    datetime_format_iso(row[1]), status, coin_id, block, 0, amount, row[6]))
            if rows:
                last_timestamp = rows[-1][1]
            return result_dict, last_timestamp

    async def get_pool_summary(self):
        async with self.pool(aiomysql.DictCursor) as (connection, cursor):
            await cursor.execute(
                "SELECT (SELECT COUNT(*) FROM farmers WHERE is_pool_member=1 AND points > 0) AS farmer_online")
            return await cursor.fetchone()

    async def get_recent_farmed_blocks(self, account_settings: Dict[str, AccountSetting]):
        """Fetches recent win blocks.

        Used in front web-page to show recent win blocks.
        """
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT confirmed_block, coin_hash, launcher_id, is_confirmed, timestamp "
                "FROM collected_coins WHERE timestamp > now() - interval 30 DAY AND is_confirmed=1 ORDER BY timestamp DESC")
            rows = await cursor.fetchall()
            farmed_blocks = []
            for row in rows:
                if row[3] == 1:
                    setting = account_settings.get(row[2])
                    alias = setting.launcher_alias if setting else ""
                    block = PoolInfo.FarmedBlock(
                        block=row[0],
                        coin_hash=row[1],
                        farmer_id=row[2],
                        alias=alias,
                        date=datetime_format_iso(row[4])
                    )
                else:
                    block = PoolInfo.FarmedBlock(
                        block="Pending",
                        coin_hash="Pending",
                        farmer_id="Pending",
                        date=datetime_format_iso(row[4]),
                    )
                farmed_blocks.append(block)
            return farmed_blocks

    async def get_farmer_discounts(self) -> Dict[str, float]:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT launcher_id, discount FROM farmers")
            rows = await cursor.fetchall()
            return dict((launcher_id, discount) for launcher_id, discount in rows)

    async def get_all_harvester_ids(self) -> Set[str]:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT harvester_id FROM harvesters")
            rows = await cursor.fetchall()
            return set(r[0] for r in rows)

    async def get_last_win_block_number(self) -> int:
        """Used to increment starting block number in scanning for block rewards."""
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT confirmed_block FROM collected_coins ORDER BY "
                                 "confirmed_block DESC LIMIT 1")
            row = await cursor.fetchone()
            if row:
                return row[0]
            return None

    async def get_available_promotions(self) -> Dict:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT name, value, triggered_date, display FROM promotions WHERE enabled=1")
            rows = await cursor.fetchall()
            name_to_cls = promotion_record.name_to_cls()
            promotions = {}
            for row in rows:
                try:
                    promo = name_to_cls[row[0]].from_json(row[1])
                    promo.triggered_date = datetime_format(row[2])
                    promo.display = bool(row[3])
                    promotions[row[0]] = promo
                except Exception as e:
                    error_stack = traceback.format_exc()
                    logging.error(f"Loading %s promotion from db failed: {e} {error_stack}")
            return promotions

    async def get_pending_payout(self) -> List[PendingPayoutRecord]:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT id, launcher_id, payout_instructions, xch FROM payouts "
                                 "WHERE batch_id is NULL AND (is_confirmed!=1 OR is_confirmed IS NULL)")
            rows = await cursor.fetchall()
            return [PendingPayoutRecord(
                r[0], bytes.fromhex(r[1]), bytes.fromhex(r[2]), r[3]) for r in rows]

    async def get_mojo_payout(self) -> List[MojoPayoutRecord]:
        MOJO_AMOUNT = 69
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT id, launcher_id, payout_instructions, label FROM mojos "
                                 "WHERE is_confirmed IS NULL")
            rows = await cursor.fetchall()
            return [MojoPayoutRecord(
                r[0], bytes.fromhex(r[1]), bytes.fromhex(r[2]), MOJO_AMOUNT, r[3]) for r in rows]

    async def update_mojo_payment_success(self, payment_target: Dict, transaction: TransactionRecord):
        async with self.pool() as (connection, cursor):
            confirmed_at_height = str(transaction.confirmed_at_height)
            coin_hash = transaction.additions[0].parent_coin_info.hex()
            await cursor.execute(
                "UPDATE mojos SET is_confirmed=1, confirmed_block=%s, coin_hash=%s WHERE id=%s",
                (confirmed_at_height, coin_hash, str(payment_target["id"])))

            if payment_target["label"] == "payout_address_change":
                await cursor.execute(
                    "UPDATE accounts SET payout_address_verified=1 WHERE launcher_id=%s AND payout_instruction=%s",
                    (payment_target["launcher_id"], payment_target["puzzle_hash"].hex()))

    async def update_mojo_payment_fail(self, mojo_id):
        async with self.pool() as (connection, cursor):
            await cursor.execute("UPDATE mojos SET is_confirmed=0 WHERE id=%s", mojo_id)

    async def add_mojo_payout(self, launcher_id, payout_instruction, label):
        async with self.pool() as (connection, cursor):
            await cursor.execute("INSERT into mojos (launcher_id, payout_instructions, label) VALUES(%s, %s, %s)",
                                 (launcher_id, payout_instruction, label))

    async def insert_promo_payouts(self, payout_data):
        """Add to payouts records for processing payment."""
        async with self.pool() as (connection, cursor):
            await cursor.execute("UPDATE promotions SET triggered_date=now() WHERE name='WeeklyPayout'")
            await cursor.executemany(
                "INSERT into payouts (launcher_id, payout_instructions, xch, label) "
                "VALUES(%s, %s, %s, 'promotion')", payout_data)
            await connection.commit()

    async def insert_manual_payouts(self, payout_data):
        """Add to payouts records for processing payment."""
        async with self.pool() as (connection, cursor):
            await cursor.executemany(
                "INSERT into payouts (launcher_id, payout_instructions, xch, label, batch_id) "
                "VALUES(%s, %s, %s, %s, %s)", payout_data)
            await connection.commit()

    async def update_pending_payouts(self, pending_payouts: List[PendingPayoutRecord]) -> int:
        """Increment farmer total and set payouts batch_id."""
        async with self.pool() as (connection, cursor):
            #  Add pending payouts.
            batch_id = time.time_ns()
            payout_ids = [str(p.id) for p in pending_payouts]
            await cursor.execute(
                f'UPDATE payouts SET batch_id=%s WHERE id IN ({"%s," * (len(payout_ids) - 1)}%s)',
                [batch_id] + payout_ids)
            await connection.commit()
            return batch_id

    async def get_bare_account_info(self, launcher_id: str) -> AccountInfo:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT settings, discord_verified FROM accounts "
                                 "WHERE launcher_id=%s", launcher_id)
            account_row = await cursor.fetchone()
            if not account_row:
                return None
            account = AccountInfo()
            account.launcher_id = launcher_id
            account.setting = AccountSetting.from_json(account_row[0])
            account.discord_verified = bool(account_row[1])
            return account

    async def get_all_account_infos(self) -> Dict[str, AccountInfo]:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT launcher_id, settings, harvesters, notified_states, "
                                 "discord_verified FROM accounts")
            account_rows = await cursor.fetchall()

            await cursor.execute("SELECT launcher_id, harvester_id, alias, hide FROM harvesters")
            harvester_rows = await cursor.fetchall()
            launcher_to_harvesters = {}
            for row in harvester_rows:
                setting = AccountInfo.Harvester.HarvesterSetting(row[2], bool(row[3]))
                harvester = AccountInfo.Harvester(row[1], setting)
                if row[0] in launcher_to_harvesters:
                    launcher_to_harvesters[row[0]].append(harvester)
                else:
                    launcher_to_harvesters[row[0]] = [harvester]

            account_infos = {}
            for row in account_rows:
                account = AccountInfo()
                account.launcher_id = row[0]
                account.setting = AccountSetting.from_json(row[1])
                account.harvesters = launcher_to_harvesters.get(row[0], [])
                account.notified_states = AccountInfo.NotifiedState.schema().load(json.loads(row[3]), many=True)
                account.discord_verified = bool(row[4])
                account_infos[row[0]] = account
            return account_infos

    async def get_all_account_settings(self) -> Dict[str, AccountSetting]:
        """Get only account settings."""
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT launcher_id, settings FROM accounts")
            rows = await cursor.fetchall()
            account_settings = {}
            for row in rows:
                account_settings[row[0]] = AccountSetting.from_json(row[1])
            return account_settings

    async def save_account_notified_state(self, accounts: List[AccountInfo]):
        data = [(json.dumps(AccountInfo.NotifiedState.schema().dump(a.notified_states, many=True)), a.launcher_id) for a in accounts]
        await self.execute_multi(
            "UPDATE accounts SET notified_states=%s WHERE launcher_id=%s", data)

    async def clear_harvester_hide_state(self):
        async with self.pool() as (connection, cursor):
            await cursor.execute("UPDATE harvesters SET hide=0 Where hide=1")
            await connection.commit()
