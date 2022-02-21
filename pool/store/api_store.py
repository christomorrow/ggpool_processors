from typing import Optional, Any
import aiomysql
import gzip
from aiocache import cached, Cache
from blspy import G1Element

from ..api_protocol import FarmerInfo, GlobalInfo, PublicInfo, AccountInfo
from .pool_store import PoolStore
from .. import api_protocol
from ..util import datetime_format_iso
from ..record import FarmerLoginRecord
from chia.types.blockchain_format.sized_bytes import bytes32


class ApiStore(PoolStore):

    @cached(ttl=300, cache=Cache.MEMORY)
    async def get_public_info(self) -> Any:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT value FROM pool_data WHERE name='PublicInfo'")
            row = await cursor.fetchone()
            return PublicInfo.from_json(row[0])

    @cached(ttl=120, cache=Cache.MEMORY)
    async def get_global_info(self) -> Any:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT value FROM pool_data WHERE name='GlobalInfo'")
            row = await cursor.fetchone()
            info = GlobalInfo.from_json(row[0])

            await cursor.execute("SELECT page, title, message, type, enable FROM notices")
            rows = await cursor.fetchall()
            for row in rows:
              info.notices.append(GlobalInfo.Notice(*row))
            return info

    @cached(ttl=120, cache=Cache.MEMORY)
    async def get_pool_data(self, name: str) -> Any:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT value, type FROM pool_data WHERE name=%s", name)
            row = await cursor.fetchone()
            if row:
                name_to_info_cls = api_protocol.name_to_cls()
                if name in name_to_info_cls:
                    return name_to_info_cls[name].from_json(row[0])
                elif row[1] == "json":
                    return json.loads(rows[0])
                return row[0]
            return None

    @cached(ttl=60, cache=Cache.MEMORY)
    async def get_farmer_data(self, launcher_id: str) -> Optional[FarmerInfo]:
        async with self.pool(aiomysql.DictCursor) as (connection, cursor):
            await cursor.execute(
                "SELECT statistics, launcher_id, points, is_pool_member, xch, timestamp, "
                "total_paid_xch, num_found_block, alias FROM farmers WHERE launcher_id=%s", launcher_id)
            row = await cursor.fetchone()
            if row:
                statistics_json = (gzip.decompress(row["statistics"]).decode('utf-8')
                                   if row["statistics"] else "{}")
                farmer = FarmerInfo.from_json(statistics_json)
                farmer.launcher_id = row["launcher_id"]
                farmer.points = int(row["points"])
                farmer.is_pool_member = True if row["is_pool_member"] == 1 else False
                farmer.xch = int(row["xch"]) / (10 ** 12)
                farmer.date = datetime_format_iso(row["timestamp"])
                farmer.total_paid_xch = int(row["total_paid_xch"]) / (10 ** 12)
                farmer.num_found_block = int(row["num_found_block"])
                farmer.alias = row["alias"]
                return farmer
            return None

    @cached(ttl=60, cache=Cache.MEMORY)
    async def get_farmer_login_record(self, launcher_id: bytes32) -> FarmerLoginRecord:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT authentication_public_key FROM farmers WHERE launcher_id=%s", launcher_id.hex())
            row = await cursor.fetchone()
            if row:
                return FarmerLoginRecord(G1Element.from_bytes(bytes.fromhex(row[0])))
            return None

    @cached(ttl=60, cache=Cache.MEMORY)
    async def get_account_info(self, launcher_id: str) -> AccountInfo:
        async with self.pool(aiomysql.DictCursor) as (connection, cursor):
            """
            await cursor.execute(
                "SELECT email, created_on, settings FROM accounts WHERE launcher_id=%s", launcher_id)
            row = await cursor.fetchone()
            if row:
                return AccountInfo(row[0])
            """
            a = AccountInfo()
            a.name = "Bob Sagat"
            a.launcher_id = launcher_id
            a.email = ""
            return a
