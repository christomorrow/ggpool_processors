from typing import Optional, Any
import aiomysql
import gzip
from aiocache import cached, Cache

from ..api_protocol import FarmerInfo
from .mysql_store import MysqlStore
from .. import api_protocol
from ..api_util import datetime_format_iso


class ApiStore(MysqlStore):

    @cached(ttl=120, cache=Cache.MEMORY)
    async def get_pool_data(self, name: str) -> Any:
        """Get global and pool data."""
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
            await cursor.execute("SELECT * FROM farmers WHERE launcher_id=%s", launcher_id)
            row = await cursor.fetchone()
            if row:
                statistics_json = (gzip.decompress(row["statistics"]).decode('utf-8')
                                   if row["statistics"] else "{}")
                farmer = FarmerInfo.from_json(statistics_json)
                farmer.launcher_id = row["launcher_id"]
                farmer.points = int(row["points"])
                farmer.difficulty = int(row["difficulty"])
                farmer.is_pool_member = True if row["is_pool_member"] == 1 else False
                farmer.xch = int(row["xch"]) / (10 ** 12)
                farmer.date = datetime_format_iso(row["timestamp"])
                farmer.total_paid_xch = int(row["total_paid_xch"]) / (10 ** 12)
                farmer.num_found_block = int(row["num_found_block"])
                farmer.alias = row["alias"]
                return farmer
            return None

    async def update_process_status(self, process_name: str, status: str):
        async with self.pool() as (connection, cursor):
            # Don't allow |timestamp| to auto-update so we don't trigger new config event.
            await cursor.execute(
                "UPDATE process_configs SET status=%s, timestamp=timestamp, last_update=now() WHERE "
                "vm_name=%s AND name=%s",
                (status, self.hostname, process_name))
            await connection.commit()
