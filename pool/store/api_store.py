from typing import Optional, Any, List, Set
import aiomysql
from hashlib import sha512
from http import HTTPStatus
import gzip
import json
from uuid import uuid4
from aiocache import cached, Cache
from blspy import G1Element
import io
import csv

from ..api_protocol import AccountSetting, FarmerInfo, GlobalInfo, PublicInfo, AccountInfo
from .pool_store import PoolStore
from .. import api_protocol
from ..exception import GGStatusException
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
                    return json.loads(row[0])
                return row[0]
            return None

    @cached(ttl=60, cache=Cache.MEMORY)
    async def get_farmer_data(self, launcher_id: str) -> Optional[FarmerInfo]:
        async with self.pool(aiomysql.DictCursor) as (connection, cursor):
            await cursor.execute(
                "SELECT statistics, launcher_id, points, is_pool_member, xch, timestamp, "
                "total_paid_xch, num_found_block FROM farmers WHERE launcher_id=%s", launcher_id)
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

    async def get_account_info_for_launcher_id(self, launcher_id: str) -> AccountInfo:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT username, settings, salt, password_hash, created_on, last_modified, "
            "discord_verified, payout_address_verified FROM accounts WHERE launcher_id=%s", launcher_id)
            account_row = await cursor.fetchone()
            if not account_row:
                return None

            await cursor.execute("SELECT harvester_id, alias, hide FROM harvesters WHERE launcher_id=%s", launcher_id)
            harvester_rows = await cursor.fetchall()
            harvesters = []
            for row in harvester_rows:
                setting = AccountInfo.Harvester.HarvesterSetting(row[1], bool(row[2]))
                harvesters.append(AccountInfo.Harvester(row[0], setting))

            account = AccountInfo()
            account.launcher_id = launcher_id
            account.username = account_row[0]
            account.setting = AccountSetting.from_json(account_row[1])
            account.salt = account_row[2]
            account.password_hash = account_row[3]
            account.created_on = account_row[4]
            account.last_modified = account_row[5]
            account.discord_verified = bool(account_row[6])
            account.payout_address_verified = bool(account_row[7])
            account.harvesters = harvesters
            return account

    async def get_account_info_for_username(self, username: str) -> AccountInfo:
        query_template = (
                "SELECT launcher_id, username, settings, salt, password_hash, created_on, last_modified "
                "FROM accounts WHERE username=%s")
        query_params = (username,)
        async with self.pool() as (connection, cursor):
            await cursor.execute(query_template, query_params)
            row = await cursor.fetchone()
            if not row:
                return None
            account = AccountInfo()
            account.launcher_id = row[0]
            account.username = row[1]
            account.setting = AccountSetting.from_json(row[2])
            account.salt = row[3]
            account.password_hash = row[4]
            account.created_on = row[5]
            account.last_modified = row[6]
            return account

    async def get_account_harvester(self, launcher_id: str, harvester_id: str) -> AccountInfo.Harvester:
        async with self.pool() as (connection, cursor):
            await cursor.execute(
                "SELECT alias, hide FROM harvesters WHERE launcher_id=%s AND harvester_id=%s",
                (launcher_id, harvester_id))
            row = await cursor.fetchone()
            if not row:
                return None
            setting = AccountInfo.Harvester.HarvesterSetting(row[0], bool(row[1]))
            return AccountInfo.Harvester(harvester_id, setting)

    async def put_account_harvester_setting(self, launcher_id: str, harvester: AccountInfo.Harvester):
        query_template = "UPDATE harvesters SET alias=%s, hide=%s WHERE harvester_id=%s AND launcher_id=%s"
        query_params = (harvester.setting.alias, int(harvester.setting.hide), harvester.id, launcher_id)
        async with self.pool() as (connection, cursor):
            await cursor.execute(query_template, query_params)
            await connection.commit()

    async def put_account_settings(self, launcher_id: str, setting: AccountSetting=None,
                                   discord_verified=None, payout_address_verified=None,
                                   payout_instruction=None):
        query_values = []
        if setting is not None:
            query_values.append(("settings", setting.to_json()))
        if payout_address_verified is not None:
            query_values.append(("payout_address_verified", int(payout_address_verified)))
        if discord_verified is not None:
            query_values.append(("discord_verified", int(discord_verified)))
        if payout_instruction is not None:
            query_values.append(("payout_instruction", payout_instruction))

        query_template = ("UPDATE accounts SET " + ", ".join(q[0] + "=%s" for q in query_values)
                          + " WHERE launcher_id=%s")
        query_params = [p[1] for p in query_values] + [launcher_id]
        async with self.pool() as (connection, cursor):
            await cursor.execute(query_template, query_params)
            await connection.commit()

    async def create_unregistered_account(self, launcher_id: str):
        query_template = "INSERT IGNORE INTO accounts (launcher_id, settings) VALUES (%s, %s)"
        query_params = (launcher_id, AccountSetting().to_json())
        async with self.pool() as (connection, cursor):
            await cursor.execute(query_template, query_params)
            await connection.commit()

    async def reset_account_password(self, launcher_id: str, password: str):
        salt = str(uuid4())
        salted_password = (salt + password).encode('utf8')
        password_hash = sha512(salted_password).hexdigest()
        query_template = "UPDATE accounts SET salt=%s, password_hash=%s WHERE launcher_id=%s"
        query_params = (salt, password_hash, launcher_id)
        async with self.pool() as (connection, cursor):
            await cursor.execute(query_template, query_params)
            await connection.commit()

    async def register_account(self, launcher_id: str, username: str, password: str):
        account = await self.get_account_info_for_launcher_id(launcher_id)
        if not account:
            # This should never happen. When someone pasted their login URL and hits our /api/redirect_login
            # API, we will immediately insert an entry into the `account` table with the launcher_id.
            raise GGStatusException(f"Could not find account for launcher_id: {launcher_id}.",
                                    status=HTTPStatus.INTERNAL_SERVER_ERROR)
        if account.username:
            raise GGStatusException(f"{account.username} is already registered.",
                                    status=HTTPStatus.CONFLICT)

        salt = str(uuid4())
        salted_password = (salt + password).encode('utf8')
        password_hash = sha512(salted_password).hexdigest()
        query_template = "UPDATE accounts SET username=%s, salt=%s, password_hash=%s WHERE launcher_id=%s"
        query_params = (username, salt, password_hash, launcher_id)
        async with self.pool() as (connection, cursor):
            await cursor.execute(query_template, query_params)
            await connection.commit()

    async def get_all_launcher_aliases(self) -> Set[str]:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT settings->>'$.launcher_alias' FROM accounts")
            rows = await cursor.fetchall()
            return set(r[0] for r in rows)

    async def get_farmer_payout_csv(self, launcher_id: str) -> Any:
        async with self.pool() as (connection, cursor):
            await cursor.execute("SELECT timestamp, confirmed_block, xch, label, payout_instructions "
                                 "FROM payouts WHERE launcher_id=%s ORDER BY id DESC", launcher_id)
            rows = await cursor.fetchall()
            csv_data = io.StringIO()
            writer = csv.writer(csv_data, quoting=csv.QUOTE_NONNUMERIC)
            writer.writerow(["date", "block", "xch", "type", "wallet_address"])
            for row in rows:
                row_list = list(row)
                row_list[2] = row_list[2] / (10 ** 12)
                writer.writerow(row_list)
            return csv_data.getvalue()
