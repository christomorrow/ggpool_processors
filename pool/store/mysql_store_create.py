"""Creates pool database and tables.

./venv/bin/python -m pool.store.mysql_store_create create_table --database=chia_staging
./venv/bin/python -m pool.store.mysql_store_create create_db --database=chia_staging
./venv/bin/python -m pool.store.mysql_store_create create_table --database=chia_staging --clear_table
"""

import asyncio
import aiomysql
from contextlib import asynccontextmanager

from .pool_store import PoolStore, MysqlStore
from . import mysql_store
import argparse
from .. import api_protocol


async def simple_connect(loop, db_name):
    store = MysqlStore()
    await store.connect(loop=loop, db_name=db_name)
    async with store.pool() as (connection, cursor):
        await cursor.execute("SELECT 42;")
        print(cursor.description)
        (r,) = await cursor.fetchone()
        assert r == 42


async def create_table(loop, clear_table, db_name):
    store = PoolStore()
    await store.connect(loop=loop, db_name=db_name)
    async with store.pool() as (connection, cursor):
        if clear_table:
            await cursor.execute("DROP TABLE IF EXISTS accounts;")

            await cursor.execute("DROP TABLE IF EXISTS farmers;")
            await cursor.execute("DROP TABLE IF EXISTS partials;")
            await cursor.execute("DROP TABLE IF EXISTS collected_coins;")
            await cursor.execute("DROP TABLE IF EXISTS payouts;")

            await cursor.execute("DROP TABLE IF EXISTS pool_fee_payouts;")
            await cursor.execute("DROP TABLE IF EXISTS test_cases;")
            await cursor.execute("DROP TABLE IF EXISTS pool_data;")
            await cursor.execute("DROP TABLE IF EXISTS harvesters;")

            # Don't drop config data.
            #await cursor.execute("DROP TABLE IF EXISTS statistics;")
            #await cursor.execute("DROP TABLE IF EXISTS process_configs;")
            #await cursor.execute("DROP TABLE IF EXISTS pool_configs;")
            #await cursor.execute("DROP TABLE IF EXISTS promotions;")
            #await cursor.execute("DROP TABLE IF EXISTS notices;")

        # Holds private account information for a launcher_id
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS accounts("
                "launcher_id VARCHAR(100) NOT NULL PRIMARY KEY,"
                "username VARCHAR(128) UNIQUE,"  # This field will be non-NULL if the user has an account
                "settings JSON DEFAULT ('{}'),"
                # following fields are internal only
                "harvesters JSON DEFAULT ('[]'),"
                "salt VARCHAR(36),"
                "password_hash VARCHAR(128),"
                "discord_verified tinyint,"  # Boolean whether user has confirmed Discord username.
                "notified_states JSON DEFAULT ('[]'),"
                "created_on DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
                "last_modified DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                "payout_instruction VARCHAR(100)"  # Hash where the payment to farmer is sent.
            )
        )

        # Holds farmer account information.
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS farmers("
                "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                "launcher_id VARCHAR(100),"  # Unique farmer ID provided by farmer client.
                "p2_singleton_puzzle_hash VARCHAR(100),"  #  Puzzle hash that payments to this
                # singleton will have. This is the hash that farmers make their plots to.
                "delay_time bigint,"  # Elapse time passed since farmer change pool (default 1 hour).
                "delay_puzzle_hash text,"  # Hashed used to verify delay_time.
                "authentication_public_key text,"  # Farmer authenticate hash.
                "singleton_tip blob,"  # Coin that is used to collect block win.  Changed when
                # collected or when farmer change pool.
                "singleton_tip_state blob,"
                "points bigint DEFAULT 0,"  # Total farmer points earned from submitted partials
                # so far (x hours window).
                "difficulty bigint,"  # Farmer current difficultly settings.
                "payout_instructions VARCHAR(100),"  # Hash where the payment to farmer is sent.
                "is_pool_member tinyint,"  # Whether the farmer is subscribed to our pool or not.
                "xch bigint DEFAULT 0,"  # Current amount XCH pool owes farmer. When payment is
                # made to farmer, this is reset to 0. Divide by 10**12 to get XCH decimal amount.
                "discount FLOAT DEFAULT 0,"  # Percent discount of pool fee for farmer. e.g. 25% discount
                # of 1% pool fees = pool take 0.75% fee.
                "timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,"  # When farmer first joined pool
                # (Reset when farmer leave/rejoin).
                "timestamp_update DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                "total_paid_xch bigint DEFAULT 0,"
                "num_found_block int DEFAULT 0,"
                "alias VARCHAR(100),"
                "num_harvester int DEFAULT 0,"
                "block_reward JSON DEFAULT ('{}'),"
                "statistics MEDIUMBLOB,"
                "found_block JSON DEFAULT ('{}'),"
                "region VARCHAR(16),"
                "point_batch_id bigint"
                ")"
            )
        )
        await cursor.execute("ALTER TABLE farmers ADD INDEX (p2_singleton_puzzle_hash)")
        await cursor.execute("ALTER TABLE farmers ADD INDEX (launcher_id)")

        # Store incoming partials from all farmers.
        await cursor.execute(
            "CREATE TABLE IF NOT EXISTS partials("
            "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
            "timestamp_epoc bigint NOT NULL,"  # Received time. Used for fetching incoming partials.
            "launcher_id VARCHAR(100),"
            "sp_hash VARCHAR(100),"  # This is either the hash of the output for the signage point, or
            #  the challenge_hash for the sub slot, if it's an end of sub slot challenge.
            "pool_contract_puzzle_hash VARCHAR(100),"  # The puzzle hash that is encoded in the
            # plots, equivalent to the p2_singleton_puzzle_hash.
            # This is the first address that the 7/8 rewards get paid out to in the blockchain,
            # if this proof wins. This value can be derived from the launcher_id, and must be
            # valid for all partials.
            "proof_of_space_hash VARCHAR(100),"
            "end_of_sub_slot tinyint,"  # Bool, the sp_hash encodes the challenge_hash of the sub slot.
            "points_received bigint DEFAULT 0,"  # Total current points received base on submitted
            # partials (sum from x time frame).
            "is_valid tinyint DEFAULT 0,"  # 0 = Not yet verified, -1 = invalid, 1 = verified and valid.
            "harvester_id VARCHAR(100)"
            ")"
        )
        await cursor.execute("ALTER TABLE partials ADD INDEX (launcher_id)")
        await cursor.execute("ALTER TABLE partials ADD UNIQUE INDEX (proof_of_space_hash)")

        #  Coin we collect from farmer block wins.  All should be exactly 1.75XCH.
        await cursor.execute(
            "CREATE TABLE IF NOT EXISTS collected_coins("
            "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"  # Time we discovered the coin.
            "launcher_id VARCHAR(100),"  # ID of farmer that won the block.
            "coin_hash VARCHAR(100) PRIMARY KEY,"  # Coin hash ID.
            "amount bigint DEFAULT 0,"  # Equal exactly 1750000000000 or 1.75 * 10**12.
            "distributed tinyint,"  # Whether coin has been divided to all farmers with points > 0.
            "confirmed_block int,"  # Block height where coin was verified.
            "is_confirmed tinyint"  # Whether we confirmed we collected the coin.
            ")"
        )

        # Tracks all payment from pool to farmer.
        await cursor.execute(
            "CREATE TABLE IF NOT EXISTS payouts("
            "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
            "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"  # The time payment was sent.
            "launcher_id VARCHAR(100),"  # Farmer unique ID.
            "spent_block int,"
            "confirmed_block int,"  # Blockchain height at which payout is confirmed.
            "is_confirmed tinyint,"  # Whether payment was successful.
            "payout_instructions VARCHAR(100),"  # Farmer wallet ID which receives the payment.
            "coin_hash VARCHAR(100),"  # Payout coin ID.
            "xch bigint DEFAULT 0,"  # Amount paid to farmer.
            "batch_id bigint,"  # ID of the batch we use to send multiple payments.
            "label VARCHAR(100),"
            "timestamp_update DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
            ")"
        )

        await cursor.execute(
            "CREATE TABLE IF NOT EXISTS mojos("
            "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
            "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
            "launcher_id VARCHAR(100),"  # Farmer unique ID.
            "confirmed_block int,"  # Blockchain height at which payout is confirmed.
            "is_confirmed tinyint,"  # Whether payment was successful.
            "payout_instructions VARCHAR(100),"  # Farmer wallet ID which receives the payment.
            "coin_hash VARCHAR(100),"  # Payout coin ID.
            "label VARCHAR(100)"  # Name for type of mojos.
            ")"
        )

        #  Records for accumulating pool fee and keeping track of payout to pool's private wallet.
        await cursor.execute(
            "CREATE TABLE IF NOT EXISTS pool_fee_payouts("
            "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
            "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"  # When first fee was collected.
            "spent_block int,"
            "confirmed_block int,"  # Blockchain height at which payout is confirmed.
            "is_confirmed tinyint,"  # Whether payment was successful.
            "payout_instructions VARCHAR(100),"  # Pool's wallet.
            "coin_hash VARCHAR(100),"  # Payout coin ID.
            "xch bigint DEFAULT 0"  # Amount paid to pool.
            ")"
        )

        #  Live test case results.
        #  Test toggle on/off is based on test level.
        await cursor.execute(
              "CREATE TABLE IF NOT EXISTS test_cases("
              "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
              "vm_name VARCHAR(100) NOT NULL,"
              "group_id bigint NOT NULL,"
              "case_name VARCHAR(100) NOT NULL,"
              "test_name VARCHAR(100) NOT NULL,"
              "result ENUM('pass', 'fail', 'warning'),"
              "message text,"
              "fails int DEFAULT 0,"
              "passes int DEFAULT 0,"
              "is_complete tinyint,"
              "PRIMARY KEY (vm_name, group_id, case_name, test_name)"
              ")"
        )

        # Live tracking of IO time and iterations.
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS statistics("
                "vm_name VARCHAR(100),"
                "case_name text NOT NULL,"
                "stat_name text NOT NULL,"
                "timestamp_epoc bigint,"
                "value VARCHAR(100),"
                "unit VARCHAR(50),"
                "count int DEFAULT 0,"
                "type VARCHAR(100))"
            )
        )

        # Pool configuration for production environment.
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS pool_configs("
                "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"  # Only used for manual editing.
                "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                "hostname VARCHAR(100),"
                "name VARCHAR(100) NOT NULL,"
                "value text)"
            )
        )

        #  Configuration for pool VMs.
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS process_configs("
                "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                "vm_name VARCHAR(100),"
                "name VARCHAR(100),"  # Node/wallet or module name (node/wallet/payment_processor).
                "setting VARCHAR(100),"
                "status VARCHAR(100),"
                "type VARCHAR(100),"  # Config type (process/src project name...etc)
                "last_update DATETIME DEFAULT CURRENT_TIMESTAMP,"
                "ip_address VARCHAR(100),"
                "region VARCHAR(16)"
                ")"
            )
        )

        # Store pool specific run time data (wallet...etc).
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS pool_data("
                "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                "name VARCHAR(100) NOT NULL PRIMARY KEY,"  # Node/wallet or module name (node/wallet/payment_processor).
                "value text,"
                "type VARCHAR(100)"  # Config type (process/src project name...etc)
                ")"
            )
        )
        await cursor.execute(
            "INSERT IGNORE INTO pool_data (name, value) VALUES('farmer_online', '0')")
        await cursor.execute(
            "INSERT IGNORE INTO pool_data (name, value) VALUES('pool_point', '0')")
        await cursor.execute(
            "INSERT IGNORE INTO pool_data (name, value) VALUES('wallet_balance', '{}')")
        await cursor.execute(
            "INSERT IGNORE INTO pool_data (name, value) VALUES('statistic_indexes', '{}')")
        await cursor.execute(
            "INSERT IGNORE INTO pool_data (name, value) VALUES('PublicInfo', '{}')")
        await connection.commit()

        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS promotions("
                "name VARCHAR(100) NOT NULL PRIMARY KEY,"  # dataclass name.
                "label VARCHAR(100),"  # Front-end label for discount.
                "value JSON DEFAULT ('{}'),"
                "description TEXT,"
                "enabled tinyint DEFAULT 0,"
                "triggered_date DATETIME,"
                "display tinyint DEFAULT 0"
                ")"
            )
        )
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS harvesters("
                "harvester_id VARCHAR(100) NOT NULL PRIMARY KEY,"  # dataclass name.
                "alias VARCHAR(100),"  # Front-end label for discount.
                "difficulty bigint,"  # Farmer current difficultly settings.
                "launcher_id VARCHAR(100),"  # Unique farmer ID provided by farmer client.
                "hide tinyint DEFAULT 0"
                ")"
            )
        )
        # Holds automated payments from pool operator manual request.
        await cursor.execute(
            "CREATE TABLE IF NOT EXISTS auto_payments("
            "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
            "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"  # The time payment was sent.
            "from_wallet VARCHAR(100),"  # Farmer unique ID.
            "to_wallet VARCHAR(100),"
            "xch bigint DEFAULT 0,"  # Amount paid to farmer.
            "payee_launcher_id VARCHAR(100),"
            "confirmed_block int,"  # Blockchain height at which payout is confirmed.
            "is_confirmed tinyint,"  # Whether payment was successful.
            "coin_hash VARCHAR(100),"
            "started tinyint"
            ")"
        )
        await cursor.execute(
            (
                "CREATE TABLE IF NOT EXISTS notices("
                "page VARCHAR(100) NOT NULL PRIMARY KEY,"
                "title VARCHAR(100),"
                "message TEXT,"
                "type VARCHAR(100),"
                "enable tinyint"
                ")"
            )
        )
        await show_table(store, 'farmers')
        await show_table(store, 'partials')
        await show_table(store, 'test_cases')
        await show_table(store, 'pool_configs')

    await store.init_pool_info()


async def create_db(loop):
    store = MysqlStore()
    await store.connect(loop=loop)
    async with store.pool() as (connection, cursor):
        await cursor.execute("CREATE DATABASE chia_staging;")
        await connection.commit()


async def show_table(store, table):
    async with store.pool() as (connection, cursor):
        await cursor.execute("show create table %s;" % table)
        print(cursor.description)


def main():
    parser = argparse.ArgumentParser(description='Create database.')
    parser.add_argument('function', type=str,
                        help='A function to run.')
    parser.add_argument('--clear_table', action='store_true',
                        help='Clear tables before creating new one.')
    parser.add_argument('--database', type=str,
                        help='Mode to run.  Default None for test mode.')
    args = parser.parse_args()

    loop = asyncio.get_event_loop()
    if args.function == 'create_table':
        loop.run_until_complete(
            create_table(loop, clear_table=args.clear_table, db_name=args.database))
    elif args.function == 'create_db':
        loop.run_until_complete(create_db(loop))
    elif args.function == 'simple_connect':
        loop.run_until_complete(simple_connect(loop, db_name=args.database))
    else:
        loop.run_until_complete(locals()[args.function](loop))


if __name__ == "__main__":
    main()
