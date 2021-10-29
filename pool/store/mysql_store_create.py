"""Creates all pool databases."""

import asyncio
import aiomysql
from contextlib import asynccontextmanager
from .mysql_store import MySqlPoolStore
from . import mysql_store
import argparse


@asynccontextmanager
async def db_connection(loop, db_name=mysql_store.DATABASE):
    pool = await aiomysql.create_pool(host=mysql_store.HOST, port=3306,
                                      user=mysql_store.USER, password=mysql_store.PASS,
                                      db=db_name, loop=loop)
    try:
        async with pool.acquire() as conn:
            yield conn
    finally:
        pool.close()
        await pool.wait_closed()


async def simple_connect(loop):
    async with db_connection(loop) as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT 42;")
            print(cur.description)
            (r,) = await cur.fetchone()
            assert r == 42


async def create_table(loop, recreate_tables=False):
    async with db_connection(loop) as connection:
        async with connection.cursor() as cursor:
            if recreate_tables:
                await cursor.execute("DROP TABLE IF EXISTS farmers;")
                await cursor.execute("DROP TABLE IF EXISTS partials;")
                await cursor.execute("DROP TABLE IF EXISTS collected_coins;")
                await cursor.execute("DROP TABLE IF EXISTS payouts;")

                await cursor.execute("DROP TABLE IF EXISTS pool_configs;")
                await cursor.execute("DROP TABLE IF EXISTS vm_configs;")
                await cursor.execute("DROP TABLE IF EXISTS pool_fee_payouts;")
                await cursor.execute("DROP TABLE IF EXISTS test_cases;")
                await cursor.execute("DROP TABLE IF EXISTS pool_data;")
                #await cursor.execute("DROP TABLE IF EXISTS statistics;")
                await cursor.execute("DROP TABLE IF EXISTS vm_states;")

            # Holds farmer account information.iehn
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
                    "discount text,"  # Percent discount of pool fee for farmer. e.g. 25% discount
                    # of 1% pool fees = pool take 0.75% fee.
                    "timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,"  # When farmer first joined pool
                    # (Reset when farmer leave/rejoin).
                    "timestamp_update DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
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
                "sp_hash text,"  # This is either the hash of the output for the signage point, or
                #  the challenge_hash for the sub slot, if it's an end of sub slot challenge.
                "pool_contract_puzzle_hash VARCHAR(100),"  # The puzzle hash that is encoded in the
                # plots, equivalent to the p2_singleton_puzzle_hash.
                # This is the first address that the 7/8 rewards get paid out to in the blockchain,
                # if this proof wins. This value can be derived from the launcher_id, and must be
                # valid for all partials.
                "proof_of_space_hash text,"
                "end_of_sub_slot tinyint,"  # Bool, the sp_hash encodes the challenge_hash of the sub slot.
                "points_received bigint DEFAULT 0,"  # Total current points received base on submitted
                # partials (sum from x time frame).
                "is_valid tinyint DEFAULT 0"  # 0 = Not yet verified, -1 = invalid, 1 = verified and valid.
                ")"
            )
            await cursor.execute("ALTER TABLE partials ADD INDEX (launcher_id)")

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
                "batch_id bigint"  # ID of the batch we use to send multiple payments
                # (|max_additions_per_transaction|).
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
            await cursor.execute("ALTER TABLE pool_configs ADD INDEX (name, hostname)")

            #  Configuration for pool VMs.
            await cursor.execute(
                (
                    "CREATE TABLE IF NOT EXISTS vm_configs("
                    "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                    "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                    "vm_name VARCHAR(100),"
                    "name VARCHAR(100),"  # Node/wallet or module name (node/wallet/payment_processor).
                    "setting VARCHAR(100),"
                    "status VARCHAR(100),"
                    "type VARCHAR(100),"  # Config type (process/src project name...etc)
                    "last_update DATETIME DEFAULT CURRENT_TIMESTAMP,"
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
                    "value VARCHAR(100),"
                    "json_value JSON,"
                    "type VARCHAR(100)"  # Config type (process/src project name...etc)
                    ")"
                )
            )

            # Stores virtual machine status.
            await cursor.execute(
                (
                    "CREATE TABLE IF NOT EXISTS vm_data("
                    "timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                    "name VARCHAR(100) NOT NULL PRIMARY KEY,"
                    "json_value JSON,"
                    "type VARCHAR(100)"  # Config type (process/src project name...etc)
                    ")"
                )
            )
            await connection.commit()

            await show_table(loop, 'farmers')
            await show_table(loop, 'partials')
            await show_table(loop, 'test_cases')
            await show_table(loop, 'pool_configs')

    async def create_sim_table(loop):
        """Creates tables for simulation data."""
        async with db_connection(loop) as connection:
            await cursor.execute("DROP TABLE IF EXISTS test_farmers;")
            await cursor.execute("DROP TABLE IF EXISTS test_coins;")
            async with connection.cursor() as cursor:
                await cursor.execute(
                    "CREATE TABLE IF NOT EXISTS test_farmers LIKE farmers;")
            await cursor.execute(
                (
                    "CREATE TABLE IF NOT EXISTS test_coins("
                    "id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                    "p2_singleton_puzzle_hash VARCHAR(100),"
                    "amount bigint DEFAULT 0,"
                    "spend_bundle blob"
                    ")"
                )
            )
            await connection.commit()
            await show_table(loop, 'test_farmers')
            await show_table(loop, 'test_coins')


async def create_db(loop):
    async with db_connection(loop, db_name=None) as connection:
        async with connection.cursor() as cursor:
            await cursor.execute("CREATE DATABASE chia;")
            await connection.commit()


async def show_table(loop, table):
    async with db_connection(loop) as connection:
        async with connection.cursor() as cursor:
            await cursor.execute("show create table %s;" % table)
            print(cursor.description)


def main():
    parser = argparse.ArgumentParser(description='Create database.')
    parser.add_argument('function', type=str,
                        help='A function to run.')
    parser.add_argument('--clear', action='store_true',
                        help='Clear tables before creating new one.')
    args = parser.parse_args()

    loop = asyncio.get_event_loop()
    if args.function == 'create_table':
        loop.run_until_complete(create_table(loop, recreate_tables=args.clear))
    elif args.function == 'create_db':
        loop.run_until_complete(create_db(loop))
    elif args.function == 'simple_connect':
        loop.run_until_complete(simple_connect(loop))
    elif args.function == 'create_sim_table':
        loop.run_until_complete(create_sim_table(loop))
    else:
        loop.run_until_complete(locals()[args.function](loop))


if __name__ == "__main__":
    main()
