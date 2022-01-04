"""Private pool REST service

This class:
  1. Provides tools for our services to pull information, e.g. admin dashboard.
  2. Manage backup node/wallet database.
  3. Clear old records from database.
"""

import asyncio
import logging
import os
import ssl
import time
import traceback
from typing import Dict, Callable, Optional, List, Tuple
import yaml
from datetime import datetime, timedelta
import statistics
import json
import pprint
from dateutil import parser as dateutil_parser
import math

from chia.util.hash import std_hash
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.consensus.constants import ConsensusConstants
from chia.util.json_util import obj_to_response
from chia.util.ints import uint8, uint64, uint32
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.config import load_config
from chia.util.misc import format_minutes, format_bytes

from .node import Node
from .wallet import Wallet
from .util import ExitWatcher, datetime_utcnow, datetime_utcnow_iso, StopWatch
from .live_test_case import LiveTest, LiveStat, Level
from . import pool
from .tools import fetch_coin_price
from .api_protocol import Leaderboard, FarmerInfo, PoolInfo, GlobalInfo, PublicInfo
from .store import promotion_record
from .store.pool_data_record import StatisticTimestamps


class PoolService(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(PoolService, self).__init__(blockchain_config, constants)
        self.first_run = self.args.mode in ("test", "sim")

    async def start(self):
        await super().start()
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store)
        self.wallet = Wallet(
            self.blockchain_config,
            self.pool_config,
            self.store,
            self.pool_config["wallet_fingerprint"],
            self.pool_config["wallet_id"])
        await self.node.start()
        await self.wallet.start()
        self.add_task(self.wallet_report_loop)
        self.add_task(self.compute_farmer_statistics_loop)
        self.add_task(self.compute_pool_info_loop)
        self.add_task(self.clean_database_loop)
        logging.info('PoolService started.')

    async def wallet_report_loop(self):
        """Periodically report wallet account balance."""
        await asyncio.sleep(15)  # Wait a little for wallet client to spin up.
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=900, first_run=self.first_run)
        while not await exit_watcher.is_set():
            try:
                await self.wallet.wait_for_sync(self.exit_event)
                response = await self.wallet.get_wallet_balance()
                logging.info(response)
                await self.store.update_pool_data("wallet_balance", json.dumps(response), type="json")
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def clean_database_loop(self):
        """Periodically clean database."""
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60*24, first_run=False)
        while not await exit_watcher.is_set():
            try:
                await self.store.delete_stale_data()
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def compute_pool_info_loop(self):
        update_pool_summary_watch = StopWatch(mins=15, first_run=self.first_run)
        update_public_info_watch = StopWatch(mins=15, first_run=True)
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60, first_run=self.first_run)
        while not await exit_watcher.is_set():
            try:
                await self.node.wait_for_sync(self.exit_event)
                self.global_netspace_byte = await self.node.get_netspace()
                pool_data = await self.store.get_pool_info_data()

                # Infrequent tasks.
                if update_pool_summary_watch.expired():
                    pool_summary = await self.store.get_pool_summary()
                    pool_data.update(pool_summary)
                    await self.compute_global_info(pool_data)

                await self.compute_pool_info(pool_data)
                await self.store.save_pool_info_data(pool_data)

                if update_public_info_watch.expired():
                    await self.compute_public_info(pool_data)
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def compute_farmer_statistics_loop(self):
        """Periodically compute farmer statistics."""
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60, first_run=self.first_run)
        timestamps = await self.store.get_pool_data("StatisticTimestamps")
        if not timestamps:
            days_ago = datetime.utcnow() - timedelta(days = 30)
            timestamps = StatisticTimestamps(days_ago, days_ago)
        update_farmer_discount_watch = StopWatch(mins=30, first_run=self.first_run)
        update_harvester_data_watch = StopWatch(mins=5, first_run=self.first_run)
        harvester_data = {}
        while not await exit_watcher.is_set():
            try:
                farmers, farmer_row_dict = await self.store.get_all_farmer_data()
                partials, timestamps.partial = await self.store.get_recent_partials(timestamps.partial)
                payouts, timestamps.payout = await self.store.get_recent_payouts(timestamps.payout)
                global_points = max(sum(f.points for f in farmers), 1)
                farmers.sort(key=lambda f: f.points, reverse=True)
                farmer_ranks = dict((f.launcher_id, i) for i, f in enumerate(farmers))
                promotions = await self.store.get_available_promotions()

                if update_harvester_data_watch.expired():
                    harvester_data = await self.store.get_harvester_data()

                for farmer in farmers:
                    self.compute_farmer_statistics(
                        farmer,
                        global_points,
                        payouts.get(farmer.launcher_id, []),
                        farmer_row_dict[farmer.launcher_id],
                        farmer_ranks[farmer.launcher_id])
                    self.compute_harvester_info(
                        farmer,
                        partials.get(farmer.launcher_id, {}),
                        harvester_data.get(farmer.launcher_id, {}))


                await self.compute_leaderboard_info(farmers)  # Done after compute_farmer_statistics.
                await self.compute_pool_netspace(farmers, farmer_row_dict)

                farmer_discounts = {}
                if update_farmer_discount_watch.expired():
                    self.compute_farmer_discounts(farmers, farmer_discounts, promotions)

                # Save farmer info last.
                await self.store.update_farmer_statistics(farmers, farmer_discounts)

                # Save where we left off.
                await self.store.update_pool_data("StatisticTimestamps", timestamps)

            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def compute_pool_netspace(self, farmers: List[FarmerInfo], farmer_row_dict: Dict):
        region_labels = {
            "us": "Americas",
            "asia": "Asia",
            "euro": "Europe"
        }
        plot_sizes = {}
        for region, label in region_labels.items():
            total_tib = sum(
                f.plot_size for f in farmers if farmer_row_dict[f.launcher_id]["region"] == region)
            plot_sizes[label] = round(total_tib, 3)

        netspace = PoolInfo.Netspace(
            date=datetime_utcnow_iso(),
            size=plot_sizes
        )
        await self.store.update_pool_data("Netspace", netspace)

    async def compute_global_info(self, pool_data):
        global_info = pool_data.get("GlobalInfo")
        price_data = await fetch_coin_price.get()
        if price_data:
            xch_price = "%.2f" % float(price_data["XCH"]["quote"]["USD"]["price"])
            last_updated = datetime_utcnow_iso()
            global_info.coin_prices.append(GlobalInfo.CoinPrice(last_updated, xch_price))
            global_info.coin_prices = global_info.coin_prices[-50:]  # Keep 50 coin prices data.
            global_info.btc_price = "%.2f" % float(price_data["BTC"]["quote"]["USD"]["price"])
        global_info.global_netspace = format_bytes(self.global_netspace_byte)

    async def compute_pool_info(self, pool_data):
        pool_info = pool_data.get("PoolInfo")
        pool_info.pool_point = pool_data.get("pool_point")

        # Updated by update_pool_summary() with low frequency queries.
        pool_info.farmer_online = pool_data.get("farmer_online")
        pool_info.block_farmed_day = pool_data.get("block_farmed_day")
        pool_info.block_farmed_month = pool_data.get("block_farmed_month")

        if (not pool_info.total_farmed_blocks or
            not within_24_hour(pool_info.total_farmed_blocks[-1].date)):
            pool_info.total_farmed_blocks.append(
                PoolInfo.TotalFarmedBlock(datetime_utcnow_iso(), pool_info.block_farmed_day))
            pool_info.total_farmed_blocks = pool_info.total_farmed_blocks[-30:]  # Keep latest 30 days.

        # We always get the latest data here for freqent fresh farmed block data.
        pool_info.farmed_blocks = await self.store.get_recent_farmed_blocks()

        netspace = pool_data.get("Netspace")
        if netspace.size:
            if pool_info.pool_netspaces:
                if netspace.new_day(pool_info.pool_netspaces[-1]):
                    pool_info.pool_netspaces.append(netspace)
            else:
                pool_info.pool_netspaces.append(netspace)
            pool_info.pool_netspaces = pool_info.pool_netspaces[-30:]  # Keep latest 30 days.

            pool_netspace_byte = sum(netspace.size.values())
            pool_info.estimate_win_time = calculate_time_to_win(
                byte_to_tebibyte(self.global_netspace_byte), pool_netspace_byte)

        # Number coin win divide by total pool space.
        # TODO: Add this (may not be necessary).
        #pool_info.coin_per_tib = pool_data.get("coin_per_tib")

    async def compute_public_info(self, pool_data):
        pool_info = pool_data.get("PoolInfo")
        public_info = PublicInfo()
        public_info.capacity = sum(pool_info.pool_netspaces[-1].size.values())
        public_info.farmers_count = pool_info.farmer_online
        public_info.blocks_found = [
            PublicInfo.Block(b.block, b.date) for b in pool_info.farmed_blocks[-10:]]
        public_info.fee = 0
        public_info.minpay = self.pool_config["payout_threshold"]
        await self.store.update_pool_data("PublicInfo", public_info)

    async def compute_leaderboard_info(self, farmers: List[FarmerInfo]):
        leaderboard = Leaderboard()
        num_farmer = min(len(farmers), 100)  # List top 100.
        # Assumes farmers are already sorted by points in descending order.
        for i in range(num_farmer):
            farmer = farmers[i]
            leaderboard.leaders.append(
                Leaderboard.Leader(
                    farmer.alias if farmer.alias else farmer.launcher_id,
                    farmer.plot_size,
                    farmer.points,
                    farmer.date
                )
            )
        await self.store.update_pool_data("Leaderboard", leaderboard)

    def compute_farmer_statistics(self, farmer, global_points, payouts, row_dict, rank):
        farmer.rank = rank
        farmer.share_percent = round((farmer.points / float(global_points)) * 100, 4)

        farmer.shares.append(FarmerInfo.Share(farmer.points, farmer.share_percent))
        farmer.shares = farmer.shares[-50:]  # Keep last 50 shares.

        payout_dates = set(p.date for p in payouts)
        farmer.payouts = [p for p in farmer.payouts if p.date not in payout_dates]
        farmer.payouts.extend(payouts)
        # TODO: Update payout.duration if duration = 0
        # duration = int((row[1] - time_now).total_seconds()) if time_now else 0
        farmer.payouts = farmer.payouts[-50:]  # Keep 50 payouts.

        block_reward = FarmerInfo.BlockReward.from_json(row_dict["block_reward"])
        if block_reward.block:
            if farmer.block_rewards:
                if block_reward.newer(farmer.block_rewards[-1]):
                    farmer.block_rewards.append(block_reward)
            else:
                farmer.block_rewards.append(block_reward)
            farmer.block_rewards = farmer.block_rewards[-50:]  # Keep 50 block rewards.

        farmer.day_earning_xch = sum(
            r.reward for r in farmer.block_rewards if within_24_hour(r.date))

        found_block = FarmerInfo.FoundBlock.from_json(row_dict["found_block"])
        if found_block.block:
            if farmer.found_blocks:
                if found_block.block > farmer.found_blocks[-1].block:
                    farmer.found_blocks.append(found_block)
            else:
                farmer.found_blocks.append(found_block)
            farmer.found_blocks = farmer.found_blocks[-50:]

    def compute_harvester_info(self, farmer, harvester_partials, harvester_data):
        existing_ids = set(h.harvester_id for h in farmer.harvesters)
        for harvester_id in harvester_partials.keys():
            if harvester_id not in existing_ids:
                farmer.harvesters.append(FarmerInfo.Harvester(harvester_id=harvester_id))

        for harvester in farmer.harvesters:
            harvester.alias = harvester_data.get("alias", "")
            partials = harvester_partials.get(harvester.harvester_id, [])
            partial_dates = set(p.date for p in partials)
            harvester.partials = [p for p in harvester.partials if p.date not in partial_dates]
            harvester.partials.extend(partials)
            harvester.partials = [p for p in harvester.partials if within_24_hour(p.date)]

            if len(harvester.partials) < 2:
                harvester.plot_size = 0
            else:
                # Edge cases or simulation run where two partials has the same timestamp.
                time_period_secs = max(difference_secs(
                    harvester.partials[0].date, harvester.partials[-1].date), 1)
                total_point = sum(p.point for p in harvester.partials)
                harvester.plot_size = calculate_farmer_netspace(total_point, time_period_secs)
                harvester.last_seen = harvester.partials[-1].date

            # If last estimated plot size is passed 10 minutes, create one.
            if not harvester.plot_sizes or is_new_time_bucket(harvester.plot_sizes[-1].date, 10):
                harvester.plot_sizes.append(
                    FarmerInfo.Harvester.PlotSize(datetime_utcnow_iso(), harvester.plot_size))
            harvester.plot_sizes = [p for p in harvester.plot_sizes if within_24_hour(p.date)]

            harvester.valid_partial = sum(1 for p in harvester.partials if p.valid != -1)
            harvester.invalid_partial = len(harvester.partials) - harvester.valid_partial

        # Remove obsolete harvester.
        min_obsolete_harvester_days = 7
        farmer.harvesters = [h for h in farmer.harvesters
                             if within_day(h.last_seen, min_obsolete_harvester_days)]

        farmer.plot_size = round(sum(h.plot_size for h in farmer.harvesters), 3)

    def compute_farmer_discounts(self, farmers: List[FarmerInfo], farmer_discounts: Dict,
                                 promotions: List[promotion_record.FeeDiscount]):
        max_discount = 0.15  # Both for rank and tenure.
        rank_discount_range = 1000.0  # The max rank that receives discount.
        tenure_discount_range = 360.0  # Number of days.
        date_now = datetime_utcnow()
        decimal_place = 4
        promo_discount = sum(
            [p.get() for p in promotions if isinstance(p, promotion_record.FeeDiscount)])

        for farmer in farmers:
            farmer.discount.promo = promo_discount
            if farmer.rank < rank_discount_range:
                # Calculates rank discount linearly over |rank_discount_range|.
                farmer.discount.rank = round(
                    ((rank_discount_range - farmer.rank) / rank_discount_range) * max_discount,
                    decimal_place)
            else:
                farmer.discount.rank = 0

            # Tenure discount is linearly disitrubted over |tenure_discount_range|.
            elapse_days = (date_now - dateutil_parser.parse(farmer.date)).days
            tenure_days = min(tenure_discount_range, elapse_days)
            farmer.discount.tenure = round(
                (tenure_days / tenure_discount_range) * max_discount, decimal_place)

            farmer_discounts[farmer.launcher_id] = min(
                farmer.discount.tenure + farmer.discount.rank + farmer.discount.promo, 1.0)


def get_harvester(farmer, harvester_id):
    for harvester in farmer.harvesters:
        if harvester.harvester_id == harvester_id:
            return harvester


def within_24_hour(past_date_str):
    return within_day(past_date_str, 1)


def within_minute(past_date_str, minutes):
    if not past_date_str:
        return False
    difference = datetime_utcnow() - dateutil_parser.parse(past_date_str)
    return difference.total_seconds() / 60 <= minutes


def is_new_time_bucket(past_date_str, minutes):
    if not past_date_str:
        return False
    now_bucket = math.floor((datetime_utcnow().timestamp() / 60) / minutes)
    date = dateutil_parser.parse(past_date_str)
    date_bucket = math.floor((date.timestamp() / 60) / minutes)
    return now_bucket != date_bucket


def within_day(past_date_str, days):
    if not past_date_str:
        return False
    difference = datetime_utcnow() - dateutil_parser.parse(past_date_str)
    return difference.days < days


def difference_secs(from_date: str, to_date: str):
    # TODO: Verify this is correct.
    difference = dateutil_parser.parse(to_date) - dateutil_parser.parse(from_date)
    return difference.total_seconds()


def calculate_time_to_win(global_netspace, netspace):
    """global_netspace and netspace should be in the same units (tebibytes)."""
    minutes = -1
    SECONDS_PER_BLOCK = (24 * 3600) / 4608
    proportion = netspace / global_netspace
    if proportion == 0:
        return "Unknown"
    minutes = int((SECONDS_PER_BLOCK / 60) / proportion)
    return format_minutes(minutes)


def format_tebibyte(tebibyte: int) -> str:
    tebibyte = int(tebibyte)
    labels = {0: "TiB", 1: "PiB", 2: "EiB", 3: "ZiB", 4: "YiB"}
    base = 1024
    key = 0
    while tebibyte >= base and key < 6:
        tebibyte /= base
        key += 1
    return f"{tebibyte:.3f} {labels[key]}"


def byte_to_tebibyte(byte: int) -> int:
    tebibyte = int(byte)
    return byte / 1024 ** 4


def calculate_farmer_netspace(points: int, time_period_secs: int) -> str:
    # space = P / (L*T)
    # L = Points per byte
    # P = Total points found
    # T = Time period in seconds
    # 10 / 86400 = 0.0001157 points/second and devide by one plot size (106GiB)
    point_per_byte = 0.0001157 / 106364865085
    space_byte = points / (point_per_byte * time_period_secs)
    return round(byte_to_tebibyte(int(space_byte)), 3)


def main():
    asyncio.run(pool.start_pool_processor(PoolService))


if __name__ == "__main__":
    main()
