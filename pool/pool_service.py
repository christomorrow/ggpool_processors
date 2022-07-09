"""Run non-payment pool tasks.

This class:
  1. Provides tools for our services to pull information, e.g. admin dashboard.
  2. Manage backup node/wallet database.
  3. Clear old records from database.
  4. Generate farmer and pool statistics
"""

import asyncio
import logging
import os
import ssl
import time
import traceback
from typing import Dict, Callable, Optional, List, Tuple, Set
import yaml
from datetime import datetime, timedelta
import statistics
import json
import pprint
from dateutil import parser as dateutil_parser
import math
import calendar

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
from .util import ExitWatcher, datetime_utcnow, datetime_utcnow_iso, StopWatch, datetime_format_iso
from .live_test_case import LiveTest, LiveStat, Level
from . import pool
from .tools import fetch_coin_price, discord_bot
from .api_protocol import Leaderboard, FarmerInfo, PoolInfo, GlobalInfo, PublicInfo, AccountInfo
from .store import promotion_record
from .store.pool_data_record import StatisticTimestamps

# Launcher IDs we own and are blacked listed from promo rewards...so sad =(.
POOLS_LAUNCHER_IDS = [
    "b1b1e981da9c962d0a901461fa74391e5bca6824405acb7a75232d04b043a14b",
]
WEEKLY_PAYOUT_PROMO_MIN_TIB = 8


class PoolService(pool.Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(PoolService, self).__init__(blockchain_config, constants)
        self.first_run = self.args.mode in ("test", "sim")
        self.weekly_pot = None

    async def start(self):
        await super().start()
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store, self.args)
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
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=120, first_run=self.first_run)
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
        update_pool_summary_watch = StopWatch(mins=10, first_run=True)
        update_public_info_watch = StopWatch(mins=10, first_run=True)
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=60, first_run=self.first_run)
        while not await exit_watcher.is_set():
            try:
                await self.node.wait_for_sync(self.exit_event)
                self.global_netspace_byte = await self.node.get_netspace()
                pool_data = await self.store.get_pool_info_data()
                account_settings = await self.store.get_all_account_settings()

                # Infrequent tasks.
                if update_pool_summary_watch.expired():
                    pool_summary = await self.store.get_pool_summary()
                    pool_data.update(pool_summary)
                    await self.compute_global_info(pool_data)

                await self.compute_pool_info(pool_data, account_settings)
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
        send_discord_notification_watch = StopWatch(mins=10, first_run=self.first_run)

        farmers = []
        while not await exit_watcher.is_set():
            try:
                farmers, farmer_row_dict = await self.store.get_all_farmer_data(farmers)
                account_infos = await self.store.get_all_account_infos()
                partials, timestamps.partial = await self.store.get_recent_partials(timestamps.partial)
                payouts, timestamps.payout = await self.store.get_recent_payouts(timestamps.payout)
                global_points = max(sum(f.points for f in farmers), 1)
                farmers.sort(key=lambda f: f.points, reverse=True)
                farmer_ranks = dict((f.launcher_id, i) for i, f in enumerate(farmers))
                promotions = await self.store.get_available_promotions()

                for farmer in farmers:
                    self.compute_farmer_statistics(
                        farmer,
                        global_points,
                        payouts.get(farmer.launcher_id, []),
                        farmer_row_dict[farmer.launcher_id],
                        farmer_ranks[farmer.launcher_id],
                        account_infos.get(farmer.launcher_id))
                    self.compute_harvester_info(
                        farmer,
                        partials.get(farmer.launcher_id, {}),
                        account_infos.get(farmer.launcher_id))

                await self.compute_leaderboard_info(farmers)  # Done after compute_farmer_statistics.
                await self.compute_pool_netspace(farmers, farmer_row_dict)
                await self.compute_weekly_payout_promotion(promotions.get("WeeklyPayout"), farmers, farmer_row_dict)

                farmer_discounts = {}
                if update_farmer_discount_watch.expired():
                    self.compute_farmer_discounts(farmers, farmer_discounts, promotions["FeeDiscount"])

                await self.store.clear_harvester_hide_state()

                # Save farmer info last.
                await self.store.update_farmer_statistics(farmers, farmer_discounts, check_integrity=False)

                # Save where we left off.
                await self.store.update_pool_data("StatisticTimestamps", timestamps)

                if send_discord_notification_watch.expired():
                    await self.create_discord_notification(farmers, account_infos)

            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

        logging.info("Checking farmer statistics integrity...")
        await self.store.check_farmer_statistics_integrity(farmers)

    async def create_discord_notification(self, farmers: List[FarmerInfo], account_infos: Dict[str, AccountInfo]):
        # Send notification once per day per harvester.
        # Store state of last known online, and only trigger notification if harvester is recently offline.
        notification_to_send: List[AccountInfo, str] = []
        notified_state_to_save = {}
        for farmer in farmers:
            account = account_infos.get(farmer.launcher_id)
            if (not account or not account.discord_verified or not account.setting.discord_username
                or not account.setting.enable_notify):
                continue

            for harvester in farmer.harvesters:
                if harvester.plot_size < 10:  # We don't send notification for less than 10TiB.
                    continue

                notified_state = account.get_notified_state(harvester.harvester_id)
                if harvester.health.online:
                    if notified_state and not notified_state.online:
                        notified_state.online = True
                        notified_state_to_save[account.launcher_id] = account
                else:
                    if notified_state:
                        if not within_24_hour(notified_state.date) and notified_state.online:
                            notified_state.date = datetime_utcnow_iso()
                            notified_state.online = False
                            notification_to_send.append((account, harvester))
                            notified_state_to_save[account.launcher_id] = account
                    else:
                        account.notified_states.append(AccountInfo.NotifiedState(
                            harvester.harvester_id, datetime_utcnow_iso(), False))
                        notification_to_send.append((account, harvester))
                        notified_state_to_save[account.launcher_id] = account

        logging.info("Number of discord notification to send: %s", len(notification_to_send))

        if notified_state_to_save:
            await self.store.save_account_notified_state(notified_state_to_save.values())

        if notification_to_send:
            asyncio.create_task(self.send_discord_notification(notification_to_send))

    async def send_discord_notification(self, notifications: List[Tuple[AccountInfo, FarmerInfo.Harvester]]):
        dm_messages = []
        for account, harvester in notifications:
            harvester_id_short = harvester.harvester_id[0:8]
            harvester_alias = harvester.alias if harvester.alias else harvester_id_short
            harvester_link = f"https://www.ggpool.org/farmer/{account.launcher_id}?harvester={harvester_id_short}"
            message = "Your harvester (%s) has not submit any partial recently: %s" % (harvester_alias, harvester_link)
            dm_messages.append((account.setting.discord_username, message))
        discord_dm = discord_bot.DiscordDM(self.pool_config)
        await discord_dm.send(dm_messages)

    async def compute_pool_netspace(self, farmers: List[FarmerInfo], farmer_row_dict: Dict):
        region_labels = {
            "us": "Americas",
            "asia": "Asia",
            "eu": "Europe"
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
            xch_price = "%.1f" % float(price_data["XCH"]["quote"]["USD"]["price"])
            last_updated = datetime_utcnow_iso()

            coin_price = GlobalInfo.CoinPrice(last_updated, xch_price)
            if not global_info.coin_prices or new_day(global_info.coin_prices[-1].date):
                global_info.coin_prices.append(coin_price)
            else:
                global_info.coin_prices[-1] = coin_price
            global_info.coin_prices = global_info.coin_prices[-30:]

            global_info.btc_price = "%.1f" % float(price_data["BTC"]["quote"]["USD"]["price"])
        global_info.global_netspace = format_bytes(self.global_netspace_byte)
        if self.weekly_pot:
            global_info.weekly_pot = self.weekly_pot

    async def compute_pool_info(self, pool_data, account_settings):
        global_netspace_tib = byte_to_tebibyte(self.global_netspace_byte)
        pool_info = pool_data.get("PoolInfo")
        pool_info.pool_point = pool_data.get("pool_point")

        # Updated by update_pool_summary() with low frequency queries.
        pool_info.farmer_online = pool_data.get("farmer_online")

        # We always get the latest data here for freqent fresh farmed block data.
        pool_info.farmed_blocks = await self.store.get_recent_farmed_blocks(account_settings)

        # Create list of last 30 days total number of blocks found per day.
        total_blocks_map = {}
        for block in pool_info.farmed_blocks:
            date_iso = dateutil_parser.parse(block.date).date().isoformat()
            if date_iso in total_blocks_map:
                total_blocks_map[date_iso] += 1
            else:
                total_blocks_map[date_iso] = 1

        pool_info.total_farmed_blocks = []
        start_date = datetime_utcnow()
        for i in range(30):
            date_iso = start_date.date().isoformat()
            if date_iso in total_blocks_map:
                pool_info.total_farmed_blocks.append(PoolInfo.TotalFarmedBlock(start_date.isoformat(), total_blocks_map[date_iso]))
            else:
                pool_info.total_farmed_blocks.append(PoolInfo.TotalFarmedBlock(start_date.isoformat(), 0))
            start_date = start_date - timedelta(days=1)
        pool_info.total_farmed_blocks.reverse()

        # Calculate pool luck.
        pool_info.luck_week = self.calculate_pool_luck(pool_info, global_netspace_tib, 7 * 24 * 60)
        pool_info.luck_month = self.calculate_pool_luck(pool_info, global_netspace_tib, 30.4167 * 24 * 60)

        netspace = pool_data.get("Netspace")
        if netspace.size:
            if pool_info.pool_netspaces:
                if netspace.new_day(pool_info.pool_netspaces[-1]):
                    pool_info.pool_netspaces.append(netspace)
                else:
                    pool_info.pool_netspaces[-1] = netspace
            else:
                pool_info.pool_netspaces.append(netspace)
            pool_info.pool_netspaces = pool_info.pool_netspaces[-30:]  # Keep latest 30 days.

            pool_netspace_byte = sum(netspace.size.values())
            time_to_win_mins = calculate_time_to_win(global_netspace_tib, pool_netspace_byte)
            if time_to_win_mins is not None:
                pool_info.estimate_win_time = format_minutes(time_to_win_mins)
            else:
                pool_info.estimate_win_time = 'Unknown'

        # Finally trim blocks.
        pool_info.farmed_blocks = pool_info.farmed_blocks[:50]

        # Number coin win divide by total pool space.
        # TODO: Add this (may not be necessary).
        #pool_info.coin_per_tib = pool_data.get("coin_per_tib")

    def calculate_pool_luck(self, pool_info, global_netspace_tib, num_minutes):
        pool_netspaces = [n for n in pool_info.pool_netspaces if within_minute(n.date, num_minutes)]
        if len(pool_netspaces) == 0:
            avg_pool_netspace = 0
        else:
            avg_pool_netspace = sum(sum(n.size.values()) for n in pool_netspaces) / len(pool_netspaces)
        estimate_win_time_mins = calculate_time_to_win(global_netspace_tib, avg_pool_netspace)
        if estimate_win_time_mins is None:
            return "Unknown"
        num_expected_win_block = num_minutes / estimate_win_time_mins
        num_won_block = len([b for b in pool_info.farmed_blocks if within_minute(b.date, num_minutes)])
        return round((num_won_block / num_expected_win_block) * 100)

    async def compute_public_info(self, pool_data):
        pool_info = pool_data.get("PoolInfo")
        public_info = PublicInfo()
        public_info.capacity = sum(pool_info.pool_netspaces[-1].size.values())
        public_info.farmers_count = pool_info.farmer_online
        public_info.blocks_found = [
            PublicInfo.Block(b.block, b.date) for b in pool_info.farmed_blocks[:10]]
        public_info.fee = 0
        public_info.minpay = self.pool_config["payout_threshold"]
        await self.store.update_pool_data("PublicInfo", public_info)

    async def compute_leaderboard_info(self, farmers: List[FarmerInfo]):
        leaderboard = Leaderboard()
        num_farmer = min(len(farmers), 100)  # List top 100.
        # Assumes farmers are already sorted by points in descending order.
        for i in range(num_farmer):
            farmer = farmers[i]
            if farmer.points > 0:
                leaderboard.leaders.append(
                    Leaderboard.Leader(
                        farmer.launcher_id,
                        farmer.alias,
                        farmer.plot_size,
                        farmer.points,
                        farmer.date
                    )
                )
        await self.store.update_pool_data("Leaderboard", leaderboard)

    def compute_farmer_statistics(self, farmer, global_points, payouts, row_dict, rank, account_info):
        if account_info:
            farmer.alias = account_info.setting.launcher_alias
        else:
            farmer.alias = ""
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

        day_earning_xch = sum(
            r.reward for r in farmer.block_rewards if within_24_hour(r.date))

        earning = FarmerInfo.Earning(datetime_utcnow_iso(), round(day_earning_xch, 6))
        if not farmer.earnings or new_day(farmer.earnings[-1].date):
            farmer.earnings.append(earning)
        else:
            farmer.earnings[-1] = earning
        farmer.earnings = farmer.earnings[-30:]
        earning.average = round(statistics.mean(e.daily for e in farmer.earnings[-7:]), 6)

        found_block = FarmerInfo.FoundBlock.from_json(row_dict["found_block"])
        if found_block.block:
            if farmer.found_blocks:
                if found_block.block > farmer.found_blocks[-1].block:
                    farmer.found_blocks.append(found_block)
            else:
                farmer.found_blocks.append(found_block)
            farmer.found_blocks = farmer.found_blocks[-50:]

    def add_harvester_plot_size(self, harvester):
        # Wait for more data points before calculating estimated plot size.
        now_iso = datetime_utcnow_iso()
        if len(harvester.partials) < 4 or not harvester.plot_sizes:
            harvester.plot_sizes.append(FarmerInfo.Harvester.PlotSize(now_iso, 0))
            return

        start_date = dateutil_parser.parse(harvester.plot_sizes[-1].date) + timedelta(minutes=10)
        start_bucket = get_time_bucket(start_date, 10)
        end_bucket = get_time_bucket(datetime_utcnow() + timedelta(minutes=10), 10)
        for i in range(start_bucket, end_bucket):
            partials = [p for p in harvester.partials if within_12_hour_ago(p.date, start_date)]
            if len(partials) < 4:
                harvester.plot_sizes.append(FarmerInfo.Harvester.PlotSize(now_iso, 0))
                return

            # Edge cases or simulation run where two partials has the same timestamp.
            time_period_secs = max(difference_secs(partials[0].date, now_iso), 10)
            total_point = sum(p.point for p in partials)
            plot_size = calculate_farmer_netspace(total_point, time_period_secs)

            # Add 5% padding.  Even though we follow protocol for calculating netspace,
            # majority of farmer feels better with netspace closer to what they have or more.
            # Therefor we increase the estimated size by 5%. Note this value is for display only
            # and absolutely does not affect farmer payout.
            plot_size = plot_size + (plot_size * .05)

            harvester.plot_sizes.append(
                FarmerInfo.Harvester.PlotSize(datetime_format_iso(start_date), plot_size))
            start_date += timedelta(minutes=10)

        harvester.plot_sizes = [p for p in harvester.plot_sizes if within_24_hour(p.date)]

    def compute_harvester_info(self, farmer, harvester_partials, account_info):
        existing_ids = set(h.harvester_id for h in farmer.harvesters)
        for harvester_id in harvester_partials.keys():
            if harvester_id not in existing_ids:
                farmer.harvesters.append(FarmerInfo.Harvester(harvester_id=harvester_id))

        settings =  {h.id: h.setting for h in account_info.harvesters} if account_info else {}

        for harvester in farmer.harvesters:
            setting = settings.get(harvester.harvester_id)
            if setting and setting.alias:
                harvester.alias = setting.alias
            else:
                harvester.alias = ""

            partials = harvester_partials.get(harvester.harvester_id, [])
            partial_dates = set(p.date for p in partials)
            harvester.partials = [p for p in harvester.partials if p.date not in partial_dates]
            harvester.partials.extend(partials)

            # Fill in harvester plot_size if there's any before we trim harvester.partials.
            self.add_harvester_plot_size(harvester)

            harvester.partials = [p for p in harvester.partials if within_24_hour(p.date)]
            if harvester.partials:
                harvester.last_seen = harvester.partials[-1].date

            if harvester.plot_sizes:
                harvester.plot_size = harvester.plot_sizes[-1].size

            # If there are partials within the last minute, show harvester, otherwise go with settings.
            if setting and setting.hide:
                harvester.hide = True
            elif within_minute(harvester.last_seen, 5):
                harvester.hide = False

        # Remove obsolete harvester.
        min_obsolete_harvester_days = 7
        farmer.harvesters = [h for h in farmer.harvesters
                             if within_day(h.last_seen, min_obsolete_harvester_days)]

        farmer.plot_size = round(sum(h.plot_size for h in farmer.harvesters), 3)

        self.compute_harvester_health(farmer)

    def compute_harvester_health(self, farmer):
        # The expected minimum gap between partial submission. Each gap is 10 minutes.
        # These numbers are based on looking at everyone's farm averages.
        plot_size_to_min_gaps = {
            0: 16,
            10: 8,
            20: 6,
            30: 5,
            100: 4,
            200: 3,
        }
        additional_wait_minute = 5  # Additional minutes after gap trigger to signal harvester offline.
        plot_size_steps = sorted(plot_size_to_min_gaps.keys())

        if farmer.launcher_id == self.pool_config.get("debug_farmer_id"):
            logging.debug([h.harvester_id[0:8] for h in farmer.harvesters])
            logging.debug("DEBUG Harvester ID: %s", self.pool_config.get("debug_harvester_id"))

        for harvester in farmer.harvesters:
            size_step = [s for s in plot_size_steps if harvester.plot_size >= s][-1]
            min_gap = plot_size_to_min_gaps[size_step]

            harvester.health.online = within_minute(harvester.last_seen, (min_gap * 10) + additional_wait_minute)

            # Debugging for time since last partial.
            if harvester.harvester_id == self.pool_config.get("debug_harvester_id"):
                difference = datetime_utcnow() - dateutil_parser.parse(harvester.last_seen)
                logging.debug(
                    "DEBUG HEALTH: %s\n"
                    "harvester_id: %s\n"
                    "plot_size: %s\n"
                    "plot_size_steps: %s\n"
                    "size_step: %s\n"
                    "min_gap: %s\n"
                    "health: %s\n"
                    "datetime_utcnow %s\n"
                    "dateutil_parser.parse %s\n"
                    "within_minute diff %s\n",
                    farmer.launcher_id,
                    harvester.harvester_id, harvester.plot_size, plot_size_steps, size_step, min_gap,
                    within_minute(harvester.last_seen, min_gap * 10 + additional_wait_minute),
                    datetime_utcnow(), dateutil_parser.parse(harvester.last_seen),
                    datetime_utcnow() - dateutil_parser.parse(harvester.last_seen))

    def compute_farmer_discounts(self, farmers: List[FarmerInfo], farmer_discounts: Dict,
                                 promotion: promotion_record.FeeDiscount):
        max_discount = 0.15  # Both for rank and tenure.
        rank_discount_range = 1000.0  # The max rank that receives discount.
        tenure_discount_range = 360.0  # Number of days.
        date_now = datetime_utcnow()
        decimal_place = 4
        promo_discount = promotion.get() if promotion else 0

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

    async def compute_weekly_payout_promotion(
        self, promo, farmers: List[FarmerInfo], farmer_row_dict: Dict):
        try:
            # 1. Check if there's promotion coin available to distribute.
            # 2. Check payout date:
            #     a) Check locked farmer, then check again for qualified farmer.
            #     b) Make payout
            # 3. Mark farmer's page to tell them if they're qualified.
            payout_amount, qualified_farmers = self.get_weekly_payout_promo_info(promo, farmers)
            self.update_weekly_pot(promo, payout_amount, len(qualified_farmers))

            today = datetime_utcnow()
            if not promo:
                return
            if promo.triggered_date and promo.triggered_date.date() == today.date():
                return
            if promo.payout_day != "daily" and promo.payout_day != calendar.day_name[today.weekday()].lower():
                return

            logging.debug("payout_amount %s", payout_amount)

            if not payout_amount:
                return

            payout_data = []
            for farmer in qualified_farmers:
                launcher_id = farmer.launcher_id
                payout_data.append(
                    (launcher_id, farmer_row_dict[launcher_id]['payout_instructions'], payout_amount))
            await self.store.insert_promo_payouts(payout_data)
            logging.info("Created %s promo payments of %sXCH for total of %sXCH.",
                         len(qualified_farmers), payout_amount / (10 ** 12), promo.pot_amount)
        except Exception as e:
            error_msg = self.print_loop_error(e)
            await self.test.failed(error_msg)

    def get_weekly_payout_promo_info(self, promo, farmers: List[FarmerInfo]):
        if not promo or promo.pot_amount <= 0:
            return 0, []
        qualified_farmers = [f for f in farmers if f.plot_size > WEEKLY_PAYOUT_PROMO_MIN_TIB
                             and f.launcher_id not in POOLS_LAUNCHER_IDS]
        if not qualified_farmers:
            logging.warning("No farmer qualified for weekely promo payout.")
            return 0, []
        payout_amount = math.floor(promo.pot_amount * (10 ** 12) / len(qualified_farmers))
        return payout_amount, qualified_farmers

    def update_weekly_pot(self, promo, payout_amount, num_qualified_farmer):
        DAYS = ['monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday', 'sunday', 'daily']
        weekly_pot = GlobalInfo.WeeklyPot()
        if promo:
            if promo.payout_day in DAYS:
                if promo.payout_day == "daily":
                    next_day = (datetime_utcnow().weekday() + 1) % 7
                    weekly_pot.payout_day = calendar.day_name[next_day].lower()
                else:
                    weekly_pot.payout_day = promo.payout_day
                weekly_pot.pot_amount = promo.pot_amount
                weekly_pot.payout_amount = payout_amount
                weekly_pot.min_payout_tib = WEEKLY_PAYOUT_PROMO_MIN_TIB
                weekly_pot.num_farmers = num_qualified_farmer
            else:
                weekly_pot.payout_day = None
                logging.error("Unexpected promo payout day.")
        self.weekly_pot = weekly_pot


def get_harvester(farmer, harvester_id):
    for harvester in farmer.harvesters:
        if harvester.harvester_id == harvester_id:
            return harvester


def within_24_hour(past_date_str):
    return within_day(past_date_str, 1)


def within_minute(past_date_str, minutes: int):
    if not past_date_str:
        return False
    difference = datetime_utcnow() - dateutil_parser.parse(past_date_str)
    return (difference.total_seconds() / 60) <= minutes


def new_day(past_date_str):
    return datetime_utcnow().date() > dateutil_parser.parse(past_date_str).date()


def get_time_bucket(date, minutes):
    return math.floor((date.timestamp() / 60) / minutes)


def is_new_time_bucket(past_date, current_date, minutes):
    now_bucket = math.floor((current_date.timestamp() / 60) / minutes)
    date_bucket = math.floor((date.timestamp() / 60) / minutes)
    return now_bucket != date_bucket


def within_day(past_date_str, days):
    if not past_date_str:
        return False
    difference = datetime_utcnow() - dateutil_parser.parse(past_date_str)
    return difference.days < days


def difference_secs(from_date: str, to_date: str):
    difference = dateutil_parser.parse(to_date) - dateutil_parser.parse(from_date)
    return difference.total_seconds()


def within_12_hour_ago(from_date_str , to_date):
    from_date = dateutil_parser.parse(from_date_str)
    difference = to_date - from_date
    return difference.total_seconds() / 3600 <= 12 and from_date < to_date


def calculate_time_to_win(global_netspace, netspace):
    """global_netspace and netspace should be in the same units (tebibytes)."""
    minutes = -1
    SECONDS_PER_BLOCK = (24 * 3600) / 4608
    proportion = netspace / global_netspace
    if proportion == 0:
        return None
    minutes = int((SECONDS_PER_BLOCK / 60) / proportion)
    return minutes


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
