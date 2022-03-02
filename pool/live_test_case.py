"""Class for instrumenting code for live testing and timing."""

import inspect
import time
from typing import Callable, Union, Any, Optional
import socket
import asyncio
import logging
import traceback

from .record import TestResultRecord, StatResultRecord


class Level:
     BASIC = 1  # For testnet only.
     HIGH = 2  # Temporary enabling only.  Should be able to handle high traffic.
     CRITICAL = 3  # Always on.


class Timestamp:
    def __init__(self):
        self.value = time.perf_counter()


class LiveTest:

    known_tests = {
        "PoolServer": (
            "get_farmer",
            "get_pool_info",
            "post_farmer",
            "post_partial",
            "process_partial",
            "put_pending_point_partials_loop",
            "start",
            "start_pool_server",
            "put_farmer",
            "login_response",
            "add_farmer",
            "update_farmer",
        ),
        "RewardProcessor": (
            "collect_pool_rewards_loop",
            "get_pay_to_singleton_phs_loop",
            "start"
        ),
        "PaymentProcessor": (
            "start",
            "create_payment_loop",
            "submit_payment_loop",
        ),
        "PartialProcessor": (
            "start",
            "confirm_partials_loop",
            "check_and_confirm_partial",
            "distribute_block_reward_loop"
        ),
        "PoolService": (
            "start",
            "wallet_report_loop",
            "clean_database_loop",
            "compute_farmer_statistics_loop",
            "compute_pool_info_loop",
            "compute_weekly_payout_promotion",
        )
    }

    def __init__(self, case_name, store, pool_configs):
        self.case_name = case_name
        self.store = store
        self.pool_configs = pool_configs
        self.test_results = asyncio.Queue()
        self.commit_test_loop_task = None

    async def start(self):
        self.group_id = await self.store.get_test_case_id(self.case_name)
        self.commit_test_loop_task = asyncio.create_task(self.commit_test_loop())
        await self.store.init_test_names(self.group_id, self.case_name, self.known_tests[self.case_name])

    async def stop(self):
        if self.commit_test_loop_task is not None:
            self.commit_test_loop_task.cancel()

    async def _add_result(self, test_name, result, message, level):
        if level < self.pool_configs["test_level"]:
            return
        assert test_name in self.known_tests[self.case_name], f"Unknown test name {self.case_name}.{test_name}"
        await self.test_results.put(
            TestResultRecord(self.group_id, self.case_name, test_name, result, message))

    async def passed(self, message: str=None, level=Level.BASIC):
        test_name = inspect.stack()[1].function
        await self._add_result(test_name, "pass", message, level)

    async def failed(self, message: str=None, level=Level.BASIC):
        test_name = inspect.stack()[1].function
        await self._add_result(test_name, "fail", message, level)

    async def warning(self, message: str=None, level=Level.BASIC):
        test_name = inspect.stack()[1].function
        await self._add_result(test_name, "warning", message, level)

    async def check(self, function_check: Callable, level=Level.BASIC):
        if level < self.pool_configs["test_level"]:
            return
        try:
            error_message = function_check()
        except Exception as e:
            error_message = str(e)
        result = "pass" if not error_message else "fail"
        test_name = inspect.stack()[1].function + '.' + function_check.__name__
        await self._init_test_name(test_name)
        await self.test_results.put(
            TestResultRecord(self.group_id, self.case_name, test_name, result, error_message))

    async def assert_true(self, name: str, condition, level=Level.BASIC):
        if level < self.pool_configs["test_level"]:
            return
        test_name = inspect.stack()[1].function + '.' + name
        result = "pass" if condition else "fail"
        await self.test_results.put(
            TestResultRecord(self.group_id, self.case_name, test_name, result))

    async def assert_false(self, name: str, condition, level=Level.BASIC):
        if level < self.pool_configs["test_level"]:
            return
        test_name = inspect.stack()[1].function + '.' + name
        result = "pass" if not condition else "fail"
        await self.test_results.put(
            TestResultRecord(self.group_id, self.case_name, test_name, result))

    async def commit_test_loop(self):
        """
        Periodically contacts the full node to get the latest state of the blockchain
        """
        while True:
            try:
                result_list = []
                qsize = self.test_results.qsize()
                try:
                  for _ in range(qsize):
                      result_list.append(self.test_results.get_nowait())
                except asyncio.QueueEmpty:
                    break
                if result_list:
                    await self.store.update_test_results(result_list)
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                logging.info("Cancelled commit_test_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in commit_test_loop: {e} {error_stack}")
                await asyncio.sleep(30)


class LiveStat:
    """Class for adding program statistics.

    Cases:
      - series of code block time: time to query node
      - process time with quanity: number of payments added, 30 payments in 1 second
      - long period summary graph: number of current connections every minute
    """
    def __init__(self, case_name: str, store, pool_configs):
        self.case_name = case_name
        self.store = store
        self.pool_configs = pool_configs
        self.stat_results: Optional[asyncio.Queue] = None
        self.commit_stats_loop_task = None
        self.time_dict = {}
        self.series_dict = {}
        self.lock = asyncio.Lock()
        self.update_interval_secs = 15
        self.series_units = {}
        self.series_types = {}
        self.commit_stat_loop_task = None

    async def start(self):
        self.stat_results = asyncio.Queue()
        self.commit_stat_loop_task = asyncio.create_task(self.commit_stat_loop())

    async def stop(self):
        if self.commit_stat_loop_task is not None:
            self.commit_stat_loop_task.cancel()

    async def add(self, name: str, value: Any, unit: str=None, method=None,
                  level: Level=Level.BASIC, type: str='time', count: int=1):
        """Add a stat.

        Args:
          name: Stat name.
          value: Stat value.
          unit: Stat unit (seconds/minutes..etc.)
          method: Operation on the |value|.
              avg: Take average of the values over database update period.
              sum: Take the sum of the values over database update period.
          level: Statistic logging level.
          type: Type of metrics (time/iteration..etc)
          count: An extra metric for iteration (e.g. Number of hits over time |value|.)
        """
        if level < self.pool_configs["statistic_level"]:
            return
        assert method in ('avg', 'sum', None)
        unit = str(self.update_interval_secs) + 's' if not unit else unit
        self.series_units[name] = unit
        self.series_types[name] = type
        now = time.time()
        if isinstance(value, Timestamp):
            value = time.perf_counter() - value.value

        # The first value in the list is the sum/avg that we want later.
        if method == 'sum':
            async with self.lock:
                sum_v, n = self.series_dict.get(name, [value, 0])
                self.series_dict[name] = [sum_v + float(value), n + 1]
        elif method == 'avg':
            async with self.lock:
                avg, n = self.series_dict.get(name, [0, 1])
                new_avg = (avg * (n - 1) + float(value)) / float(n)
                self.series_dict[name] = [new_avg, n + 1]
        else:
            await self.stat_results.put(
                StatResultRecord(self.case_name, name, now, value, unit, count, type))

    def start_time(self):
        return Timestamp()

    async def commit_stat_loop(self):
        """
        Periodically contacts the full node to get the latest state of the blockchain.
        """
        while True:
            try:
                result_list = []
                qsize = self.stat_results.qsize()
                try:
                  for _ in range(qsize):
                      result_list.append(self.stat_results.get_nowait())
                except asyncio.QueueEmpty:
                    break

                async with self.lock:
                    timestamp = time.time()
                    for key in list(self.series_dict.keys()):
                        result_list.append(
                            StatResultRecord(
                                self.case_name, key, timestamp,
                                self.series_dict[key][0],
                                self.series_units[key],
                                self.series_dict[key][1],
                                self.series_types[key]))
                        del self.series_dict[key]

                if result_list:
                    await self.store.add_stat_results(result_list)
                await asyncio.sleep(self.update_interval_secs)
            except asyncio.CancelledError:
                logging.info("Cancelled commit_stat_loop, closing")
                return
            except Exception as e:
                error_stack = traceback.format_exc()
                logging.error(f"Unexpected error in commit_stat_loop: {e} {error_stack}")
                await asyncio.sleep(self.update_interval_secs)
