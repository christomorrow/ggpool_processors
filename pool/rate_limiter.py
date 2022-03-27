"""Simple pool public enpoints rate limiter."""

import asyncio
import time

from .util import error_response
from chia.protocols.pool_protocol import (
    PoolErrorCode,
)
from chia.util.lru_cache import LRUCache
from .live_test_case import Level

# The highest number of farmers we expect to hit our server.
CACHE_SIZE = 60000
#  Endpoints we expect to have limiters (see pool_server.py).
LIMIT_DICT = {
    'get_farmer/launcher_id': LRUCache(CACHE_SIZE),
    'post_farmer/launcher_id': LRUCache(CACHE_SIZE),
    'put_farmer/launcher_id': LRUCache(CACHE_SIZE),
    'get_login/launcher_id': LRUCache(CACHE_SIZE),
    'post_partial/launcher_id': LRUCache(CACHE_SIZE),
    'get_account_info/launcher_id': LRUCache(CACHE_SIZE),
    'put_account_info/launcher_id': LRUCache(CACHE_SIZE),
    'get_redirect_login/launcher_id': LRUCache(CACHE_SIZE),
    'post_login/launcher_id': LRUCache(CACHE_SIZE),
    'post_register/launcher_id': LRUCache(CACHE_SIZE),
    'post_reset_password/launcher_id': LRUCache(CACHE_SIZE),
    'post_login/username': LRUCache(CACHE_SIZE),
    'update_account_discord_username/launcher_id': LRUCache(CACHE_SIZE),
    'update_account_payout_address/launcher_id': LRUCache(CACHE_SIZE),
    'get_download_payout_csv/launcher_id': LRUCache(CACHE_SIZE),
}


class Limit:

    def __init__(self, max_calls=5, period_secs=1):
        self.max_calls = max_calls
        self.period_secs = period_secs
        self.clock = time.monotonic
        self.last_reset_secs = 0
        self.num_calls = 0

    def __call__(self, func):
        async def wrapper(*args, **kwargs):
            stat = args[0].stat
            start_time = stat.start_time()
            try:
                if self.num_calls >= self.max_calls:
                    sleep_period = self._period_remaining()
                    if sleep_period:
                      await asyncio.sleep(sleep_period)

                if self._period_remaining() <= 0:
                    self.num_calls = 0
                    self.last_reset_secs = self.clock()

                self.num_calls += 1

                return await func(*args, **kwargs)
            finally:
                await stat.add(
                    '/' + func.__name__, start_time, method='avg', unit='10s',
                    level=Level.CRITICAL, type='endpoint')
        return wrapper

    def _period_remaining(self):
        elapsed = self.clock() - self.last_reset_secs
        return self.period_secs - elapsed



class HitRate:
    def __init__(self, timestamp, count):
        self.timestamp = timestamp
        self.count = count


def too_soon(tag_key: str, tag_value: str, limit: int, interval_secs: int):
    """Check if tag if too recent.

    Implements simple leaky bucket rate limiter.  We keep the timestamp of each
    hit and slide the window over keeping |interval_secs| of timestamps.  Then
    check whether number of timestamps is < |limit|.
    """
    now_time = time.monotonic()
    timestamps = LIMIT_DICT[tag_key].get(tag_value)
    if timestamps:
        # Add new hit and slide the window left from now to -|interval_secs|.
        timestamps.append(now_time)
        start_window = now_time - interval_secs
        timestamps = [t for t in timestamps if t > start_window]
        LIMIT_DICT[tag_key].put(tag_value, timestamps)
        return len(timestamps) > limit
    else:
        LIMIT_DICT[tag_key].put(tag_value, [now_time])
    return False


@Limit(max_calls=5, period_secs=1)
async def test_call(x):
    print(x)


async def worker():
    for x in range(100):
        time.sleep(0.1)
        await test_call(x + 1)


def main():
    asyncio.run(worker())


if __name__ == "__main__":
    main()
