"""
Test getting coin price from coinmarketcap.

https://pypi.org/project/python-coinmarketcap/
"""

from requests import Request, Session
from requests.exceptions import ConnectionError, Timeout, TooManyRedirects

import time
import logging
import asyncio
import json
import os
import argparse
from aiohttp import ClientSession, ClientResponseError


async def get_request(url, params, headers):
    try:
        async with ClientSession(headers=headers) as session:
            async with session.get(url, params=params) as response:
                return await response.json()
    except Exception as e:
        logging.error(e)
    return None


async def get():
    api_key = os.getenv("GGPOOL_CMC_API_KEY")
    if not api_key:
        return None
    url = 'https://pro-api.coinmarketcap.com/v1/cryptocurrency/quotes/latest'
    params = {
      'symbol':'xch,btc',
      'convert':'USD'
    }
    headers = {
      'Accepts': 'application/json',
      'X-CMC_PRO_API_KEY': api_key,
    }
    data = await get_request(url, params, headers)
    coin_data = data.get("data")
    if not coin_data or "XCH" not in coin_data or "BTC" not in coin_data:
        logging.error("Unexpected coinmakretcap coin price response: %s", coin_data)
        return None
    return coin_data
