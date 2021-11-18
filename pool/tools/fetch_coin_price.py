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
    url = 'https://pro-api.coinmarketcap.com/v1/cryptocurrency/quotes/latest'
    params = {
      'symbol':'xch,btc',
      'convert':'USD'
    }
    headers = {
      'Accepts': 'application/json',
      'X-CMC_PRO_API_KEY': '9fa5a181-59db-4a40-9e72-73d09d9fe9ae',
    }
    data = await get_request(url, params, headers)
    if data:
        return data["data"]
    return None
