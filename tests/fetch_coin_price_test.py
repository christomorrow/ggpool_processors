import unittest
import pprint
import os
from typing import NamedTuple, TypedDict, Dict, List
import json
from pool.tools import fetch_coin_price
from unittest import IsolatedAsyncioTestCase


class CoinPriceTest(IsolatedAsyncioTestCase):

    async def test_get_price(self):
        prices = await fetch_coin_price.get()
        pprint.pprint(prices)
        if not os.path.exists('out'):
            os.mkdir('out')
        with open('out/coin_market_cap.txt', 'w', encoding="utf-8") as file:
            file.write(json.dumps(prices))


if __name__ == "__main__":
    unittest.main()
