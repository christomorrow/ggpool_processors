import unittest
import pprint
import os
from unittest import mock
from pool.api_protocol import GlobalInfo, FarmerInfo
from typing import NamedTuple, TypedDict
from typing import Dict, List
import json
from dataclasses import dataclass, field, asdict
from dataclasses_json import dataclass_json
import datetime


class ApiProtocolTest(unittest.TestCase):

    def test_typed_json(self):
        plot_size = {
            "date": "1/2/1982",
            "size": 1.0,
            "average": 2.0
        }
        info = FarmerInfo(
            launcher_id="hello_world_id",
            plot_sizes=[FarmerInfo.PlotSize(**plot_size)]
        )
        json_info = info.to_json()

    def test_default_to_json(self):
        info = GlobalInfo()
        pprint.pprint(info.to_json())

    def test_to_json(self):
        info = GlobalInfo(
            3.0,
            [GlobalInfo.CoinPrice("1/2/1982", 3.0)]
        )
        json_info = info.to_json()
        pprint.pprint(json_info)
        pprint.pprint(GlobalInfo.from_json(json_info))

    def test_from_json_partial(self):
        json_str = '{"coin_prices": [{"date": "1/2/1983", "price": 3.0}]}'
        json_info = GlobalInfo.from_json(json_str)
        print("test_from_json_partial")
        pprint.pprint(json_info)

    def test_base_info(self):
        now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
        minute_ago = now - datetime.timedelta(minutes=1)
        now_price = GlobalInfo.CoinPrice.from_json(
            '{"date": "%s", "price": 1.0}' % now.strftime("%Y-%m-%d %H:%M:%S")
        )
        minute_ago_price = GlobalInfo.CoinPrice.from_json(
            '{"date": "%s", "price": 2.0}' % minute_ago.strftime("%Y-%m-%d %H:%M:%S")
        )
        self.assertTrue(now_price.newer(minute_ago_price))

    def test_datetime_timezone(self):
        now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat()
        out = datetime_isoformat("2021-11-08 05:34:18")
        print(now)
        print(out)


def datetime_isoformat(datetime_str):
    return datetime.datetime.strptime(
        datetime_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=datetime.timezone.utc).isoformat()


if __name__ == "__main__":
    unittest.main()
