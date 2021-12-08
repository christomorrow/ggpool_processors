import time
import unittest
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock
import pprint
import asyncio
import os
import yaml
from unittest import mock


class ApiServerTest(IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.loop = asyncio.get_event_loop()
        self.loop.run_until_complete(self.setUpAsync())

    async def setUpAsync(self):
        pass

    async def asyncTearDown(self):
        pass

    async def test_something(self):
        pass


if __name__ == "__main__":
    unittest.main()
