import unittest
import pprint
import os
import json
from pool.tools import discord_bot
from unittest import IsolatedAsyncioTestCase


WEB_HOOK_URL = "https://discord.com/api/webhooks/925001687872184361/nbQP4NHCo0YOkv4oJZBhlLzK-VwVsnRwRi-xkDBkOJ9BbLeHgYwPnOSskUvspNskXjXE"


class DiscordTooLTest(IsolatedAsyncioTestCase):

    async def test_send_block_win(self):
        await discord_bot.send_block_win(
            WEB_HOOK_URL, 4234234, "6d6b85084c8b12086ffe58d8f0d7c7510542a0691b68fdbb5d0fd2fe50bc3fd8")


if __name__ == "__main__":
    unittest.main()
