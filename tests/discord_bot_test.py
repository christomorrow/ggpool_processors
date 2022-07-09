"""Tests discord_bot.py

.\venv\Scripts\python -m tests.discord_bot_test DiscordTooLTest.test_send_direct_message
 C:\Users\chris\venv\Scripts\python -m tests.discord_bot_test DiscordTooLTest.test_send_block_win
 
Note: You can ignore RuntimeError: Event loop is closed (not sure how to fix it).
"""

import unittest
from pool.tools import discord_bot
from unittest import IsolatedAsyncioTestCase


WEB_HOOK_URL = "https://discord.com/api/webhooks/925001687872184361/nbQP4NHCo0YOkv4oJZBhlLzK-VwVsnRwRi-xkDBkOJ9BbLeHgYwPnOSskUvspNskXjXE"


class DiscordTooLTest(IsolatedAsyncioTestCase):

    async def test_send_block_win(self):
        await discord_bot.send_block_win(
            WEB_HOOK_URL, 4234234, "6d6b85084c8b12086ffe58d8f0d7c7510542a0691b68fdbb5d0fd2fe50bc3fd8")

    async def test_send_direct_message(self):
        dm = discord_bot.DiscordDMConfirm(
            {"discord_ggbot_token": "OTQ0NzQzNTYwMTIzNjY2NDcz.YhGDAQ.h_qcpGIyRsqIymaJp6rq2hjDve0"})
        user_confirmed = await dm.send("ggman#5944", "hello world")
        print("User confirmed: ", user_confirmed)


if __name__ == "__main__":
    unittest.main()
