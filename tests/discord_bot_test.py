r"""Tests discord_bot.py

.\venv\Scripts\python -m tests.discord_bot_test DiscordTooLTest.test_send_direct_message
 C:\Users\chris\venv\Scripts\python -m tests.discord_bot_test DiscordTooLTest.test_send_block_win
 
Note: You can ignore RuntimeError: Event loop is closed (not sure how to fix it).
"""

import os
import unittest
from pool.tools import discord_bot
from unittest import IsolatedAsyncioTestCase


WEB_HOOK_URL = os.getenv("GGPOOL_TEST_DISCORD_WEBHOOK")
BOT_TOKEN = os.getenv("GGPOOL_TEST_DISCORD_BOT_TOKEN")
TEST_USER = os.getenv("GGPOOL_TEST_DISCORD_USER")


class DiscordTooLTest(IsolatedAsyncioTestCase):

    @unittest.skipUnless(WEB_HOOK_URL, "Set a test Discord webhook to send a message")
    async def test_send_block_win(self):
        await discord_bot.send_block_win(
            WEB_HOOK_URL, 4234234, "6d6b85084c8b12086ffe58d8f0d7c7510542a0691b68fdbb5d0fd2fe50bc3fd8", None)

    @unittest.skipUnless(BOT_TOKEN and TEST_USER, "Set a test Discord token and recipient")
    async def test_send_direct_message(self):
        dm = discord_bot.DiscordDMConfirm(
            {"discord_ggbot_token": BOT_TOKEN})
        user_confirmed = await dm.send(TEST_USER, "hello world")
        print("User confirmed: ", user_confirmed)


if __name__ == "__main__":
    unittest.main()
