from discord.ext import commands
import discord
from discord import Webhook, AsyncWebhookAdapter
from typing import List, Tuple
import aiohttp
import logging
import asyncio

from . import get_request

FARMER_URL = "https://www.ggpool.org/farmer"
MEME_API_URL = "https://meme-api.herokuapp.com/gimme/wholesomememes/3"
SAFE_MEME = False
intents = discord.Intents.default()
intents.members = True  # Allows listing members in Discord server.  Also requires enabling in app.
logger = logging.getLogger('discord')
logger.setLevel(logging.INFO)
STAGING_WEB_HOOK_URL = "https://discord.com/api/webhooks/925001687872184361/nbQP4NHCo0YOkv4oJZBhlLzK-VwVsnRwRi-xkDBkOJ9BbLeHgYwPnOSskUvspNskXjXE"


async def send_block_win(webhook_url, block_number, farmer_id, account_info):
    if not webhook_url:
        webhook_url = STAGING_WEB_HOOK_URL
    farmer_alias = farmer_id
    if account_info and account_info.setting.launcher_alias:
        farmer_alias = account_info.setting.launcher_alias
    async with aiohttp.ClientSession() as session:
        webhook = Webhook.from_url(webhook_url, adapter=AsyncWebhookAdapter(session))
        embed = discord.Embed(
            title="New Block Win",
            color=635122)
        embed.add_field(name="Block", value=block_number)
        embed.add_field(name="\u200b", value="\u200b", inline=True)
        embed.add_field(name="Farmer", value="[%s](%s/%s)" % (farmer_alias, FARMER_URL, farmer_id))

        # Ignore whatever happens here.
        try:
            meme_url = await get_meme_url()
        except Exception as e:
            logging.warning("Failed to get meme. %s", e)
            mem_url = None
        embed.set_image(url=meme_url)

        try:
            await webhook.send(
                embed=embed,
                username='GGBot',
                avatar_url="https://i.imgur.com/WLSsaRl.jpeg")
        except Exception as e:
            logging.warning("Failed to get send discord block win notification. %s", e)


async def get_meme_url():
    headers = {
      'Accepts': 'application/json',
    }
    data = await get_request.get(MEME_API_URL, {}, headers)
    if not data.get("memes"):
        return None
    for meme in data["memes"]:
        if SAFE_MEME:
            if not meme["nsfw"]:
                return meme["url"]
        else:
            return meme["url"]
    return None


class DiscordDM(discord.Client):
    """Sends private messages to a list of Discord users."""

    def __init__(self, configs):
        super().__init__(intents=intents)
        self.token = configs['discord_ggbot_token']
        self.message_pack = []

    async def on_ready(self):
        await self.wait_until_ready()
        all_members = self.get_all_members()
        # TODO: Handle failed send to an individual.
        for user_name, message in self.message_pack:
            name, discriminator = user_name.split('#')
            user_id = discord.utils.get(all_members, name=name, discriminator=discriminator).id
            user = await self.fetch_user(user_id)
            await user.send(message)
        await self.close()

    async def send(self, message_pack: List[Tuple[str, str]]):
        """Sends private messages to list of users.

        Args:
            message_pack: Tuple of name with discriminator (ggman#1234) and message to send.
        """
        self.message_pack = message_pack
        await self.start(self.token)


class DiscordDMConfirm(discord.Client):
    """Sends a private message to a user and wait for 'yes' or 'no' confirmation."""

    def __init__(self, configs):
        super().__init__(intents=intents)
        self.token = configs['discord_ggbot_token']
        self.message = ''
        self.user_confirmed = False

    async def on_ready(self):
        await self.wait_until_ready()
        name, discriminator = self.user_name.split('#')
        user_id = discord.utils.get(self.get_all_members(), name=name, discriminator=discriminator).id
        user = await self.fetch_user(user_id)
        await user.send(self.message)

        def check(m):
            return m.author.id == user_id and m.guild is None and m.content.lower() in ['yes', 'no']
        try:
            response = await self.wait_for('message', timeout=60, check=check)
        except asyncio.TimeoutError:
            response = None
        self.user_confirmed = response and response.content.lower() == 'yes'
        await self.close()

    async def send(self, user_name: str, message: str):
        """Sends a message and wait for confirmation.

        Args:
            user_name: String name with discriminator (ggman#1234).
            message: A message to send privately to user.
        Returns:
            True if user confirmed, False otherwise.
        """
        self.user_name = user_name
        self.message = message
        await self.start(self.token)
        return self.user_confirmed
