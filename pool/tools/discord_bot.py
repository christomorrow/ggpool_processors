

import discord
from discord import Webhook, AsyncWebhookAdapter
import aiohttp
import logging

from . import get_request

FARMER_URL = "https://www.ggpool.org/farmer"
MEME_API_URL = "https://meme-api.herokuapp.com/gimme/wholesomememes/3"
SAFE_MEME = False


async def send_block_win(webhook_url, block_number, farmer_id):
    async with aiohttp.ClientSession() as session:
        webhook = Webhook.from_url(webhook_url, adapter=AsyncWebhookAdapter(session))
        embed = discord.Embed(
            title="New Block Win",
            color=635122)
        embed.add_field(name="Block", value=block_number)
        embed.add_field(name="\u200b", value="\u200b", inline=True)
        embed.add_field(name="Farmer", value="[%s](%s/%s)" % (farmer_id, FARMER_URL, farmer_id))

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
