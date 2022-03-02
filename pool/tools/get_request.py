import logging

from requests.exceptions import ConnectionError
from aiohttp import ClientSession


async def get(url, params, headers):
    try:
        async with ClientSession(headers=headers) as session:
            async with session.get(url, params=params) as response:
                return await response.json()
    except Exception as e:
        logging.error(e)
    return None
