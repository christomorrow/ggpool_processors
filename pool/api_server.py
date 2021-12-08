"""API web server for pool website.

Test endpoints:
http://127.0.0.1:8080/api/farmer_info?launcher_id=20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173
http://127.0.0.1:8080/api/pool_info
http://127.0.0.1:8080/api/leaderboard
http://127.0.0.1:8080/api/global_info
"""

import asyncio
import logging
import os
from typing import Dict
from urllib.parse import urljoin
import yaml
import argparse

import aiohttp
from aiohttp import web

from .api_protocol import GlobalInfo, PoolInfo, Leaderboard, FarmerInfo
from .store.api_store import ApiStore
from .api_util import (
    wrap_http_handler, get_ssl_context, ResponseErrorCode, error_response, ExitSignal,
    obj_to_compressed_response)
from .tools import loki_logger

parser = argparse.ArgumentParser(description='Run API server.')
parser.add_argument('--mode', type=str, default="test", choices=["test", "sim", "prod"],
                    help='Mode to run.  Default None for test mode.')


class ApiServer:

    def __init__(self):
        with open(os.getcwd() + "/config.yaml") as f:
            self.config: Dict = yaml.safe_load(f)
        self.store = ApiStore()
        self.host = self.config["api_server"]["server_host"]
        self.port = int(self.config["api_server"]["server_port"])
        self.args, _ = parser.parse_known_args()

    async def start(self):
        db_name = "chia" if self.args.mode == "prod" else "chia_staging"
        await self.store.connect(db_name=db_name, enable_ssl=False)  # TODO: Enable SSL (doesn't work on Windows).
        loki_logger.enable_logging(
            self.config,
            self.store.hostname,
            self.__class__.__name__,
            self.args.mode)
        logging.info("API Server started at: %s", self.host + ":" + str(self.port))

    async def stop(self):
        await self.store.close()
        logging.info("Server stopped.")

    async def index(self, _) -> web.Response:
        """Returns the index page.
        """
        index_html = urljoin(self.config["home_page"], "index.html")
        return web.FileResponse(index_html)

    async def get_global_info(self, _) -> web.Response:
        """Returns GlobalInfo json.

        Contains coin prices, global netspaces; generally displayed on top of the page.
        """
        info: GlobalInfo = await self.store.get_pool_data("GlobalInfo")
        return obj_to_compressed_response(info)

    async def get_pool_info(self, _) -> web.Response:
        """Returns PoolInfo json.

        Contains pool specific data (pool space), generally displayed on the front page.
        """
        info: PoolInfo = await self.store.get_pool_data("PoolInfo")
        return obj_to_compressed_response(info)

    async def get_leaderboard(self, _) -> web.Response:
        """Returns Leaderboard json.

        List farmer ranks.  Displayed on /leaderboard page.
        """
        info: Leaderboard = await self.store.get_pool_data("Leaderboard")
        return obj_to_compressed_response(info)

    async def get_farmer_info(self, request: web.Request) -> web.Response:
        """Returns FarmerInfo json for launcher_id.

        Contains all farmer specific data.  Displayed on the user page.
        """
        launcher_id: str = request.rel_url.query["launcher_id"]
        farmer: FarmerInfo = await self.store.get_farmer_data(launcher_id)
        if not farmer:
            return error_response(ResponseErrorCode.FARMER_NOT_KNOWN, "Unknown farmer.")
        return obj_to_compressed_response(farmer)


async def start():
    logging.basicConfig(level=logging.DEBUG)
    api_server = ApiServer()
    await api_server.start()

    app = web.Application()
    app.add_routes(
        [
            web.get("/api/global_info", wrap_http_handler(api_server.get_global_info)),
            web.get("/api/pool_info", wrap_http_handler(api_server.get_pool_info)),
            web.get("/api/leaderboard", wrap_http_handler(api_server.get_leaderboard)),
            web.get("/api/farmer_info", wrap_http_handler(api_server.get_farmer_info)),
        ]
    )
    # Production will use nginx for serving static files.
    if api_server.args.mode == "test":
        app.add_routes([web.get("/", wrap_http_handler(api_server.index))])
        app.router.add_static('/', api_server.config["home_page"])
    app_runner = aiohttp.web.AppRunner(app, access_log=None)
    await app_runner.setup()
    ssl_context = get_ssl_context(api_server.config)
    site = aiohttp.web.TCPSite(
        app_runner,
        host=api_server.host,
        port=api_server.port,
        ssl_context=ssl_context,
    )
    await site.start()

    exit_signal = ExitSignal()
    while not exit_signal.is_set():
        await asyncio.sleep(45)
        await api_server.store.update_process_status("api_server", "running")
    await api_server.stop()
    await app_runner.cleanup()


def main():
    asyncio.run(start())


if __name__ == "__main__":
    main()
