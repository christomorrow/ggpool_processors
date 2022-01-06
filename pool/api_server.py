"""API web server for pool website.

Test endpoints:
http://127.0.0.1:8080/api/farmer_info?launcher_id=20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173
http://127.0.0.1:8080/api/pool_info
http://127.0.0.1:8080/api/leaderboard
http://127.0.0.1:8080/api/global_info
http://127.0.0.1:8080/api/login
"""

import asyncio
import logging
import os
from typing import Dict
import yaml
import argparse
import aiohttp
from aiohttp import web

from chia.protocols.pool_protocol import AuthenticationPayload
from chia.util.byte_types import hexstr_to_bytes
from chia.util.ints import uint8, uint64, uint32
from chia.types.blockchain_format.sized_bytes import bytes32
from blspy import AugSchemeMPL, G2Element
from chia.util.bech32m import decode_puzzle_hash
from chia.util.hash import std_hash

from .api_protocol import GlobalInfo, PoolInfo, Leaderboard, FarmerInfo, PublicInfo
from .store.api_store import ApiStore
from .api_util import (
    wrap_http_handler, get_ssl_context, ResponseErrorCode, error_response,
    obj_to_compressed_response)
from .util import ExitSignal, StopWatch, check_authentication_token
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
        await self.store.connect(self.config["database_host"], db_name=db_name)
        config, _ = await self.store.get_pool_configs()
        self.config.update(config)
        loki_logger.enable_logging(
            self.config,
            self.store.hostname,
            self.__class__.__name__,
            self.args.mode)
        # The time in minutes for an authentication token to be valid. See "Farmer authentication"
        # in SPECIFICATION.md
        self.authentication_token_timeout: uint8 = self.config["authentication_token_timeout"]
        # Using wallet 3844841818 for staging.
        # This is where the block rewards will get paid out to. The pool needs to support this
        # address forever, since the farmers will encode it into their singleton on the blockchain.
        self.default_target_puzzle_hash: bytes32 = bytes32(
            decode_puzzle_hash(self.config["default_target_address"]))
        logging.info("API Server started at: %s with mode=%s",
                     self.host + ":" + str(self.port), self.args.mode)

    async def stop(self):
        await self.store.close()
        logging.info("Server stopped.")

    async def get_public_info(self, _) -> web.Response:
        """Returns PublicInfo json.

        Used by miningpoolstats.stream/chia to poll our data.
        """
        info: PublicInfo = await self.store.get_public_info()
        return obj_to_compressed_response(info)

    async def get_global_info(self, _) -> web.Response:
        """Returns GlobalInfo json.

        Contains coin prices, global netspaces; generally displayed on top of the page.
        """
        info: GlobalInfo = await self.store.get_global_info()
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
        if launcher_id.startswith("0x"):
            launcher_id = launcher_id[2:]
        farmer: FarmerInfo = await self.store.get_farmer_data(launcher_id)
        if not farmer:
            return error_response(ResponseErrorCode.FARMER_NOT_KNOWN, "Unknown farmer.")
        return obj_to_compressed_response(farmer)

    async def get_login(self, request) -> web.Response:
        """This allows the user to log in to a web interface."""
        launcher_id: bytes32 = hexstr_to_bytes(request.rel_url.query["launcher_id"])
        authentication_token: uint64 = uint64(request.rel_url.query["authentication_token"])
        authentication_token_error = check_authentication_token(
            launcher_id, authentication_token, self.authentication_token_timeout
        )
        if authentication_token_error is not None:
            return authentication_token_error

        farmer_record: Dict = await self.store.get_farmer_login_record(launcher_id)
        if farmer_record is None:
            return error_response(
                ResponseErrorCode.FARMER_NOT_KNOWN, f"Farmer with launcher_id {launcher_id.hex()} unknown."
            )

        signature: G2Element = G2Element.from_bytes(hexstr_to_bytes(request.rel_url.query["signature"]))
        message: bytes32 = std_hash(
            AuthenticationPayload("get_login", launcher_id, self.default_target_puzzle_hash, authentication_token)
        )
        if not AugSchemeMPL.verify(farmer_record.authentication_public_key, message, signature):
            return error_response(
                ResponseErrorCode.REQUEST_FAILED,
                f"Failed to verify signature {signature} for launcher_id {launcher_id.hex()}.")
        logging.debug(f"Login successful for launcher_id: {launcher_id.hex()}")

        # TODO: Change this to whatever we need for frontend authentication flow.
        response = {}
        if farmer_record is not None:
            response["farmer_record"] = farmer_record
        return obj_to_compressed_response(response)


async def start():
    logging.basicConfig(level=logging.DEBUG)
    api_server = ApiServer()
    await api_server.start()

    allow_cors = True  # TODO: Disable CORS.
    # allow_cors = api_server.args.mode != "prod"
    app = web.Application()
    app.add_routes(
        [
            web.get("/api/public_info", wrap_http_handler(api_server.get_public_info, allow_cors)),
            web.get("/api/global_info", wrap_http_handler(api_server.get_global_info, allow_cors)),
            web.get("/api/pool_info", wrap_http_handler(api_server.get_pool_info, allow_cors)),
            web.get("/api/leaderboard", wrap_http_handler(api_server.get_leaderboard, allow_cors)),
            web.get("/api/farmer_info", wrap_http_handler(api_server.get_farmer_info, allow_cors)),
            web.get("/api/login", wrap_http_handler(api_server.get_login, allow_cors)),
        ]
    )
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
    update_progress_watch = StopWatch(secs=45)
    while not exit_signal.is_set():
        await asyncio.sleep(2)
        if update_progress_watch.expired():
            await api_server.store.update_process_status("api_server", "running")
    await api_server.stop()
    await app_runner.cleanup()


def main():
    asyncio.run(start())


if __name__ == "__main__":
    main()
