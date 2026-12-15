"""API web server for pool website.

Test endpoints:
http://127.0.0.1:8080/api/farmer_info?launcher_id=20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173
https://www.ggpool.org/api/farmer_info?launcher_id=b1b1e981da9c962d0a901461fa74391e5bca6824405acb7a75232d04b043a14b
http://127.0.0.1:8080/api/pool_info
http://127.0.0.1:8080/api/leaderboard
http://127.0.0.1:8080/api/global_info
http://127.0.0.1:8080/api/login
"""

import argparse
import asyncio
from datetime import datetime, timedelta
from hashlib import sha512
from http import HTTPStatus
import logging
import os
import re
import time
from typing import Dict
import yaml
import aiohttp
from aiohttp import web
from aiohttp_session import get_session, setup
from aiohttp_session.cookie_storage import EncryptedCookieStorage
from aiohttp_middlewares import cors_middleware

from chia.protocols.pool_protocol import AuthenticationPayload
from chia.util.byte_types import hexstr_to_bytes
from chia.util.ints import uint8, uint64
from chia.types.blockchain_format.sized_bytes import bytes32
from blspy import AugSchemeMPL, G2Element
from chia.util.bech32m import decode_puzzle_hash
from chia.util.hash import std_hash

from .api_protocol import (
        AccountInfo, AccountSetting, GlobalInfo, PoolInfo, Leaderboard, FarmerInfo, PublicInfo)
from .exception import GGStatusException
from .store.api_store import ApiStore
from .api_util import (
    get_authorized_launcher_id, get_ssl_context, obj_to_compressed_response,
    error_handler_middleware, session_middleware, UsernameValidator, PasswordValidator,
    HarvesterAliasValidator, LauncherAliasValidator, DiscordUsernameValidator, PayoutAddressValidator)
from .util import ExitSignal, StopWatch, check_authentication_token, validate_payout_instruction
from .tools import loki_logger, discord_bot
from .rate_limiter import too_soon, Limit
from .live_test_case import LiveStat


parser = argparse.ArgumentParser(description='Run API server.')
parser.add_argument('--mode', type=str, default="test", choices=["test", "sim", "prod"],
                    help='Mode to run.  Default None for test mode.')


class ApiServer:

    def __init__(self):
        with open(os.getcwd() + "/config.yaml") as f:
            self.config: Dict = yaml.safe_load(f)
        self.args, _ = parser.parse_known_args()
        self.store = ApiStore()
        self.host = self.config["api_server"]["server_host"]
        self.port = int(self.config["api_server"]["server_port"])

    async def start(self):
        db_name = "chia" if self.args.mode == "prod" else "chia_staging"
        enable_ssl = self.args.mode == "prod"
        await self.store.connect(self.config["database_host"], db_name=db_name, enable_ssl=enable_ssl)
        config, _ = await self.store.get_pool_configs()
        self.config.update(config)
        loki_logger.enable_logging(
            self.config,
            self.store.hostname,
            self.__class__.__name__,
            self.args.mode)
        self.stat = LiveStat(self.__class__.__name__, self.store, self.config)
        await self.stat.start()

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

    async def index(self, _) -> web.Response:
        """Returns the index page.

        This is meant mainly for testing sessions.
        """
        index_html = self.config["home_page"] + "/index.html"
        return web.FileResponse(index_html)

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
            return web.Response(status=HTTPStatus.BAD_REQUEST, text="Unknown farmer.")
        return obj_to_compressed_response(farmer)

    @Limit(max_calls=500)
    async def get_account_info(self, request: web.Request) -> web.Response:
        """Return a logged in user's private account information."""
        launcher_id: str = await get_authorized_launcher_id(request)
        if launcher_id:
            if too_soon('get_account_info/launcher_id', launcher_id, 1, 1):
                return web.Response(status=HTTPStatus.TOO_MANY_REQUESTS, text="Too many request.")
            account_info = await self.store.get_account_info_for_launcher_id(launcher_id)
            return obj_to_compressed_response(account_info)
        return web.Response(status=HTTPStatus.NO_CONTENT)

    @Limit(max_calls=500)
    async def put_account_info(self, request: web.Request) -> web.Response:
        """Return a logged in user's private account information."""
        launcher_id: str = await get_authorized_launcher_id(request)
        if not launcher_id:
            return web.Response(status=HTTPStatus.UNAUTHORIZED)
        if too_soon('put_account_info/launcher_id', launcher_id, 1, 1):
            return web.Response(status=HTTPStatus.TOO_MANY_REQUESTS, text="Too many request.")

        data = await request.post()
        if data.get("harvester"):
            return await self.update_harvester_setting(launcher_id, data)

        if data.get("setting"):
            return await self.update_account_setting(launcher_id, data)

    async def update_account_setting(self, launcher_id: str, data: Dict) -> web.Response:
        new_settings = AccountSetting.from_json(data.get("setting"))
        if new_settings.launcher_alias:
            new_settings.launcher_alias = new_settings.launcher_alias.strip()
        DiscordUsernameValidator.validate(new_settings.discord_username)
        LauncherAliasValidator.validate(new_settings.launcher_alias)
        PayoutAddressValidator.validate(new_settings.payout_address)

        account_info = await self.store.get_account_info_for_launcher_id(launcher_id)
        if account_info.setting.launcher_alias != new_settings.launcher_alias:
            all_launcher_aliases = await self.store.get_all_launcher_aliases()
            if new_settings.launcher_alias and new_settings.launcher_alias in all_launcher_aliases:
                return web.Response(status=HTTPStatus.BAD_REQUEST, text="Launcher alias already exists.")
            account_info.setting.launcher_alias = new_settings.launcher_alias

        account_info.setting.enable_notify = new_settings.enable_notify

        # TODO: Implement Discord spam blocking by storing a block list per user.
        discord_verified = None
        if new_settings.discord_username != account_info.setting.discord_username:
            # Limit the frequency changing discord username to prevent spam.
            if new_settings.discord_username:
                if too_soon("update_account_discord_username/launcher_id", launcher_id, 1, 60 * 60):
                    # We do want to save any settings that has been changed.
                    await self.store.put_account_settings(launcher_id, account_info.setting)
                    return web.Response(
                        status=HTTPStatus.TOO_MANY_REQUESTS,
                        text="Too frequent Discord username change request. You must wait 1 hour.")

            # Save discord name and then send out confirmation.
            account_info.setting.discord_username = new_settings.discord_username

            if new_settings.discord_username:
                asyncio.create_task(self.verify_discord_username(launcher_id, new_settings.discord_username))
            discord_verified = False

        payout_address_verified = None
        payout_instruction = None
        if new_settings.payout_address != account_info.setting.payout_address:
            if new_settings.payout_address and too_soon("update_account_payout_address/launcher_id", launcher_id, 1, 30 * 60):
                await self.store.put_account_settings(launcher_id, account_info.setting, discord_verified)
                return web.Response(
                    status=HTTPStatus.TOO_MANY_REQUESTS,
                    text="Too frequent Payout address change request. You must wait 30 minutes.")
            account_info.setting.payout_address = new_settings.payout_address
            payout_address_verified = False
            payout_instruction = ''
            if account_info.setting.payout_address:
                payout_instruction = validate_payout_instruction(account_info.setting.payout_address)
                await self.store.add_mojo_payout(launcher_id, payout_instruction, label="payout_address_change")

        # Save any changes to settings.
        await self.store.put_account_settings(
            launcher_id, account_info.setting, discord_verified, payout_address_verified, payout_instruction)
        return web.Response()

    async def verify_discord_username(self, launcher_id: str, discord_username: str):
        try:
            dm_confirm = discord_bot.DiscordDMConfirm(self.config)
            confirm_msg = (f"A request from launcher ID {launcher_id} has been made to link with your "
                           "Discord user name. Please type YES to confirm, otherwise NO.")
            if await dm_confirm.send(discord_username, confirm_msg):
                await self.store.put_account_settings(launcher_id, discord_verified=True)
                dm = discord_bot.DiscordDM(self.config)
                await dm.send([(discord_username, "Your Discord user name has been verified.")])
        except Exception as e:
            logging.error(e)

    async def update_harvester_setting(self, launcher_id: str, data: Dict) -> web.Response:
        """Updates a single harvester settings."""
        new_harvester = AccountInfo.Harvester.from_json(data.get("harvester"))
        if new_harvester.setting.alias:
            new_harvester.setting.alias = new_harvester.setting.alias.strip()
        HarvesterAliasValidator.validate(new_harvester.setting.alias)
        # TODO: Validate boolean value new_harvester.setting.hide ?

        harvester = await self.store.get_account_harvester(launcher_id, new_harvester.id)
        if not harvester:
            return web.Response(status=HTTPStatus.BAD_REQUEST, text="Harvester does not exist.")

        has_change = False
        if new_harvester.setting.alias != harvester.setting.alias:
            harvester.setting.alias = new_harvester.setting.alias
            has_change = True
        if new_harvester.setting.hide != harvester.setting.hide:
            harvester.setting.hide = new_harvester.setting.hide
            has_change = True
        if has_change:
            await self.store.put_account_harvester_setting(launcher_id, harvester)
        return web.Response()

    @Limit(max_calls=100)
    async def get_redirect_login(self, request) -> web.Response:
        """Login as temporary session by checking the farmer's token signature."""
        launcher_id: str = request.query["launcher_id"]
        launcher_id_bytes: bytes32 = hexstr_to_bytes(launcher_id)
        if too_soon('get_redirect_login/launcher_id', launcher_id, 1, 1):
            return web.Response(status=HTTPStatus.TOO_MANY_REQUESTS, text="Too many request.")

        if self.args.mode == "prod":
            authentication_token: uint64 = uint64(request.rel_url.query["authentication_token"])
            authentication_token_error = check_authentication_token(
                launcher_id_bytes, authentication_token, self.authentication_token_timeout
            )
            if authentication_token_error is not None:
                return authentication_token_error

            farmer_record: Dict = await self.store.get_farmer_login_record(launcher_id_bytes)
            if farmer_record is None:
                return web.Response(status=HTTPStatus.BAD_REQUEST, text="Unknown farmer.")

            signature: G2Element = G2Element.from_bytes(hexstr_to_bytes(request.rel_url.query["signature"]))
            message: bytes32 = std_hash(
                AuthenticationPayload("get_login", launcher_id_bytes, self.default_target_puzzle_hash, authentication_token)
            )
            if not AugSchemeMPL.verify(farmer_record.authentication_public_key, message, signature):
                return web.Response(status=HTTPStatus.UNAUTHORIZED,
                                    text=f"Failed to verify signature for {launcher_id_bytes.hex()}")

        await self.store.create_unregistered_account(launcher_id)
        expiration = datetime.now() + timedelta(minutes=30)
        session = await get_session(request)

        # You must set a value into the session object in order for the session
        # to persist into subsequent requests. Omitting this step will mean that
        # the browser client will not receive a session cookie.
        session["launcher_id"] = launcher_id
        session["expiration"] = expiration.timestamp()
        raise web.HTTPFound(f"/farmer/{launcher_id}")

    @Limit(max_calls=100)
    async def post_login(self, request) -> web.Response:
        """Login using username/password when the farmer already has a registered account with us."""
        data = await request.post()
        username = data.get("username")
        password = data.get("password")
        remember_me = data.get('rememberMe')

        UsernameValidator.validate(username)
        PasswordValidator.validate(password)

        if too_soon('post_login/username', username, 1, 3):
            return web.Response(status=HTTPStatus.TOO_MANY_REQUESTS, text="Too many request.")

        account = await self.store.get_account_info_for_username(username)
        if not account:
            return web.Response(status=HTTPStatus.UNAUTHORIZED, text="Incorrect username or password.")

        salted_password = (account.salt + password).encode('utf8')
        password_hash = sha512(salted_password).hexdigest()
        if password_hash != account.password_hash:
            return web.Response(status=HTTPStatus.UNAUTHORIZED, text="Incorrect username or password.")

        now = datetime.now()
        if remember_me:
            expiration = now + timedelta(days=7)
        else:
            expiration = now + timedelta(minutes=30)

        # You must set a value into the session object in order for the session
        # to persist into subsequent requests. Omitting this step will mean that
        # the browser client will not receive a session cookie.
        session = await get_session(request)
        session["launcher_id"] = account.launcher_id
        session["expiration"] = expiration.timestamp()
        return web.Response()

    async def post_logout(self, request) -> web.Response:
        """This allows the user to log out of their web session."""
        session = await get_session(request)
        session.invalidate()
        return web.Response()

    @Limit(max_calls=100)
    async def post_register(self, request) -> web.Response:
        """Allow a user to register if they have logged in via /api/redirect_login"""
        # This checks whether the user's session is actually logged in.
        launcher_id: str = await get_authorized_launcher_id(request)
        if not launcher_id:
            return web.Response(status=HTTPStatus.FORBIDDEN, text="You are not logged in.")

        if too_soon('post_register/launcher_id', launcher_id, 1, 3):
            return web.Response(status=HTTPStatus.TOO_MANY_REQUESTS, text="Too many request.")

        data = await request.post()
        username = data.get("username")
        password = data.get("password")
        confirm_password = data.get("confirmPassword")
        UsernameValidator.validate(username)
        PasswordValidator.validate(password)
        if password != confirm_password:
            return web.Response(status=HTTPStatus.BAD_REQUEST)

        try:
            await self.store.register_account(launcher_id, username, password)
        except GGStatusException as e:
            logging.exception(e)
            return web.Response(status=e.status, text=str(e))
        return web.Response()

    @Limit(max_calls=100)
    async def post_reset_password(self, request) -> web.Response:
        launcher_id: str = await get_authorized_launcher_id(request)
        if not launcher_id:
            return web.Response(status=HTTPStatus.UNAUTHORIZED)

        if too_soon('post_reset_password/launcher_id', launcher_id, 1, 3):
            return web.Response(status=HTTPStatus.TOO_MANY_REQUESTS, text="Too many request.")

        data = await request.post()
        password = data.get("password")
        confirm_password = data.get("confirmPassword")
        PasswordValidator.validate(password)
        if password != confirm_password:
            return web.Response(status=HTTPStatus.BAD_REQUEST, text="Passwords do not match")

        await self.store.reset_account_password(launcher_id, password)
        return web.Response()

    @Limit(max_calls=100)
    async def get_download_payout_csv(self, request) -> web.Response:
        launcher_id: str = await get_authorized_launcher_id(request)
        if not launcher_id:
            return web.Response(status=HTTPStatus.UNAUTHORIZED)

        if too_soon('get_download_payout_csv/launcher_id', launcher_id, 1, 60 * 60):
            return web.Response(
                status=HTTPStatus.TOO_MANY_REQUESTS,
                text="Too many request.  You must wait another hour to download payout CSV.")

        payout_csv = await self.store.get_farmer_payout_csv(launcher_id)
        headers = {"Content-disposition": "attachment"}
        return web.Response(
            body=payout_csv,
            headers=headers
        )


async def start():
    logging.basicConfig(level=logging.DEBUG)
    session_key = os.environ.get("GGPOOL_SESSION_KEY", "")
    if not re.fullmatch(r"[0-9a-fA-F]{64}", session_key):
        raise RuntimeError("Set GGPOOL_SESSION_KEY to 64 random hexadecimal characters.")
    session_storage = EncryptedCookieStorage(bytes.fromhex(session_key))

    api_server = ApiServer()
    await api_server.start()

    allow_cors = api_server.args.mode != "prod"
    # TODO: Disable CORS.  Allow CORS while we're developing.
    allow_cors = True
    allow_credentials = api_server.args.mode == "test"
    app = web.Application()
    setup(app, session_storage)

    if allow_cors:
        app.middlewares.append(cors_middleware(
            allow_all=True,
            allow_credentials=allow_credentials,
        ))

    app.middlewares.append(session_middleware)
    app.middlewares.append(error_handler_middleware)
    app.add_routes(
        [
            web.get("/api/public_info", api_server.get_public_info),
            web.get("/api/global_info", api_server.get_global_info),
            web.get("/api/pool_info", api_server.get_pool_info),
            web.get("/api/leaderboard", api_server.get_leaderboard),
            web.get("/api/farmer_info", api_server.get_farmer_info),
            web.get("/api/redirect_login", api_server.get_redirect_login),
            web.get("/api/account_info", api_server.get_account_info),
            web.put("/api/account_info", api_server.put_account_info),
            web.post("/api/login", api_server.post_login),
            web.post("/api/logout", api_server.post_logout),
            web.post("/api/register", api_server.post_register),
            web.post("/api/reset_password", api_server.post_reset_password),
            web.get("/api/download_payout_csv", api_server.get_download_payout_csv)
        ]
    )

    if api_server.args.mode == "test":
        try:
            pass
            # Enable this as needed, since we can now use CORS with credentials.
            #app.add_routes([web.get("/", api_server.index)])
            #app.router.add_static('/', api_server.config["home_page"])
        except ValueError as e:
            logging.error(e)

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
