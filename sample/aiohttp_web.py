"""Sample spinning up aiohttp web server with SSL."""

import asyncio
import logging
import os
import traceback
from typing import Dict, Callable, Optional, Any
import aiohttp
import yaml
import ssl
from aiohttp import web
from enum import Enum
import json
import dataclasses

from mysql_store_connection import MySqlStore


class ResponseErrorCode(Enum):
    SERVER_EXCEPTION = 1
    REQUEST_FAILED = 2


class ErrorResponse:
    def __init__(self, error_code, error_message):
        self.error_code: int = error_code
        self.error_message: Optional[str] = error_message


class WebServer:

    def __init__(self):
        # Load local static config.
        with open(os.getcwd() + "/sample_config.yaml") as f:
            self.config: Dict = yaml.safe_load(f)
        self.store = MySqlStore(db_name='chia')
        self.host = self.config["server"]["server_host"]
        self.port = int(self.config["server"]["server_port"])

    async def start(self):
      loop = asyncio.get_event_loop()
      await self.store.connect(loop)
      logging.info("Server started at: %s", self.host + ":" + str(self.port))

    async def stop(self):
        await self.store.close()
        logging.info("Server stopped.")

    async def index(self, _) -> web.Response:
        return web.Response(text="Web server started.")

    async def get_pool_info(self, _) -> web.Response:
        """Returns Json data."""
        mysql_version = await self.store.get_mysql_version()
        info_data = {
          "hello": "world",
          "mysql_version": mysql_version
        }
        return obj_to_response(info_data)


class EnhancedJSONEncoder(json.JSONEncoder):
    """
    Encodes bytes as hex strings with 0x, and converts all dataclasses to json.
    """

    def default(self, o: Any):
        if dataclasses.is_dataclass(o):
            return o.to_json_dict()
        elif hasattr(type(o), "__bytes__"):
            return f"0x{bytes(o).hex()}"
        elif isinstance(o, bytes):
            return f"0x{o.hex()}"
        return super().default(o)


def dict_to_json_str(o: Any) -> str:
    """
    Converts a python object into json.
    """
    json_str = json.dumps(o, cls=EnhancedJSONEncoder, sort_keys=True)
    return json_str


def obj_to_response(o: Any) -> web.Response:
    """
    Converts a python object into json. Used for RPC server which returns JSON.
    """
    json_str = dict_to_json_str(o)
    return web.Response(body=json_str, content_type="application/json")


def wrap_http_handler(f) -> Callable:
    async def inner(request) -> aiohttp.web.Response:
        try:
            res_object = await f(request)
            if res_object is None:
                res_object = {}
        except Exception as e:
            tb = traceback.format_exc()
            logging.warning(f"Error while handling message: {tb}")
            if len(e.args) > 0:
                res_error = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e.args[0]}")
            else:
                res_error = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e}")
            return allow_cors(res_error)
        return allow_cors(res_object)
    return inner


def get_ssl_context(config):
    if config["server"]["server_use_ssl"] is False:
        return None
    ssl_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ssl_context.load_cert_chain(config["server"]["server_ssl_crt"], config["server"]["server_ssl_key"])
    return ssl_context


def allow_cors(response: web.Response) -> web.Response:
    response.headers["Access-Control-Allow-Origin"] = "*"
    return response


def error_response(code: ResponseErrorCode, message: str):
    error: ErrorResponse = ErrorResponse(code.value, message)
    return obj_to_response(error)


web_server: Optional[WebServer] = None
web_runner: Optional[aiohttp.web.BaseRunner] = None


async def start_web_server():
    global web_server, web_runner

    # If you want to log to a file: use filename='example.log', encoding='utf-8'
    logging.basicConfig(level=logging.DEBUG)
    web_server = WebServer()
    await web_server.start()

    app = web.Application()
    app.add_routes(
        [
            web.get("/", wrap_http_handler(web_server.index)),
            web.get("/info", wrap_http_handler(web_server.get_pool_info)),
        ]
    )
    #app.router.add_static('/', web_server.config["home_page"])
    app_runner = aiohttp.web.AppRunner(app, access_log=None)
    await app_runner.setup()
    ssl_context = get_ssl_context(web_server.config)
    site = aiohttp.web.TCPSite(
        app_runner,
        host=web_server.host,
        port=web_server.port,
        ssl_context=ssl_context,
    )
    await site.start()

    while True:
        await asyncio.sleep(3600)


async def stop():
    await web_server.stop()
    await app_runner.cleanup()


def main():
    try:
        asyncio.run(start_web_server())
    except KeyboardInterrupt:
        asyncio.run(stop())


if __name__ == "__main__":
    main()
