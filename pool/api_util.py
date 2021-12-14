import ssl
import aiohttp
import traceback
import logging
import time
import json
from enum import Enum
import dataclasses
from typing import Callable, Optional, Any
from aiohttp import web
import datetime
import gzip
from dataclasses import dataclass
from dataclasses_json import dataclass_json


class ResponseErrorCode(Enum):
    SERVER_EXCEPTION = 1
    REQUEST_FAILED = 2
    FARMER_NOT_KNOWN = 3


@dataclass_json
@dataclass
class ErrorResponse:
    def __init__(self, error_code, error_message):
        self.error_code: int = error_code
        self.error_message: Optional[str] = error_message


def obj_to_response(o: Any) -> web.Response:
    """Converts a python object into json. Used for RPC server which returns JSON.

    Args:
        o: Object to be sent.  Instance of dataclass_json.
    """
    return web.Response(body=o.to_json(), content_type="application/json")


def obj_to_compressed_response(o: Any) -> web.Response:
    """Converts a python object into json. Used for RPC server which returns JSON.

    Args:
        o: Object to be sent.  Instance of dataclass_json.
    """
    json_str = gzip.compress(o.to_json().encode("utf-8"), compresslevel=5)
    return web.Response(body=json_str, content_type="application/json",
                        headers={"Content-Encoding": "gzip"})


def wrap_http_handler(f, allow_cors=False) -> Callable:
    async def inner(request) -> aiohttp.web.Response:
        try:
            res_object = await f(request)
            if res_object is None:
                res_object = {}
        except web.HTTPRedirection as e:
            raise e
        except Exception as e:
            tb = traceback.format_exc()
            logging.error(f"Error while handling message: {tb}")
            # TODO: Don't send internal error message.
            if len(e.args) > 0:
                res_object = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e.args[0]}")
            else:
                res_object = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e}")
        if allow_cors:
            return add_cors_header(res_object)
        else:
            return res_object
    return inner


def get_ssl_context(config):
    if config["api_server"]["server_use_ssl"] is False:
        return None
    ssl_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ssl_context.load_cert_chain(config["server"]["server_ssl_crt"], config["server"]["server_ssl_key"])
    return ssl_context


def add_cors_header(response: web.Response) -> web.Response:
    response.headers["Access-Control-Allow-Origin"] = "*"
    return response


def error_response(code: ResponseErrorCode, message: str):
    error: ErrorResponse = ErrorResponse(code.value, message)
    return obj_to_response(error)
