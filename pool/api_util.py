from dataclasses import dataclass
from datetime import datetime
from enum import Enum
import gzip
import ssl
from typing import Optional, Any

from aiohttp import web
from aiohttp_session import get_session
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


async def get_authorized_launcher_id(request: web.Request) -> Optional[str]:
    session = await get_session(request)
    expiration = session.get("expiration")

    # If the "expiration" key is not there then this request is not authenticated.
    # We always set the key in our login APIs. If our `session_middleware` invalidates
    # this session, the key will no longer be there.
    if not expiration:
        print("No expiration")
        return None

    print("DAVID", expiration, session)
    test_id = "b1b1e981da9c962d0a901461fa74391e5bca6824405acb7a75232d04b043a14b"
    now = datetime.now().timestamp()
    if now < expiration and session.get("launcher_id") == test_id:
        return test_id
    #if now < expiration:
    #    return session.get("launcher_id")
