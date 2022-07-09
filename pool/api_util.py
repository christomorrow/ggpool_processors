from dataclasses import dataclass
from datetime import datetime
from enum import Enum
import gzip
import ssl
from typing import Optional, Any, List
import logging
import traceback
import re
from http import HTTPStatus

from aiohttp import web
from aiohttp.web import middleware, HTTPRedirection
from aiohttp_session import get_session
from dataclasses_json import dataclass_json

from .util import validate_payout_instruction


class InputValidator:
    name = ''

    def __init__(self):
        self.value = None

    @classmethod
    def validate(cls, value):
        instance = cls()
        instance.value = value
        instance._validate()

    def _validate(self):
        raise NotImplementedError("Must be implemented by child class.")

    def str_length(self, min: int, max: int):
        if min == max:
            assert len(self.value) == min, f"{self.name} must be {min} characters"
        assert len(self.value) >= min, f"{self.name} must be {min} characters or more"
        assert len(self.value) <= max, f"{self.name} must be {max} characters or less"

    def str_not_empty(self):
        assert self.value is not None, "{self.name} must not be empty."
        if type(self.value) == "str":
            assert len(self.value) > 0, "{self.name} must not be empty."

    def num_in_range(self, min: int, max: int):
        assert self.value >= min, f"{self.name} must be greater than {min}"
        assert self.value <= max, f"{self.name} must be less than {max}"

    def char_blacklist(self, chars: List):
        for c in chars:
            assert c not in self.value, f"{c} is not allowed in {self.name}"

    def alphanumeric_underscore(self):
        assert re.search(r"^[A-Za-z0-9_]+$", self.value), f"Only alphanumeric and underscore are allowed in {self.name}"

    def only_ascii(self):
        return all(ord(c) < 128 for c in self.value), f"Invalid characters in {self.name}."

    def no_whitespace_chars(self):
        assert not self.value.isspace(), f"Cannot contain whitespaces in {self.name}."
        assert self.value.isprintable(), f"Invalid characters in {self.name}."


class UsernameValidator(InputValidator):
    name = "Username"
    def _validate(self):
        self.str_not_empty()
        self.str_length(8, 64)
        self.alphanumeric_underscore()


class PasswordValidator(InputValidator):
    name = "Password"
    def _validate(self):
        self.str_not_empty()
        self.str_length(8, 256)


class HarvesterAliasValidator(InputValidator):
    name = "Harvester alias"
    def _validate(self):
        if not self.value:
            return
        self.str_length(1, 32)
        self.no_whitespace_chars()

        assert self.value.lower() != 'z', "Invalid alias."
        if len(self.value) == 1:
          self.only_ascii()


class LauncherAliasValidator(InputValidator):
    name = "Launcher alias"
    def _validate(self):
        if not self.value:
            return
        self.str_length(1, 64)
        self.no_whitespace_chars()
        # More relax with launcher alias so people can express themselves.
        #self.only_ascii()

        assert self.value.lower() != 'z', "Invalid alias."
        if len(self.value) == 1:
          self.only_ascii()


class DiscordUsernameValidator(InputValidator):
    name = "Discord username"
    def _validate(self):
        # Empty value meaning user wants to unlink from discord name.
        if not self.value:
            return
        self.str_length(4, 64)
        parts = self.value.split("#")
        assert re.search(r"^.{3,32}#[0-9]{4}$", self.value), "Invalid Discord username. Expected format: name#1234"


class PayoutAddressValidator(InputValidator):
    name = "Payout address"
    def _validate(self):
        # Empty value meaning user wants to go back to default address.
        if not self.value:
            return

        if not validate_payout_instruction(self.value):
            raise AssertionError("Invalid payout address.")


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


async def get_authorized_launcher_id(request: web.Request) -> Optional[str]:
    session = await get_session(request)
    expiration = session.get("expiration")

    # If the "expiration" key is not there then this request is not authenticated.
    # We always set the key in our login APIs. If our `session_middleware` invalidates
    # this session, the key will no longer be there.
    if not expiration:
        return None
    now = datetime.now().timestamp()
    if now < expiration:
        return session.get("launcher_id")


@middleware
async def session_middleware(request, handler):
    session = await get_session(request)
    expiration = session.get("expiration")

    if expiration:
        now = datetime.now().timestamp()
        if now > expiration:
            session.invalidate()

    return await handler(request)


@middleware
async def error_handler_middleware(request, handler):
    try:
        resp = await handler(request)
        if resp is None:
            resp = {}
    except HTTPRedirection as e:
        raise e
    except AssertionError as e:
        resp = web.Response(status=HTTPStatus.BAD_REQUEST, text=f"{e}")
    except Exception as e:
        tb = traceback.format_exc()
        logging.error(f"API: {request.url}. Error while handling message: {tb}")
        # Don't send internal error message.
        #if len(e.args) > 0:
        #    resp = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e.args[0]}")
        #else:
        #    resp = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e}")
        resp = web.Response(status=HTTPStatus.INTERNAL_SERVER_ERROR, text="Request failed.")
    return resp
