"""Middlewares used to process a request before/after handing it off to the handler."""

from datetime import datetime
import logging
import traceback

from aiohttp.web import middleware, HTTPRedirection
from aiohttp_session import get_session

from .api_util import add_cors_header, error_response, ResponseErrorCode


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
    except Exception as e:
        tb = traceback.format_exc()
        logging.error(f"API: {request.url}. Error while handling message: {tb}")
        # TODO: Don't send internal error message.
        if len(e.args) > 0:
            resp = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e.args[0]}")
        else:
            resp = error_response(ResponseErrorCode.SERVER_EXCEPTION, f"{e}")

    return resp


@middleware
async def cors_middleware(request, handler):
    resp = await handler(request)
    add_cors_header(resp)

    return resp
