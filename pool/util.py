import ssl
import aiohttp
import traceback
import logging
import time
import os
import pprint
import collections.abc
import json
import threading
import asyncio
import contextlib
import signal
import datetime
import sys
import math

from dataclasses import dataclass
from typing import Dict, Mapping, Callable, Optional

from chia.util.json_util import obj_to_response
from aiohttp import web
from chia.protocols.pool_protocol import (
    PoolErrorCode,
    ErrorResponse,
    validate_authentication_token,
)
from .tools import loki_logger
from chia.util.ints import uint8, uint64, uint32, uint16
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.byte_types import hexstr_to_bytes
from chia.util.bech32m import decode_puzzle_hash


def error_response(code: PoolErrorCode, message: str):
    error: ErrorResponse = ErrorResponse(uint16(code.value), message)
    return obj_to_response(error)


def error_dict(code: PoolErrorCode, message: str):
    error: ErrorResponse = ErrorResponse(uint16(code.value), message)
    return error.to_json_dict()

def add_cors_header(response: web.Response) -> web.Response:
    response.headers["Access-Control-Allow-Origin"] = "*"
    return response


def post_metadata_from_request(request_obj):
    return RequestMetadata(
        url=str(request_obj.url),
        scheme=request_obj.scheme,
        headers=request_obj.headers,
        cookies=dict(request_obj.cookies),
        query=dict(request_obj.query),
        remote=request_obj.remote,
    )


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
                res_object = error_response(PoolErrorCode.SERVER_EXCEPTION, f"{e.args[0]}")
            else:
                res_object = error_response(PoolErrorCode.SERVER_EXCEPTION, f"{e}")
        if allow_cors:
            return add_cors_header(res_object)
        else:
            return res_object
    return inner


def check_authentication_token(launcher_id: bytes32, token: uint64, timeout: uint8) -> Optional[web.Response]:
    if not validate_authentication_token(token, timeout):
        return error_response(
            PoolErrorCode.INVALID_AUTHENTICATION_TOKEN,
            f"authentication_token {token} invalid for farmer {launcher_id.hex()}.",
        )
    return None


def get_ssl_context(config):
    if config["server_use_ssl"] is False:
        return None
    ssl_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ssl_context.load_cert_chain(config["server"]["server_ssl_crt"], config["server"]["server_ssl_key"])
    return ssl_context


def make_dirs(path):
  try:
    os.makedirs(path)
  except OSError:
    if not os.path.isdir(path):
      raise


def update_json_file(filename, obj, is_update):
    """Append object to JSON list."""
    base_dir = os.path.dirname(os.path.realpath(__file__))
    base_dir = os.path.join(base_dir, 'out')
    file_path = os.path.join(base_dir, filename)
    make_dirs(base_dir)
    try:
        with open(file_path) as fp:
                data = json.load(fp)
    except Exception:
        data = {} if is_update else []
    if is_update:
        data.update(obj)
    else:
        data.append(obj)
    with open(file_path, "w+") as fp:
        json.dump(data, fp, ensure_ascii=False, indent=4, sort_keys=True)


def dump_to_file(filename, obj):
    base_dir = os.path.dirname(os.path.realpath(__file__))
    base_dir = os.path.join(base_dir, 'out')
    file_path = os.path.join(base_dir, filename)
    make_dirs(base_dir)
    with open(file_path, "a+") as fp:
        fp.write(filename + "\n\n" + ("-" * 100) + "\n\n")
        pprint.pprint(obj, fp)


def deep_update(d, u):
    for k, v in u.items():
        if isinstance(v, collections.abc.Mapping):
            d[k] = deep_update(d.get(k, {}), v)
        else:
            d[k] = v
    return d


def _byteify(data, ignore_dicts = False):
    if isinstance(data, str):
        return data
    # if this is a list of values, return list of byteified values
    if isinstance(data, list):
        return [ _byteify(item, ignore_dicts=True) for item in data ]
    # if this is a dictionary, return dictionary of byteified keys and values
    # but only if we haven't already byteified it
    if isinstance(data, dict) and not ignore_dicts:
        return {
            _byteify(key, ignore_dicts=True): _byteify(value, ignore_dicts=True)
            for key, value in data.items() # changed to .items() for python 2.7/3
        }
    # python 3 compatible duck-typing
    # if this is a unicode string, return its string representation
    if str(type(data)) == "<type 'unicode'>":
        return data.encode('utf-8')
    # if it's anything else, return it in its original form
    return data


def read_file(file_path, mode='r'):
  """Returns the file content, None if read fail."""
  try:
    with open(file_path, mode) as fd:
      return fd.read().encode("utf-8").decode("utf-8")
  except IOError:
    return None


def read_json_file(file_path):
  data = read_file(file_path)
  if not data:
   return None
  return _byteify(json.loads(data, object_hook=_byteify))


@dataclass
class RequestMetadata:
    """
    HTTP-related metadata passed with HTTP requests
    """
    url: str  # Original request url, as used by the client.
    scheme: str  # For example https.
    headers: Mapping[str, str]  # Header names are all lower case.
    cookies: Dict[str, str]
    query: Dict[str, str]  # Query params passed in the url. These are not used by chia clients at
    # the moment, but allow for a lot of adjustments and thanks to including them now they can be
    # used without introducing breaking changes.
    remote: str  # Address of the client making the request.

    def __post_init__(self):
        self.headers = {k.lower(): v for k, v in self.headers.items()}


class BaseThread(object):
  """Thread that can be stopped and restarted."""

  def __init__(self, name=None, daemon=True):
    self.name = name
    self.daemon = daemon
    self.stopped = threading.Event()
    self._thread = None
    self.exception = None
    self.silent_error = False

  def run(self):
    raise NotImplementedError('Should be implemented by sub-classes.')

  def _RunWrapper(self):
    try:
      self.run()
    except Exception as e:
      traceback.print_exc()
      if not self.silent_error:
        self.exception = e
      raise e

  def stop(self):
    self.stopped.set()

  def stopped(self):
    return self.stopped.isSet()

  def is_alive(self):
    return self._thread and self._thread.is_alive()

  def start(self):
    if self.is_alive():
      return
    self.stopped.clear()
    self._thread = threading.Thread(name=self.name, target=self._RunWrapper)
    self._thread.daemon = self.daemon
    self._thread.start()

  def join(self, timeout=None):
    if self.exception:
      raise self.exception
    if not self.is_alive():
      return
    while True:
      try:
        self._thread.join(100)
        if not self._thread.is_alive():
          break
      except KeyboardInterrupt:
        sys.exit(0)

  def wait(self, timeout_seconds):
    self.stopped.wait(timeout_seconds)


class StopWatch:
    """Class to helping with timing."""

    def __init__(self, secs=None, mins=None, first_run=False, initial_backoff=None):
        """Initializes slave.

        Args:
          secs: Stop timer in seconds.
          mins: Stop timer in minutes.
          first_run: True to do initial run without checking time.
          initial_backoff: The initial backoff time in seconds. If set, an
              exponential backoff function will used for expired time up to
              |stop_time|.
        """
        assert secs or mins
        self._start_time = time.time()
        self._stop_time_secs = secs if secs else mins * 60
        self._first_run = first_run
        self._initial_backoff = initial_backoff
        self._try_count = 0

    def expired(self):
        """Checks whether time has expired and reset timer."""
        if self._first_run:
            self._first_run = False
            return True
        if self._initial_backoff is not None:
            stop_time = self._initial_backoff + math.pow(2, self._try_count)
        else:
            stop_time = self._stop_time_secs
        if self._start_time + stop_time < time.time():
            if stop_time > self._stop_time_secs:
                self._initial_backoff = None
            else:
                self._try_count += 1
            self.reset()
            return True
        return False

    def reset(self):
        """Resets timer."""
        self._start_time = time.time()

    def time_left(self):
        """Returns the time left (seconds) before timer expires."""
        start_time = self._start_time or time.time()
        return self._stop_time_secs - (time.time() - start_time)

    def time_elapsed(self):
        return time.time() - self._start_time


class ExitSignal:

    _exit_set = False

    def __init__(self):
        signal.signal(signal.SIGINT, self._exit_gracefully)
        signal.signal(signal.SIGTERM, self._exit_gracefully)

    def is_set(self):
        return self._exit_set

    def _exit_gracefully(self, *args):
        self._exit_set = True
        loki_logger.stop_logger()


class ExitWatcher:

    def __init__(self, exit_event: asyncio.Event, loop_interval_secs: int, first_run=True):
        self.exit_event = exit_event
        self.stop_watch = StopWatch(secs=loop_interval_secs, first_run=first_run)

    async def is_set(self, exit_check_secs=3):
        """Returns False if exit event is set, True otherwise."""
        while not self.stop_watch.expired():
            await asyncio.sleep(exit_check_secs)
            if self.exit_event.is_set():
                return True
        return self.exit_event.is_set()


async def run_command(command, env=None, cwd=None, background=False, wait=True):
    """Run command in subprocess."""
    # Create subprocess
    process = await asyncio.create_subprocess_shell(
        command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        env=env, start_new_session=background, cwd=cwd
    )
    logging.debug("Executing command: %s, pid=%s" % (command, process.pid))
    # Wait for the subprocess to finish
    if wait:
      stdout, stderr = await process.communicate()
      if process.returncode == 0:
          logging.debug(
              "Done: %s, pid=%s, result: %s"
              % (command, process.pid, stdout.decode().strip()))
      else:
          logging.debug(
              "Failed: %s, pid=%s, result: %s"
              % (command, process.pid, stderr.decode().strip()))
      result = stdout.decode().strip()
      return result
    return None


async def is_process_running(proc):
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(proc.wait(), 1e-6)
    return proc.returncode is None


def make_dirs(path):
  try:
    os.makedirs(path)
  except OSError:
    if not os.path.isdir(path):
      raise


def maybe_to_number(value: str):
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        pass
    return value


def create_task(task: Callable):
    task = asyncio.create_task(task(), name=task.__name__)
    task.add_done_callback(_log_task_exception)
    return task


def _log_task_exception(task: asyncio.Task) -> None:
    """Handle child task exceptions.

    Child tasks raise silent exception if we don't have a done_callback attached.
    """
    try:
        task.result()
    except asyncio.CancelledError:
        pass  # Task cancellation should not be logged as an error.
    except Exception:  # pylint: disable=broad-except
        error_stack = traceback.format_exc()
        logging.exception('Exception raised by task = %r', task)


def datetime_format(value):
    """Timezone aware datetime format."""
    try:
      if isinstance(value, datetime.datetime):
          return value.replace(tzinfo=datetime.timezone.utc)
      return datetime.datetime.strptime(
          value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=datetime.timezone.utc)
    except (ValueError, TypeError):
        return None


def datetime_format_iso(value):
    try:
        return datetime_format(value).isoformat()
    except (ValueError, TypeError):
        return None


def datetime_utcnow_iso() -> str:
    return datetime_utcnow().isoformat()


def datetime_utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)


def validate_payout_instruction(payout_instruction: str) -> Optional[str]:
    """
    Returns the puzzle hash as a hex string from the payout instructions (puzzle hash hex or bech32m
    address) if it's encoded correctly, otherwise returns None.
    """
    try:
        if len(decode_puzzle_hash(payout_instruction)) == 32:
            return decode_puzzle_hash(payout_instruction).hex()
    except ValueError:
        # Not a Chia address
        pass
    try:
        if len(hexstr_to_bytes(payout_instruction)) == 32:
            return payout_instruction
    except ValueError:
        # Not a puzzle hash
        pass
    return None
