"""Pool public https endpoints where farmers interact with pool."""

import asyncio
import logging
import os
import time
import traceback
from typing import Dict, Callable, Optional, Tuple
from unittest import mock
import string
import urllib
import aiohttp
import yaml
from urllib.parse import urlparse

from blspy import AugSchemeMPL, G2Element
from aiohttp import web
from chia.protocols.pool_protocol import (
    PoolErrorCode,
    GetFarmerResponse,
    GetPoolInfoResponse,
    PostPartialRequest,
    PostFarmerRequest,
    PutFarmerRequest,
    PostPartialResponse,
    PostFarmerResponse,
    PutFarmerResponse,
    POOL_PROTOCOL_VERSION,
    AuthenticationPayload,
)
from chia.types.coin_record import CoinRecord
from chia.types.coin_spend import CoinSpend
from chia.pools.pool_wallet_info import PoolState
from blspy import AugSchemeMPL, G1Element
from chia.full_node.signage_point import SignagePoint
from chia.types.end_of_slot_bundle import EndOfSubSlotBundle
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.util.byte_types import hexstr_to_bytes
from chia.util.hash import std_hash
from chia.consensus.default_constants import DEFAULT_CONSTANTS
from chia.consensus.constants import ConsensusConstants
from chia.util.json_util import obj_to_response
from chia.util.ints import uint8, uint64, uint32
from chia.util.default_root import DEFAULT_ROOT_PATH
from chia.util.config import load_config
from chia.consensus.pot_iterations import calculate_iterations_quality
from chia.util.bech32m import decode_puzzle_hash
from chia.util.lru_cache import LRUCache

from . import node, util  # For mocking.
from .record import FarmerRecord, TestResultRecord
from .pool import Pool
from . import pool
from .node import Node
from .store.mysql_store import MysqlStore
from .util import (
    error_response, error_dict, RequestMetadata, wrap_http_handler,
    get_ssl_context, post_metadata_from_request, update_json_file, ExitSignal,
    ExitWatcher)
from .rate_limiter import too_soon, Limit
from .live_test_case import LiveTest, LiveStat, Level
from chia.pools.pool_puzzles import (
    get_delayed_puz_info_from_launcher_spend,
    launcher_id_to_p2_puzzle_hash,
)


class PoolServer(Pool):

    def __init__(self, blockchain_config: Dict, constants: ConsensusConstants):
        super(PoolServer, self).__init__(blockchain_config, constants)
        # We target these many partials for this number of seconds. We adjust after receiving this many partials.

        # This number should be held constant and be consistent for every pool in the network. DO NOT CHANGE
        self.iters_limit = constants.POOL_SUB_SLOT_ITERS // 64
        self.pending_point_partials: Optional[asyncio.Queue] = None

        # Only allow PUT /farmer per launcher_id every n seconds to prevent difficulty change attacks.
        self.farmer_update_blocked: set = set()
        self.farmer_update_cooldown_seconds: int = 600
        # The highest number of farmers we expect to hit our server.
        self.recent_proof_added: LRUCache = LRUCache(60000)

    async def start(self):
        await super().start()
        self.node = Node(self.blockchain_config, self.pool_config, self.constants, self.store, self.args)
        await self.node.start()
        if self.args.mode == 'sim':
            self.setup_mock()

        self.host = self.pool_config["server"]["server_host"]
        self.port = int(self.pool_config["server"]["server_port"])

        # Unused since we merged asia and euro to us.
        #self.region = self.pool_config["region"].rstrip(string.digits)  # Strip ending integer (e.g. us1).

        # We target these many partials for this number of seconds. We adjust after receiving this many partials.

        # We need to check for slow farmers. If farmers cannot submit proofs in time, they won't be able to win
        # any rewards either. This number can be tweaked to be more or less strict. More strict ensures everyone
        # gets high rewards, but it might cause some of the slower farmers to not be able to participate in the pool.
        self.partial_time_limit: int = self.pool_config["partial_time_limit"]

        self.default_difficulty: uint64 = uint64(self.pool_config["default_difficulty"])
        # TODO(pool): potentially tweak these numbers for security and performance
        self.min_difficulty = uint64(self.pool_config["min_difficulty"])  # 10 difficulty is about 1 proof a day per plot

        self.info_default_res = self.pool_config["pool_info"]["default_res"]
        self.info_name = self.pool_config["pool_info"]["name"]
        self.info_logo_url = self.pool_config["pool_info"]["logo_url"]
        self.info_description = self.pool_config["pool_info"]["description"]
        self.welcome_message = self.pool_config["welcome_message"]
        self.pool_fee = str(self.pool_config["pool_fee"])
        # The time in minutes for an authentication token to be valid. See "Farmer authentication" in SPECIFICATION.md
        self.authentication_token_timeout: uint8 = self.pool_config["authentication_token_timeout"]
        # This number should not be changed, since users will put this into their singletons
        self.relative_lock_height = uint32(self.pool_config["relative_lock_height"])

        # Using wallet 3844841818 for staging.
        # This is where the block rewards will get paid out to. The pool needs to support this
        # address forever, since the farmers will encode it into their singleton on the blockchain.
        self.default_target_puzzle_hash: bytes32 = bytes32(decode_puzzle_hash(self.pool_config["default_target_address"]))

        self.pending_point_partials = asyncio.Queue()
        self.add_task(self.put_pending_point_partials_loop)

        await self.test.passed()
        logging.info("Pool Server started with mode=%s", self.args.mode)

    def setup_mock(self):
        mock.patch.object(util, "check_authentication_token", return_value=None).start()

    async def put_pending_point_partials_loop(self):
        """
        Periodically contacts the full node to get the latest state of the blockchain.
        """
        exit_watcher = ExitWatcher(self.exit_event, loop_interval_secs=10)
        while not await exit_watcher.is_set():
            try:
                # The points are based on the difficulty at the time of partial submission, not at the time of
                # confirmation
                start_time = self.stat.start_time()
                partial_list = []
                qsize = self.pending_point_partials.qsize()
                for _ in range(qsize):
                    try:
                        partial_list.append(self.pending_point_partials.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                if partial_list:
                    await self.store.add_pending_point_partials(partial_list)
                    await self.stat.add("add_partial_loop", start_time, level=Level.HIGH, count=len(partial_list))
                    await self.test.passed()
            except Exception as e:
                error_msg = self.print_loop_error(e)
                await self.test.failed(error_msg)

    async def index(self, _) -> web.Response:
        """Root endpoint for pool server.

        Web load balancer ping this endpoint for health check.
        """
        if self.exit_event.is_set():
            return web.Response(status=500)
        elif not self.node.is_synced():
            logging.warning("%s node is not synched. Not serving.", self.hostname)
            return web.Response(status=500)
        return web.Response(text="Chia GGPool")

    @Limit(max_calls=500)
    async def get_pool_info(self, _) -> web.Response:
        """Allows clients to fetch information about a pool.

        returns a JSON response with the following data:
        ```json
        {
            "description": "The Chia official protocol pool.",
            "fee": 0.01,
            "logo_url": "https://ggpool.org/img/chia_logo.svg",
            "minimum_difficulty": 10,
            "name": "GGPool",
            "protocol_version": 1,
            "relative_lock_height": 100,
            "target_puzzle_hash": "0x344587cf06a39db471d2cc027504e8688a0a67cce961253500c956c73603fd58",
            "authentication_token_timeout": 5
        }
        ```
        """
        res: GetPoolInfoResponse = GetPoolInfoResponse(
            self.info_name,
            self.info_logo_url,
            uint64(self.min_difficulty),
            uint32(self.relative_lock_height),
            POOL_PROTOCOL_VERSION,
            self.pool_fee,
            self.info_description,
            self.default_target_puzzle_hash,
            self.authentication_token_timeout,
        )
        await self.test.passed()
        return obj_to_response(res)

    @Limit(max_calls=500)
    async def get_farmer(self, request_obj) -> web.Response:
        """Get the latest information for a farmer.

        Request parameter:
        ```
        - launcher_id
        - authentication_token
        - signature
        ```

        Successful response:
        ```json
        {
            "authentication_public_key": "0x970e181ae45435ae696508a78012dc80548c334cf29676ea6ade7049eb9d2b9579cc30cb44c3fd68d35a250cfbc69e29",
            "payout_instructions": "0xc2b08e41d766da4116e388357ed957d04ad754623a915f3fd65188a8746cf3e8",
            "current_difficulty": 10,
            "current_points": 10
        }
        ```
        """
        launcher_id: bytes32 = hexstr_to_bytes(request_obj.rel_url.query["launcher_id"])
        if too_soon('get_farmer/launcher_id', launcher_id, 1, 1):
          return error_response(PoolErrorCode.REQUEST_FAILED, f"Too many /get_farmer request.")

        authentication_token = uint64(request_obj.rel_url.query["authentication_token"])

        authentication_token_error: Optional[web.Response] = util.check_authentication_token(
            launcher_id, authentication_token, self.authentication_token_timeout
        )
        if authentication_token_error is not None:
            await self.test.failed("authentication_token_error")
            return authentication_token_error

        farmer_record: Optional[FarmerRecord] = await self.store.get_farmer_record(launcher_id)
        if farmer_record is None:
            await self.test.failed(f"Farmer with launcher_id {launcher_id.hex()} unknown.")
            return error_response(
                PoolErrorCode.FARMER_NOT_KNOWN, f"Farmer with launcher_id {launcher_id.hex()} unknown."
            )

        # Validate provided signature
        signature: G2Element = G2Element.from_bytes(hexstr_to_bytes(request_obj.rel_url.query["signature"]))
        message: bytes32 = std_hash(
            AuthenticationPayload("get_farmer", launcher_id, self.default_target_puzzle_hash, authentication_token)
        )
        if not AugSchemeMPL.verify(farmer_record.authentication_public_key, message, signature):
            await self.test.failed("Failed to verify signature.")
            return error_response(
                PoolErrorCode.INVALID_SIGNATURE,
                f"Failed to verify signature {signature} for launcher_id {launcher_id.hex()}.",
            )

        response: GetFarmerResponse = GetFarmerResponse(
            farmer_record.authentication_public_key,
            farmer_record.payout_instructions,
            farmer_record.difficulty,
            farmer_record.points,
        )
        await self.test.passed()
        return obj_to_response(response)

    @Limit(max_calls=500)
    async def post_farmer(self, request_obj) -> web.Response:
        """Register a farmer with the pool.

        This is required once before submitting the first partial.

        Request:
        ```json
        {
            "payload": {
                "launcher_id": "0xae4ef3b9bfe68949691281a015a9c16630fc8f66d48c19ca548fb80768791afa",
                "authentication_token": 27062279,
                "authentication_public_key": "0x970e181ae45435ae696508a78012dc80548c334cf29676ea6ade7049eb9d2b9579cc30cb44c3fd68d35a250cfbc69e29",
                "payout_instructions": "0xc2b08e41d766da4116e388357ed957d04ad754623a915f3fd65188a8746cf3e8",
                "suggested_difficulty": 10
            },
            "signature": "0xa078dc1462bbcdec7cd651c5c3d7584ac6c6a142e049c7790f3b0ee8768ed6326e3a639f949b2293469be561adfa1c57130f64334994f53c1bd12e59579e27127fbabadc5e8793a2ef194a5a22ac832e92dcb6ad9a0d33bd264726f6e8df6aad"
        }
        ```

        Successful response:
        ```json
        {"welcome_message" : "Welcome to the reference pool. Happy farming."}
        ```
        """
        post_farmer_request: PostFarmerRequest = PostFarmerRequest.from_json_dict(await request_obj.json())
        if too_soon('post_farmer/launcher_id', post_farmer_request.payload.launcher_id, 1, 1):
            return error_response(PoolErrorCode.REQUEST_FAILED, "Too many /post_farmer request.")
        # Uncomment for collecting farmer simulation data.
        #update_json_file("sample_post_farmer.json", await request_obj.json(), is_update=False)

        authentication_token_error = util.check_authentication_token(
            post_farmer_request.payload.launcher_id,
            post_farmer_request.payload.authentication_token,
            self.authentication_token_timeout,
        )
        if authentication_token_error is not None:
            await self.test.failed("authentication_token_error")
            return authentication_token_error

        post_farmer_response = await self.add_farmer(
            post_farmer_request, post_metadata_from_request(request_obj), request_obj)

        logging.debug(
            f"post_farmer response {post_farmer_response}, "
            f"launcher_id: {post_farmer_request.payload.launcher_id.hex()}",
        )
        await self.test.passed()
        return obj_to_response(post_farmer_response)

    @Limit(max_calls=500)
    async def put_farmer(self, request_obj) -> web.Response:
        """Allows farmers to update their information on the pool.

        Request:
        ```json
        {
            "payload": {
                "launcher_id": "0xae4ef3b9bfe68949691281a015a9c16630fc8f66d48c19ca548fb80768791afa",
                "authentication_token": 27062279,
                "authentication_public_key": "0x970e181ae45435ae696508a78012dc80548c334cf29676ea6ade7049eb9d2b9579cc30cb44c3fd68d35a250cfbc69e29",
                "payout_instructions": "0xc2b08e41d766da4116e388357ed957d04ad754623a915f3fd65188a8746cf3e8",
                "suggested_difficulty": 10
            },
            "signature": "0xa078dc1462bbcdec7cd651c5c3d7584ac6c6a142e049c7790f3b0ee8768ed6326e3a639f949b2293469be561adfa1c57130f64334994f53c1bd12e59579e27127fbabadc5e8793a2ef194a5a22ac832e92dcb6ad9a0d33bd264726f6e8df6aad"
        }

        Successful response:
        ```json
        {
          "authentication_public_key": true,
          "payout_instructions": true,
          "suggested_difficulty": true
        }
        ```
        """
        put_farmer_request: PutFarmerRequest = PutFarmerRequest.from_json_dict(await request_obj.json())
        if too_soon('put_farmer/launcher_id', put_farmer_request.payload.launcher_id, 1, 1):
          return error_response(PoolErrorCode.REQUEST_FAILED, f"Too many /put_farmer request.")

        authentication_token_error = util.check_authentication_token(
            put_farmer_request.payload.launcher_id,
            put_farmer_request.payload.authentication_token,
            self.authentication_token_timeout,
        )
        if authentication_token_error is not None:
            await self.test.failed("authentication_token_error")
            return authentication_token_error

        # Process the request.
        put_farmer_response = await self.update_farmer(put_farmer_request,
                                                       post_metadata_from_request(request_obj), request_obj)

        logging.debug(
            f"put_farmer response {put_farmer_response}, "
            f"launcher_id: {put_farmer_request.payload.launcher_id.hex()}",
        )
        await self.test.passed()
        return obj_to_response(put_farmer_response)

    @Limit(max_calls=500)
    async def post_partial(self, request_obj) -> web.Response:
        """This is a partial submission from the farmer to the pool operator.

        Request:
        ```json
        {
          "payload": {
            "launcher_id": "0xae4ef3b9bfe68949691281a015a9c16630fc8f66d48c19ca548fb80768791afa",
            "authentication_token": 27062279,
            "proof_of_space": {
              "challenge": "0xe0e55d45eef8d53a6b68220abeec8f14f57baaa80dbd7b37430e42f9ac6e2c0e",
              "pool_contract_puzzle_hash": "0x9e3e9b37b54cf6c7467e277b6e4ca9ab6bdea53cdc1d79c000dc95b6a3908a3b",
              "plot_public_key": "0xa7ad70989cc8f18e555e9b698d197cdfc32465e0b99fd6cf5fdbac8aa2da04b0704ba04d2d50d852402f9dd6eec47a4d",
              "size": 32,
              "proof": "0xb2cd6374c8db249ad3b638199dbb6eb9eaefe55042cef66c43cf1e31161f4a1280455d8b53c2823c747fd4f8823c44de3a52cc85332431630857c359935660c3403ae3a92728d003dd66ef5966317cd49894d265a3e4c43f0530a1192874ed327e6f35862a25dfb67c5d0d573d078b4b8ba9bfb1cce52fd17939ae9d7033d3aa09d6c449e392ba2472a1fecf992abcc51c3bf5d56a72fef9900e79b8dba88a5afc39e04993325a0cd6b67757355b836f"
            },
            "sp_hash": "0x4c52796ca4ff775fbcdac90140c12270d26a37724ad77988535d58b376332533",
            "end_of_sub_slot": false,
            "harvester_id": "0xb9d8de98ec5c026f1167b0b587715d7137f43b6d1d40b81d9aac6dc8355fde28"
          },
          "aggregate_signature": "0xa078dc1462bbcdec7cd651c5c3d7584ac6c6a142e049c7790f3b0ee8768ed6326e3a639f949b2293469be561adfa1c57130f64334994f53c1bd12e59579e27127fbabadc5e8793a2ef194a5a22ac832e92dcb6ad9a0d33bd264726f6e8df6aad"
        }
        ```

        Successful response:
        ```json
        {"new_difficulty": 10}
        ```
        """
        start_time = time.time()
        request = await request_obj.json()
        partial: PostPartialRequest = PostPartialRequest.from_json_dict(request)
        if too_soon('post_partial/launcher_id', partial.payload.launcher_id, 6, 8):
          return error_response(PoolErrorCode.REQUEST_FAILED, f"Too many /post_partial request.")

        authentication_token_error = util.check_authentication_token(
            partial.payload.launcher_id,
            partial.payload.authentication_token,
            self.authentication_token_timeout,
        )
        if authentication_token_error is not None:
            await self.test.failed("authentication_token_error")
            return authentication_token_error

        if self.recent_proof_added.get(partial.payload.proof_of_space.get_hash()):
            logging.warning("Double signage point submitted: %s", partial.payload)
            return error_response(
                PoolErrorCode.REQUEST_FAILED,
                f"Double signage point submitted for proof: {partial.payload.proof_of_space.get_hash()}",
            )

        farmer_record: Optional[FarmerRecord] = await self.store.get_farmer_record(
            partial.payload.launcher_id)
        if farmer_record is None:
            await self.test.failed(f"Farmer with launcher_id {partial.payload.launcher_id.hex()} not known.")
            return error_response(
                PoolErrorCode.FARMER_NOT_KNOWN,
                f"Farmer with launcher_id {partial.payload.launcher_id.hex()} not known.",
            )

        post_partial_response = await self.process_partial(partial, farmer_record, uint64(int(start_time)))

        logging.debug(
            f"post_partial response {post_partial_response}, time: {time.time() - start_time} "
            f"launcher_id: {request['payload']['launcher_id']}"
        )
        await self.test.passed()
        return obj_to_response(post_partial_response)

    @Limit(max_calls=500)
    async def login(self, request_obj) -> web.Response:
        """Redirect farmer to frontend server to private farmer page."""
        raise web.HTTPFound(
            "https://ggpool.org/api/redirect_login?" + urllib.parse.urlencode(request_obj.rel_url.query))

    async def add_farmer(self, request: PostFarmerRequest, metadata: RequestMetadata, request_obj) -> Dict:
        farmer_record: Optional[FarmerRecord] = await self.store.get_farmer_record(request.payload.launcher_id)
        if farmer_record is not None:
            error_msg = f"Farmer with launcher_id {request.payload.launcher_id} already known."
            await self.test.failed(error_msg)
            return error_dict(PoolErrorCode.FARMER_ALREADY_KNOWN, error_msg)

        start_time = self.stat.start_time()
        rpc = self.node.get_client()
        singleton_state_tuple: Optional[
            Tuple[CoinSpend, PoolState, bool]
        ] = await rpc.get_and_validate_singleton_state(request.payload.launcher_id)
        await self.stat.add('add_farmer.get_and_validate_singleton_state', start_time)

        if singleton_state_tuple is None:
            await self.test.failed(f"Invalid singleton {request.payload.launcher_id}")
            return error_dict(PoolErrorCode.INVALID_SINGLETON, f"Invalid singleton {request.payload.launcher_id}")

        last_spend, last_state, is_member = singleton_state_tuple
        if is_member is None:
            await self.test.failed(f"Singleton is not assigned to this pool.")
            return error_dict(PoolErrorCode.INVALID_SINGLETON, f"Singleton is not assigned to this pool.")

        if (
            request.payload.suggested_difficulty is None
            or request.payload.suggested_difficulty < self.min_difficulty
        ):
            difficulty: uint64 = self.default_difficulty
        else:
            difficulty = request.payload.suggested_difficulty

        if len(hexstr_to_bytes(request.payload.payout_instructions)) != 32:
            await self.test.failed(f"Payout instructions must be an xch address for this pool.")
            return error_dict(
                PoolErrorCode.INVALID_PAYOUT_INSTRUCTIONS,
                f"Payout instructions must be an xch address for this pool.",
            )

        if not AugSchemeMPL.verify(last_state.owner_pubkey, request.payload.get_hash(), request.signature):
            await self.test.failed(f"Invalid signature.")
            return error_dict(PoolErrorCode.INVALID_SIGNATURE, f"Invalid signature.")

        start_time = self.stat.start_time()
        launcher_coin: Optional[CoinRecord] = await rpc.get_coin_record_by_name(
            request.payload.launcher_id)
        await self.stat.add('add_farmer.get_coin_record_by_name', start_time)

        if launcher_coin is None or not launcher_coin.spent:
          await self.test.failed(f"launcher_coin is None or launcher_coin.spent")
          return error_dict(PoolErrorCode.REQUEST_FAILED, f"Server internal error.")

        start_time = self.stat.start_time()
        launcher_solution: Optional[CoinSpend] = await rpc.get_coin_spend(launcher_coin)
        await self.stat.add('add_farmer.get_coin_spend', start_time)
        delay_time, delay_puzzle_hash = get_delayed_puz_info_from_launcher_spend(launcher_solution)

        if delay_time < 3600:
            await self.test.failed(f"Delay time too short, must be at least 1 hour.")
            return error_dict(PoolErrorCode.DELAY_TIME_TOO_SHORT, f"Delay time too short, must be at least 1 hour.")

        p2_singleton_puzzle_hash = launcher_id_to_p2_puzzle_hash(
            request.payload.launcher_id, delay_time, delay_puzzle_hash
        )

        farmer_record = FarmerRecord(
            request.payload.launcher_id,
            p2_singleton_puzzle_hash,
            delay_time,
            delay_puzzle_hash,
            request.payload.authentication_public_key,
            last_spend,
            last_state,
            uint64(0),
            difficulty,
            request.payload.payout_instructions,
            True,
            0,
            "0",
            self.get_request_region(request_obj)
        )
        await self.store.add_farmer_record(farmer_record)
        return PostFarmerResponse(self.welcome_message).to_json_dict()

    def get_request_region(self, request):
        try:
            domain = urlparse(str(request.url)).netloc
            region = domain.split('.')[0]
            assert region in ('asia1', 'us1', 'euro1', 'staging')
            region_map = {
                "asia1": "asia",
                "us1": "us",
                "euro1": "eu",
                "staging": "us"
            }
            return region_map[region]
        except Exception as e:
            logging.error(f"Fail to fetch request region: {e}")
            return "us"

    async def update_farmer(self, request: PutFarmerRequest, metadata: RequestMetadata, request_obj) -> Dict:
        launcher_id = request.payload.launcher_id
        # First check if this launcher_id is currently blocked for farmer updates, if so there is no reason to validate
        # all the stuff below
        farmer_record: Optional[FarmerRecord] = await self.store.get_farmer_record(launcher_id)

        if farmer_record is None:
            error_msg = f"Farmer with launcher_id {launcher_id} not known."
            await self.test.failed("test_update_farmer", error_msg)
            return error_dict(PoolErrorCode.FARMER_NOT_KNOWN, error_msg)

        start_time = self.stat.start_time()
        rpc = self.node.get_client()
        singleton_state_tuple: Optional[
            Tuple[CoinSpend, PoolState, bool]
        ] = await rpc.get_and_validate_singleton_state(launcher_id)
        await self.stat.add('update_farmer.get_and_validate_singleton_state', start_time)

        if singleton_state_tuple is None:
            error_msg = f"Invalid singleton {request.payload.launcher_id}"
            await self.test.failed(error_msg)
            return error_dict(PoolErrorCode.INVALID_SINGLETON, error_msg)

        last_spend, last_state, is_member = singleton_state_tuple
        if is_member is None:
            error_msg = f"Singleton is not assigned to this pool."
            await self.test.failed(error_msg)
            return error_dict(PoolErrorCode.INVALID_SINGLETON, error_msg)

        if not AugSchemeMPL.verify(last_state.owner_pubkey, request.payload.get_hash(), request.signature):
            error_msg = f"Invalid signature."
            await self.test.failed(error_msg)
            return error_dict(PoolErrorCode.INVALID_SIGNATURE, error_msg)

        farmer_dict = farmer_record.to_json_dict()
        response_dict = {}
        if request.payload.authentication_public_key is not None:
            is_new_value = farmer_record.authentication_public_key != request.payload.authentication_public_key
            response_dict["authentication_public_key"] = is_new_value
            if is_new_value:
                farmer_dict["authentication_public_key"] = request.payload.authentication_public_key
                if launcher_id in self.farmer_update_blocked:
                    logging.warning("Cannot update farmer authentication_public_key yet: %s", launcher_id)
                    return error_dict(PoolErrorCode.REQUEST_FAILED, f"Cannot update farmer yet.")

        if request.payload.payout_instructions is not None:
            is_new_value = (
                farmer_record.payout_instructions != request.payload.payout_instructions
                and request.payload.payout_instructions is not None
                and len(hexstr_to_bytes(request.payload.payout_instructions)) == 32
            )
            response_dict["payout_instructions"] = is_new_value
            if is_new_value:
                farmer_dict["payout_instructions"] = request.payload.payout_instructions

        if request.payload.suggested_difficulty is not None:
            is_new_value = (
                farmer_record.difficulty != request.payload.suggested_difficulty
                and request.payload.suggested_difficulty is not None
                and request.payload.suggested_difficulty >= self.min_difficulty
            )
            response_dict["suggested_difficulty"] = is_new_value
            if is_new_value:
                if launcher_id in self.farmer_update_blocked:
                    farmer_dict["difficulty"] = farmer_record.difficulty
                    logging.warning("Cannot update farmer difficulty yet: %s", launcher_id)
                else:
                    farmer_dict["difficulty"] = request.payload.suggested_difficulty

        farmer_dict["region"] = self.get_request_region(request_obj)

        if launcher_id in self.farmer_update_blocked:
            return response_dict

        async def update_farmer_later():
            await asyncio.sleep(self.farmer_update_cooldown_seconds)
            await self.store.update_farmer_sub_record(FarmerRecord.from_json_dict(farmer_dict))
            self.farmer_update_blocked.remove(launcher_id)
            logging.debug(f"Updated farmer: {response_dict}")

        self.farmer_update_blocked.add(launcher_id)
        asyncio.create_task(update_farmer_later())

        # TODO Fix chia-blockchain's Streamable implementation to support Optional in `from_json_dict`, then use
        # PutFarmerResponse here and in the trace up.
        await self.test.passed()
        return response_dict

    async def process_partial(
        self,
        partial: PostPartialRequest,
        farmer_record: FarmerRecord,
        time_received_partial: uint64,
    ) -> Dict:
        # Validate signatures
        message: bytes32 = partial.payload.get_hash()
        pk1: G1Element = partial.payload.proof_of_space.plot_public_key
        pk2: G1Element = farmer_record.authentication_public_key
        valid_sig = AugSchemeMPL.aggregate_verify([pk1, pk2], [message, message], partial.aggregate_signature)
        if not valid_sig:
            error_msg = f"The aggregate signature is invalid {partial.aggregate_signature}."
            await self.test.failed(error_msg)
            logging.debug(error_msg)
            return error_dict(PoolErrorCode.INVALID_SIGNATURE, error_msg)

        if partial.payload.proof_of_space.pool_contract_puzzle_hash != farmer_record.p2_singleton_puzzle_hash:
            error_msg = f"Invalid pool contract puzzle hash {partial.payload.proof_of_space.pool_contract_puzzle_hash}."
            await self.test.failed(error_msg)
            logging.debug(error_msg)
            return error_dict(PoolErrorCode.INVALID_P2_SINGLETON_PUZZLE_HASH, error_msg)

        start_time = self.stat.start_time()
        with self.node.rpc_pool as rpc:
            response = await rpc.get_recent_signage_point_or_eos(
                partial.payload.sp_hash, partial.payload.end_of_sub_slot)

        # Uncomment this to collect partial request data.
        #self.collect_test_partial(response, partial)

        await self.stat.add('process_partial.get_recent_signage_point_or_eos', start_time)
        if response is None or response["reverted"]:
            error_msg = f"Did not find signage point or EOS {partial.payload.sp_hash}, {response}"
            await self.test.failed(error_msg)
            logging.debug(error_msg)
            return error_dict(PoolErrorCode.NOT_FOUND, error_msg)
        node_time_received_sp = response["time_received"]

        signage_point: Optional[SignagePoint] = response.get("signage_point", None)
        end_of_sub_slot: Optional[EndOfSubSlotBundle] = response.get("eos", None)

        if time_received_partial - node_time_received_sp > self.partial_time_limit:
            await self.test.failed("PoolErrorCode.TOO_LATE")
            logging.debug("PoolErrorCode.TOO_LATE")
            return error_dict(
                PoolErrorCode.TOO_LATE,
                f"Received partial in {time_received_partial - node_time_received_sp}. "
                f"Make sure your proof of space lookups are fast, and network connectivity is good."
                f"Response must happen in less than {self.partial_time_limit} seconds. NAS or network "
                f"farming can be an issue.",
            )

        # Validate the proof
        if signage_point is not None:
            challenge_hash: bytes32 = signage_point.cc_vdf.challenge
        else:
            challenge_hash = end_of_sub_slot.challenge_chain.get_hash()

        quality_string: Optional[bytes32] = partial.payload.proof_of_space.verify_and_get_quality_string(
            self.constants, challenge_hash, partial.payload.sp_hash
        )
        if quality_string is None:
            error_msg = f"Invalid proof of space {partial.payload.sp_hash}."
            await self.test.failed(error_msg)
            logging.debug(error_msg)
            return error_dict(PoolErrorCode.INVALID_PROOF, error_msg)

        current_difficulty = farmer_record.difficulty
        required_iters: uint64 = calculate_iterations_quality(
            self.constants.DIFFICULTY_CONSTANT_FACTOR,
            quality_string,
            partial.payload.proof_of_space.size,
            current_difficulty,
            partial.payload.sp_hash,
        )

        if required_iters >= self.iters_limit:
            error_msg = (f"Proof of space has required iters {required_iters}, "
                         f"too high for difficulty {current_difficulty}. "
                         f"Harvester ID: {partial.payload.harvester_id.hex()}.")
            logging.warning(error_msg)
            return error_dict(PoolErrorCode.PROOF_NOT_GOOD_ENOUGH, error_msg)

        self.recent_proof_added.put(partial.payload.proof_of_space.get_hash(), uint64(1))

        # Uncomment to debug difficulty settings.
        #if farmer_record.launcher_id.hex() == "34a2f95b3d3ee7290cf278caed663f28bf792ec44e0d6f80a873ea28b7ae8c07":
        #    current_difficulty += uint64(current_difficulty * .3)

        await self.pending_point_partials.put((partial, current_difficulty))
        await self.test.passed()
        return PostPartialResponse(farmer_record.difficulty).to_json_dict()

    def collect_test_partial(self, response, partial):
        test_partials = {
            "cc_vdf_challenge": response.get("signage_point").cc_vdf.challenge.hex(),
            "available": "",
            "partial": partial.to_json_dict()
        }
        update_json_file("test_partials.json", test_partials, is_update=False)


async def start_pool_server():
    blockchain_config = load_config(DEFAULT_ROOT_PATH, "config.yaml")
    overrides = blockchain_config["network_overrides"]["constants"][blockchain_config["selected_network"]]
    constants: ConsensusConstants = DEFAULT_CONSTANTS.replace_str_to_bytes(**overrides)
    pool_server = PoolServer(blockchain_config, constants)
    await pool_server.start()

    app = web.Application()
    app.add_routes(
        [
            web.get("/", wrap_http_handler(pool_server.index, True)),
            web.get("/pool_info", wrap_http_handler(pool_server.get_pool_info, True)),
            web.get("/farmer", wrap_http_handler(pool_server.get_farmer, True)),
            web.post("/farmer", wrap_http_handler(pool_server.post_farmer, True)),
            web.put("/farmer", wrap_http_handler(pool_server.put_farmer, True)),
            web.post("/partial", wrap_http_handler(pool_server.post_partial, True)),
            web.get("/login", wrap_http_handler(pool_server.login, True)),
        ]
    )
    web_runner = aiohttp.web.AppRunner(app, access_log=None)
    await web_runner.setup()
    ssl_context = None
    ssl_context = get_ssl_context(pool_server.pool_config)
    site = aiohttp.web.TCPSite(
        web_runner,
        host=pool_server.host,
        port=pool_server.port,
        ssl_context=ssl_context,
    )
    await site.start()
    await pool_server.test.passed()

    exit_signal = ExitSignal()
    while not exit_signal.is_set():
        await asyncio.sleep(2)
        await pool_server.update_task_state()

    # Give time for AWS load balancer to shift load.
    if pool_server.args.mode == "prod":
        logging.info("Sleeping for 90 seconds before quitting...")
        await asyncio.sleep(90)
    await pool_server.stop()
    await web_runner.cleanup()


def main():
    asyncio.run(start_pool_server())


if __name__ == "__main__":
    main()
