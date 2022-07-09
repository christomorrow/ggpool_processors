"""Class interfaces for data pulled from database."""

from dataclasses import dataclass
from collections import OrderedDict

from blspy import G1Element
from chia.pools.pool_wallet_info import PoolState
from chia.types.blockchain_format.sized_bytes import bytes32
from chia.types.coin_spend import CoinSpend
from chia.util.ints import uint64, uint32
from chia.util.streamable import streamable, Streamable


@streamable
@dataclass(frozen=True)
class FarmerRecord(Streamable):
    launcher_id: bytes32  # This uniquely identifies the singleton on the blockchain (ID for this farmer)
    p2_singleton_puzzle_hash: bytes32  # Derived from the launcher id, delay_time and delay_puzzle_hash
    delay_time: uint64  # Backup time after which farmer can claim rewards directly, if pool unresponsive
    delay_puzzle_hash: bytes32  # Backup puzzlehash to claim rewards
    authentication_public_key: G1Element  # This is the latest public key of the farmer (signs all partials)
    singleton_tip: CoinSpend  # Last coin spend that is buried in the blockchain, for this singleton
    singleton_tip_state: PoolState  # Current state of the singleton
    points: uint64  # Total points accumulated since last rest (or payout)
    difficulty: uint64  # Current difficulty for this farmer
    payout_instructions: str  # This is where the pool will pay out rewards to the farmer
    is_pool_member: bool  # If the farmer leaves the pool, this gets set to False
    xch: uint64
    discount: str
    region: str


@streamable
@dataclass(frozen=True)
class FarmerLoginRecord(Streamable):
    authentication_public_key: G1Element  # This is the latest public key of the farmer (signs all partials)


@streamable
@dataclass(frozen=True)
class PendingPartialRecord(Streamable):
    id: uint64
    launcher_id: bytes32  # This uniquely identifies the singleton on the blockchain (ID for this farmer)
    sp_hash: bytes32  # Derived from the launcher id, delay_time and delay_puzzle_hash
    pool_contract_puzzle_hash: bytes32  # Backup puzzlehash to claim rewards
    proof_of_space_hash: bytes32  # This is the latest public key of the farmer (signs all partials)
    end_of_sub_slot: bool  # If the farmer leaves the pool, this gets set to False
    points_received: uint64
    harvester_id: bytes32


@streamable
@dataclass(frozen=True)
class CollectedCoinRecord(Streamable):
    coin_hash: bytes32  # This uniquely identifies the singleton on the blockchain (ID for this farmer)
    amount: uint64
    confirmed_block: uint64
    timestamp: str


@streamable
@dataclass(frozen=True)
class FarmerXchRecord(Streamable):
    launcher_id: bytes32  # This uniquely identifies the singleton on the blockchain (ID for this farmer)
    xch: uint64
    payout_instructions: bytes32


@streamable
@dataclass(frozen=True)
class TestResultRecord(Streamable):
    group_id: uint64
    case_name: str
    test_name: str
    result: str
    message: str


@streamable
@dataclass(frozen=True)
class StatResultRecord(Streamable):
    case_name: str
    stat_name: str
    timestamp: uint64
    value: str
    unit: str
    count: uint64
    type: str


@streamable
@dataclass(frozen=True)
class TestCoinRecord(Streamable):
    p2_singleton_puzzle_hash: str
    amount: uint64
    spend_bundle: str


class VmConfig:
    def __init__(self, role_states):
        self.role_states: OrderedDict = role_states


@streamable
@dataclass(frozen=True)
class PendingPayoutRecord(Streamable):
    id: uint64
    launcher_id: bytes32
    payout_instructions: bytes32
    xch: uint64


@streamable
@dataclass(frozen=True)
class MojoPayoutRecord(Streamable):
    id: uint64
    launcher_id: bytes32
    payout_instructions: bytes32
    xch: uint64
    label: str
