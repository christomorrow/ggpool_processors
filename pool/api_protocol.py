"""Data schema for front-page.

These data are populated by pool_service.py and served by ggpool_api_server/api_server.py.
"""
from typing import List
from dataclasses import dataclass, field
from dataclasses_json import dataclass_json
import json
from datetime import datetime
from dateutil import parser as dateutil_parser


@dataclass_json
@dataclass
class BaseData:
    def newer(self, other):
        return dateutil_parser.parse(self.date) > dateutil_parser.parse(other.date)


@dataclass_json
@dataclass
class GlobalInfo:

    @dataclass
    class CoinPrice(BaseData):
        """Price of coin (statistic page)."""
        date: str = ""  # Date
        price: float = ""  # Usd amount.

    global_netspace: float = 0  # Current netspace.
    coin_prices: List[CoinPrice] = field(default_factory=list)  # List of coin prices (XHC, BTC)
    btc_price: float = 0


@dataclass_json
@dataclass
class PoolInfo:
    """Pool and netspace data."""

    @dataclass
    class TotalFarmedBlock(BaseData):
        """Total block farmed in a day (statistic page)."""
        date: str = ""  # Date.
        block: int = 0  # Number of blocks.

    @dataclass
    class Netspace(BaseData):
        """Total pool netspace at |date| (statistic and frontpage)."""
        date: str = ""  # Datetime of netspace estimation.
        size: float = 0  #  Plot size (TiB/PiB)
        region: str = ""  # Americas/Asia/Europe

    @dataclass
    class FarmedBlock:
        """Used for list of recently farmed block."""
        block: str = "" # Block number.
        coin_hash: str = ""  # Coin hash ID.
        farmer_id: str = ""  # Or farmer launcher_id that found the block.
        luck: str = ""  # How lucky is this farmer (very unlucky, unlucky, average, lucky, very lucky)
        date: str = ""  # Datetime when block was found.
        amount: float = 1.75  # Always 1.75 XCH

    pool_point: int = 0  # Total points from all farmers during the pass x hour.
    farmer_online: int = 0 # Total number of farmers currently online.
    estimate_win_time: int = 0  # Estimate win time (seconds).
    block_farmed_day: int = 0 # Total block farmed by the pool in 24 hour.
    block_farmed_month: int = 0 # Total block farmed by the pool in 30 days.
    coin_per_tib: float = 0 # Estimate amount of XCH earned per TiB.
    pool_netspace: float = 0  # Pool's current netspace.
    total_farmed_blocks: List[TotalFarmedBlock] = field(default_factory=list)  # Total blocks found per day.
    pool_netspaces: List[Netspace] = field(default_factory=list)  # List of netspace over the past 30 days.
    farmed_blocks: List[FarmedBlock] = field(default_factory=list)  # List of recently farmed blocks.


@dataclass_json
@dataclass
class Leaderboard:

    @dataclass
    class Leader:
        """Used for leaderboard ranked in descending order."""
        launcher_id: str = ""  # Farmer or launcher_id.
        size: float = 0 # Currently owned space (Pib/Tib)
        points: int = 0  # Farmer's points
        joined: str = ""  # Datetime when user joined.

    leaders: List[Leader] = field(default_factory=list)


@dataclass_json
@dataclass
class FarmerInfo:
    """A snapshot of the farmer's info."""

    @dataclass
    class Fee:
        """Fee discount."""
        rank: float  # Discount base on rank.  Up to 15%.
        tenure: float  # Discount based on how long farmer is with the pool.  Up to 10%

    @dataclass
    class PlotSize:
        """Estimated farmer farm size."""
        date: str  # Datetime of plot size estimation.
        size: float  #  Plot size (TiB)
        average: float  # Average plot size (TiB/PiB)

    @dataclass
    class Share:
        """Total points for a farmer."""
        point: int  # Total farmer points earned from submitted partials for one hour.
        share: float  # Share percentage.

    @dataclass
    class BlockReward(BaseData):
        """Reward to farmer for a block."""
        block: int = 0  #Block number.
        date: str = ""  #  Block win datetime.
        reward: float = 0  # Amount of XCH rewarded to farmer (in decimal).
        share: float = 0   # The percent share for the reward payout compared to the rest of the pool.
        fee: float = 0  # Applied fee for this reward.

    @dataclass
    class FoundBlock(BaseData):
        """Block found by farmer."""
        block: int = 0  # Block number.
        date: str = ""  #  Block win datetime.
        hash: str = ""  # Block hash.

    @dataclass
    class Partial:
        """Reward to farmer for a block."""
        date: str  #  Block win datetime.
        point: int  # Total farmer points earned from submitted this partial.
        valid: bool  # Whether this partial was valid or reverted.

    @dataclass
    class Payout:
        """A payout record to this farmer"""
        date: str  #Block number.
        status: str
        coin_id: str
        block: int  # Block number.
        duration: int  # seconds since last payout.
        amount: float  # XCH payout amount that was sent to farmer's wallet.

    launcher_id: str = ""  # Unique farmer ID provided by farmer client.
    points: int = 0  # Total farmer points earned from submitted partials
                 # so far (x hours window).
    difficulty: int = 0  # Farmer current difficultly settings.
    is_pool_member: bool = False  # Whether the farmer is subscribed to our pool or not.
    xch: float = 0  # Unpaid XCH. Current amount XCH pool owes farmer. When payment is
              # made to farmer, this is reset to 0. Divide by 10**12 to get XCH decimal amount.
                    # of 1% pool fees = pool take 0.75% fee.
    discount: float = 0 # Percent discount of pool fee for farmer. e.g. 25% discount
    date: str = ""  # When farmer first joined pool (Reset when farmer leave/rejoin).
    #  Sum of all paid to farm thus far.
    total_paid_xch: float = 0
    # Number of block this farmer found thus far.  Each block = 2 coins.
    num_found_block: int = 0

    # Number of harvesters submitting partials.
    num_harvester: int = 0  # TODO: Test and calculate this.

    # The following are calculated in pool_service.py.  These attributes are from
    # chia.farmers.statistics database json value.

    # List of last x hour of global blocks found and user's share for those blocks.
    block_rewards: List[BlockReward] = field(default_factory=list)
    # Total earned pass 24 hours.  Derive this to hour, day, week, month for earning table.
    # Derived from list of block_rewards.
    day_earning_xch: float = 0
    # The percent share for the next reward payout compared to the rest of the pool.
    share_percent: int = 0
    # List of last x shares (base on how often we do calculation) for one week.
    # Used to graph shares per hour.
    shares: List[Share] = field(default_factory=list)
    # List of x number of partials sent by this farmer.
    partials: List[Partial] = field(default_factory=list)
    # List of payouts made to this farmer.
    payouts: List[Payout] = field(default_factory=list)

    # List of last x hours plot estimated size.
    plot_sizes: List[PlotSize] = field(default_factory=list)

    plot_size: float = 0  # Current user plot size in TiB.

    # List of block found by farmer.
    found_blocks: List[FoundBlock] = field(default_factory=list)

    # Holds fee discounts.  Use this to derive actual fee from base fee of 1%.
    fee: Fee = None


def name_to_cls():
    """Used in mysql_store.py and pool_service.py to map json to object."""
    return {
        "GlobalInfo": GlobalInfo,
        "PoolInfo": PoolInfo,
        "Leaderboard": Leaderboard,
        "TotalFarmedBlock": PoolInfo.TotalFarmedBlock,
        "Netspace": PoolInfo.Netspace
    }
