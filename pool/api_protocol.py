"""Data schema for front-page.

These data are populated by pool_service.py and served by ggpool_api_server/api_server.py.
"""
from typing import List
from dataclasses import dataclass, field
from dataclasses_json import dataclass_json
import json
from datetime import datetime


@dataclass_json
@dataclass
class BaseData:
    def newer(self, other):
        format = "%Y-%m-%d %H:%M:%S"
        return datetime.strptime(self.date, format) > datetime.strptime(other.date, format)


@dataclass_json
@dataclass
class GlobalInfo:

    @dataclass
    class CoinPrice(BaseData):
        """Price of coin (statistic page)."""
        date: str  # Date
        price: float  # Usd amount.

    global_netspace: float = 0  # Current netspace.
    coin_prices: List[CoinPrice] = field(default_factory=list)  # List of coin prices (XHC, BTC)
    btc_price: float = 0


@dataclass_json
@dataclass
class PoolInfo:
    """Pool and netspace data."""

    @dataclass
    class TotalFarmedBlock(BaseData)::
        """Total block farmed in a day (statistic page)."""
        date: str  # Date.
        block: int  # Number of blocks.

    @dataclass
    class Netspace:
        """Total pool netspace at |date| (statistic and frontpage)."""
        date: str  # Datetime of netspace estimation.
        size: float  #  Plot size (TiB/PiB)
        region: str  # Americas/Asia/Europe

    @dataclass
    class FarmedBlock:
        """Used for list of recently farmed block."""
        block: str = "" # Block number.
        coin_hash: str = ""  # Coin hash ID.
        farmer_id: str = ""  # Or farmer launcher_id that found the block.
        luck: str = ""  # How lucky is this farmer (very unlucky, unlucky, average, lucky, very lucky)
        elapsed: str = ""  # Minutes passed since this block was found.
        amount: float = 1.75  # Always 1.75 XCH

    pool_point: int  # Total points from all farmers during the pass x hour.
    farmer_online: int  # Total number of farmers currently online.
    estimate_win_time: int  # Estimate win time (seconds).
    block_farmed_day: int  # Total block farmed by the pool in 24 hour.
    block_farmed_month: int  # Total block farmed by the pool in 30 days.
    coin_per_tib: float  # Estimate amount of XCH earned per TiB.
    total_farmed_blocks: List[TotalFarmedBlock] = field(default_factory=list)  # Total blocks found per day.
    pool_netspaces: List[Netspace] = field(default_factory=list)  # List of netspace over the past 30 days.
    farmed_blocks: List[FarmedBlock] = field(default_factory=list)  # List of recently farmed blocks.


@dataclass_json
@dataclass
class Leaderboard:

    @dataclass
    class Leader:
        """Used for leaderboard ranked in descending order."""
        launcher_id: str  # Farmer or launcher_id.
        size: float  # Currently owned space (Pib/Tib)
        points: int  # Farmer's difficulty
        joined: str  # TODO: Make EPOC TIME.  Time joined.

    leaders: List[Leader] = field(default_factory=list)


@dataclass_json
@dataclass
class FarmerInfo:
    """A snapshot of the farmer's info."""

    @dataclass
    class Fees:
        """A payout record to this farmer."""
        rank: float  # Discount base on rank.  Up to 15%.
        tenure: float  # Discount based on how long farmer is with the pool.  Up to 10%

    @dataclass
    class PlotSize:
        """Estimated farmer farm size."""
        date: str  # Datetime of plot size estimation.
        size: float  #  Plot size (TiB/PiB)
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
    class BlockFound:
        """Reward to farmer for a block."""
        block: int  #Block number.
        date: str  #  Block win datetime.
        hash: str  #  Block hash.

    @dataclass
    class Partial:
        """Reward to farmer for a block."""
        date: str  #  Block win datetime.
        point: str  # Total farmer points earned from submitted this partial.
        valid: bool  # Whether this partial was valid or reverted.

    @dataclass
    class Payout:
        """A payout record to this farmer"""
        date: str  #Block number.
        status: str
        coin_id: str
        block: int  # Block number.
        duration: int  # Minutes since last payout.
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
    timestamp: str = ""  # When farmer first joined pool (Reset when farmer leave/rejoin).
    #  Sum of all paid to farm thus far.
    total_paid_xch: float = 0
    # Number of block this farmer found thus far.  Each block = 2 coins.
    block_found: int = 0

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

    # TODO: Implement this.
    # List of last x hours plot estimated size.
    plot_sizes: List[PlotSize] = field(default_factory=list)
    # Number of harvesters submitting partials.
    num_harvester: int = 0  # TODO: Test and calculate this.


def name_to_cls():
    """Used in mysql_store.py and pool_service.py to map json to object."""
    return {
        "GlobalInfo": GlobalInfo,
        "PoolInfo": PoolInfo,
        "Leaderboard": Leaderboard,
        "TotalFarmedBlock": PoolInfo.TotalFarmedBlock
    }
