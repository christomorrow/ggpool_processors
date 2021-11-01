"""Data schema for front-page.

These data are populated by pool_service.py and served by ggpool_api_server/api_server.py.
"""
from dataclasses import dataclass
from mypy_extensions import TypedDict
from typing import Dict, List


class GlobalInfo(TypedDict):

    class CoinPrice(TypedDict):
        """Price point of XCH (statistic page)."""
        date: str  # Date
        price: float  # Usd amount.

    global_netspace: float  # Current netspace.
    coin_price: List[CoinPrice]  # List of coin price.


class PoolInfo(TypedDict):
    """Pool and netspace data."""

    class TotalFarmedBlock(TypedDict):
        """Total block farmed in a day (statistic page)."""
        date: str  # Date.
        block: int  # Number of blocks.

    class Netspace(TypedDict):
        """Total pool netspace at |date| (statistic and frontpage)."""
        date: str  # Datetime of netspace estimation.
        size: float  #  Plot size (TiB/PiB)
        region: str  # Americas/Asia/Europe

    class FarmedBlock(TypedDict):
        """Used for list of recently farmed block."""
        block: int  # Block number.
        coin_hash: str  # Coin hash ID.
        farmer_id: str  # Or farmer launcher_id that found the block.
        luck: str  # How lucky is this farmer (very unlucky, unlucky, average, lucky, very lucky)
        elapsed: str  # Minutes passed since this block was found.
        amount: int  # Always 1.75 XCH

    pool_points: int  # Total points from all farmers during the pass x hour.
    pool_netspaces: List[Netspace]  # List of netspace over the past 30 days.
    coin_price: float  # Dollar value of current XCH price.
    farmer_online: int  # Total number of farmers currently online.
    estimate_win_time: int  # Estimate win time (seconds).
    block_farmed_day: int  # Total block farmed by the pool in 24 hour.
    block_farmed_month: int  # Total block farmed by the pool in 30 days.
    coin_per_tib: float  # Estimate amount of XCH earned per TiB.
    total_farmed_block: TotalFarmedBlock
    farmed_blocks: List[FarmedBlock]  # List of recently farmed blocks.


class Leaderboard(TypedDict):
    class Leader(TypedDict):
        """Used for leaderboard ranked in descending order."""
        launcher_id: str  # Farmer or launcher_id.
        size: float  # Currently owned space (Pib/Tib)
        points: int  # Farmer's difficulty
        joined: str  # TODO: Make EPOC TIME.  Time joined.

    leaders: List[Leader]


class FarmerInfo(TypedDict):
    """A snapshot of the farmer's info."""

    class Fees(TypedDict):
        """A payout record to this farmer."""
        rank: float  # Discount base on rank.  Up to 10%.
        tenure: float  # Discount based on how long farmer is with the pool.  Up to 5%

    class PlotSize(TypedDict):
        """Estimated farmer farm size."""
        date: str  # Datetime of plot size estimation.
        size: float  #  Plot size (TiB/PiB)
        average: float  # Average plot size (TiB/PiB)

    class HourlyShare(TypeDict):
        """Total points per hour for a farmer."""
        point: int  # Total farmer points earned from submitted partials for one hour.
        share: float  # Share percentage.

    class BlockReward(TypedDict):
        """Reward to farmer for a block."""
        block: int  #Block number.
        date: str  #  Block win datetime.
        reward: float  # Amount of XCH rewarded to farmer.
        share: float   # The percent share for the reward payout compared to the rest of the pool.
        fee: float  # Applied fee for this reward.

    class BlockFound(TypedDict):
        """Reward to farmer for a block."""
        block: int  #Block number.
        date: str  #  Block win datetime.
        hash: str  #  Block hash.

    class Partial(TypedDict):
        """Reward to farmer for a block."""
        date: str  #  Block win datetime.
        point: str  # Total farmer points earned from submitted this partial.
        valid: bool  # Whether this partial was valid or reverted.


    class Payout(TypedDict):
        """A payout record to this farmer"""
        date: str  #Block number.
        status: str
        coin_id: str
        block: int  # Block number.
        duration: int  # Minutes since last payout.
        amount: float  # XCH payout amount that was sent to farmer's wallet.

    launcher_id: str  # Unique farmer ID provided by farmer client.
    points: int  # Total farmer points earned from submitted partials
                 # so far (x hours window).
    difficulty: str  # Farmer current difficultly settings.
    is_pool_member: bool  # Whether the farmer is subscribed to our pool or not.
    xch: float  # Unpaid XCH. Current amount XCH pool owes farmer. When payment is
              # made to farmer, this is reset to 0. Divide by 10**12 to get XCH decimal amount.
    discount: float # Percent discount of pool fee for farmer. e.g. 25% discount           CALCULATED
                    # of 1% pool fees = pool take 0.75% fee.
    timestamp: str  # When farmer first joined pool (Reset when farmer leave/rejoin).
    estimated_plot_size: float  # TiB
    total_paid_xch: float  #  Sum of all paid to farm thus far.                            CALCULATED
    block_found: int  # Number of block this farmer found.  Each block = 2 coins.          CALCULATED
    share_percent: int  # The percent share for the next reward payout compared to the     CALCULATED
                        # rest of the pool.
    plot_sizes: List[PlotSize]  # List of last x hours plot size.                          CALCULATED
    day_earning: float  # Total earned pass 24 hours.  Derive this to hour, day, week,     CALCULATED
                        # month for earning table.
    weekly_shares: List[HourlyShare]  # List of last 168 shares (1 per hour) for one week. CALCULATED
    block_rewards: List[BlockReward]  # List of last x hour of plots found and user's      CALCULATED
                                      # share for those blocks.
    num_harvesters: int  # Number of harvesters submitting partials.                       CALCULATED
    block_found: List[BlockFound]  # List of block found by this farmer.                   CALCULATED
    partials: List[Partial]  # List of x number of partials for this farmer.
    payouts: List[Payouy]  # List of payouts.
