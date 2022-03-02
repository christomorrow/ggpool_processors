"""Data schema for front-page.

These data are populated by pool_service.py and served by ggpool_api_server/api_server.py.
"""
from typing import List, Dict, Optional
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

    def new_day(self, other):
        return dateutil_parser.parse(self.date).date() > dateutil_parser.parse(other.date).date()


@dataclass_json
@dataclass
class PublicInfo:

    @dataclass
    class Block:
        height: int
        timestamp: str

    capacity: float = 0
    farmers_count: float = 0
    blocks_found: List[Block] = field(default_factory=list)
    fee: float = 0
    minpay: float = 0


@dataclass_json
@dataclass
class GlobalInfo:

    @dataclass
    class CoinPrice(BaseData):
        """XCH price per day."""
        date: str = ""  # Date
        price: float = ""  # Usd amount.

    @dataclass
    class Notice:
        """Page notification message."""
        page: str
        title: str
        message: str
        type: str
        enable: bool

    @dataclass
    class WeeklyPot(BaseData):
        """Giveaway Chia Pot."""
        payout_day: str = ""  # Day of the week for payout (monday/tuesday..etc)
        pot_amount: float = 0  # Pot amount available to payout.
        payout_amount: float = 0  # pot_amount / num_qualified_farmers
        min_payout_tib: int = 0  # Minimum number TiB space qualified for payout.
        num_farmers: int = 0  # Total qualified farmers

    global_netspace: float = 0  # Current netspace.
    coin_prices: List[CoinPrice] = field(default_factory=list)  # List of coin prices (XHC, BTC)
    btc_price: float = 0
    notices: List[Notice] = field(default_factory=list)
    weekly_pot: WeeklyPot = WeeklyPot()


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
        size: dict = field(default_factory=dict)  # Region name (Americas/Asia/Europe) to plot size (TiB)

    @dataclass
    class FarmedBlock:
        """Used for list of recently farmed block."""
        block: int = "" # Block number.
        coin_hash: str = ""  # Coin hash ID.
        farmer_id: str = ""  # Farmer launcher_id that found the block.
        alias: str = ""  # Farmer alias.
        luck: str = ""  # How lucky is this farmer (very unlucky, unlucky, average, lucky, very lucky)
        date: str = ""  # Datetime when block was found.
        amount: float = 1.75  # Always 1.75 XCH

    pool_point: int = 0  # Total points from all farmers during the pass x hour.
    farmer_online: int = 0 # Total number of farmers currently online.
    estimate_win_time: int = 0  # Estimate win time (seconds).
    coin_per_tib: float = 0 # Estimate amount of XCH earned per TiB.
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
        alias: str = ""
        size: float = 0 # Currently owned space (Pib/Tib)
        points: int = 0  # Farmer's points
        joined: str = ""  # Datetime when user joined.

    leaders: List[Leader] = field(default_factory=list)


@dataclass_json
@dataclass
class AccountSetting:
    """Customizable account settings. This will be stored in the DB as a JSON blob."""
    launcher_alias: str = ""
    discord_username: str = ""
    enable_notify: bool = False  # TODO: Do we need granular notification settings?


class AccountInfoPrivate:
    """Private account data."""
    salt: str = ""
    password_hash: str = ""
    created_on: str = ""
    last_modified: str = ""


# Calling .to_json() on this class excludes fields from AccountInfoPrivate
@dataclass_json
@dataclass
class AccountInfo(AccountInfoPrivate):
    """Public account data."""

    @dataclass
    class Harvester(BaseData):
        @dataclass
        class HarvesterSetting(BaseData):
            name: str = ""
            hide: bool = False
        id: str = ""
        setting: HarvesterSetting = HarvesterSetting()

    @dataclass
    class NotifiedState(BaseData):
        harvester_id: str = ""
        date: str = ""  # Last notified date.
        online: bool = False  # Last known online state.

    launcher_id: str = ""
    username: str = ""
    setting: AccountSetting = AccountSetting()
    harvesters: List[Harvester] = field(default_factory=list)
    discord_verified: bool = False

    # This field is only available to back-end, not front-end.
    notified_states: List[NotifiedState] = field(default_factory=list)

    def get_notified_state(self, harvester_id: str):
        for state in self.notified_states:
            if state.harvester_id == harvester_id:
                return state
        return None


@dataclass_json
@dataclass
class FarmerInfo:
    """A snapshot of the farmer's info."""

    @dataclass
    class Discount:
        """Fee discounts."""
        rank: float = 0  # Decimal percent discount base on rank.
        tenure: float = 0  # Decimal percent discount based on how long farmer is with the pool.
        promo: float  = 0  # Decimal percent promotional discount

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
    class Payout:
        """A payout record to this farmer"""
        date: str  #Block number.
        status: str
        coin_id: str
        block: int  # Block number.
        duration: int  # seconds since last payout.
        amount: float  # XCH payout amount that was sent to farmer's wallet.
        label: Optional[str] = ""

    @dataclass
    class Harvester:
        """Data for a single harvester."""

        @dataclass
        class PlotSize:
            """Estimated farmer farm size."""
            date: str  # Datetime of plot size estimation.
            size: float  #  Plot size (TiB)

        @dataclass
        class Partial:
            """Reward to farmer for a block."""
            date: str  #  Block win datetime.
            point: int  # Total farmer points earned from submitted this partial.
            valid: int  # 1 = valid, 0 = pending, -1 = invalid

        @dataclass
        class Health:
            online: bool = True  # Health name (offline, low partial, ...etc)

        harvester_id: str = ""  # Hex string ID of this harvester.
        alias: str = ""  # User defined alias name for this harvester.
        plot_size: float = 0  # The avaverage space size for this harvester in TiB.
        plot_sizes: List[PlotSize] = field(default_factory=list)
        valid_partial: int = 0  # Number of valid partials.
        invalid_partial: int = 0  # Number of invalid partials.
        last_seen: str = ""  # Last seen datetime.
        # List of x number of partials sent by this farmer.
        partials: List[Partial] = field(default_factory=list)
        difficulty: int = 0  # Harvester current difficultly settings.
        health: Health = Health()
        hide: bool = False  # Whether to show obsolete harvester or not.

    @dataclass
    class Earning(BaseData):
        """Daily and Monthly earning statistics."""
        date: str = ""  #  Block win datetime.
        daily: float = 0  # Total last 24 hour XCH earned.
        average: float = 0  # Average daily earning for last 30 days.

    # Unique farmer ID provided by farmer client.
    launcher_id: str = ""
    # Total farmer points earned from submitted partials so far (x hours window).
    points: int = 0

    # Whether the farmer is subscribed to our pool or not.
    is_pool_member: bool = False
    # Unpaid XCH. Current amount XCH pool owes farmer. When payment is
    # made to farmer, this is reset to 0. Divide by 10**12 to get XCH decimal amount.
    # of 1% pool fees = pool take 0.75% fee.
    xch: float = 0
    date: str = ""  # When farmer first joined pool (Reset when farmer leave/rejoin).
    #  Sum of all paid to farm thus far.
    total_paid_xch: float = 0
    # Number of block this farmer found thus far.  Each block = 2 coins.
    num_found_block: int = 0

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

    # List of payouts made to this farmer.
    payouts: List[Payout] = field(default_factory=list)

    plot_size: float = 0  # Current user plot size in TiB.
    # List of block found by farmer.
    found_blocks: List[FoundBlock] = field(default_factory=list)
    # Holds fee discounts.  Use this to derive actual fee from base fee of 1%.
    discount: Discount = Discount()
    # Farmer's rank based on points with 0 being first rank.
    rank: int = 0
    # List of harvesters summary (used in listing harvesters table).
    harvesters: List[Harvester] = field(default_factory=list)

    # List of harvesters summary (used in listing harvesters table).
    earnings: List[Earning] = field(default_factory=list)

    def to_statistics(self):
        """Converts selective farmer properties to database farmers table statistics column."""
        farmer_dict = self.to_dict()
        return {
            "block_rewards": farmer_dict["block_rewards"],
            "day_earning_xch": farmer_dict["day_earning_xch"],
            "share_percent": farmer_dict["share_percent"],
            "shares": farmer_dict["shares"],
            "payouts": farmer_dict["payouts"],
            "plot_size": farmer_dict["plot_size"],
            "found_blocks": farmer_dict["found_blocks"],
            "discount": farmer_dict["discount"],
            "rank": farmer_dict["rank"],
            "harvesters": farmer_dict["harvesters"],
            "earnings": farmer_dict["earnings"]
        }


def name_to_cls():
    """Used in mysql_store.py and pool_service.py to map json to object."""
    return {
        "GlobalInfo": GlobalInfo,
        "PoolInfo": PoolInfo,
        "Leaderboard": Leaderboard,
        "Netspace": PoolInfo.Netspace,
        "PublicInfo": PublicInfo
    }
