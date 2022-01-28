"""Impliments various promotions."""

from typing import List, Optional
from dataclasses import dataclass, field
from dataclasses_json import dataclass_json
import json
from datetime import datetime
from dateutil import parser as dateutil_parser
from abc import ABC, abstractmethod

from pool.util import datetime_utcnow, datetime_utcnow_iso, datetime_format

@dataclass_json
@dataclass
class Promotion(ABC):

    display: Optional[bool] = False  # Whether to show announcement on front-page.
    triggered_date: Optional[datetime] = None

    @abstractmethod
    def get(self):
        pass


@dataclass_json
@dataclass
class FeeDiscount(Promotion):

    expired_date: str = ""
    discount: float = 0  # Decimal percent discount base on date. 1.0 == 100% of 1% base fee.

    def get(self) -> float:
        """Returns discount value if today is within promotion date."""
        difference = datetime_format(self.expired_date) - datetime_utcnow()
        if difference.days > 0:
            return self.discount
        else:
            return 0


@dataclass_json
@dataclass
class WeeklyPayout(Promotion):

    payout_day: str = ""  # "monday/tuesday...etc"
    pot_amount: float = 0  # Amount available to payout.

    def get(self) -> float:
        return self.pot_amount


def name_to_cls():
    """Used in mysql_store.py and pool_service.py to map json to object."""
    return {
        "FeeDiscount": FeeDiscount,
        "WeeklyPayout": WeeklyPayout,
    }
