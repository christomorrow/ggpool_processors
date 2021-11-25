from typing import List
from dataclasses import dataclass, field
from dataclasses_json import dataclass_json
import json
from datetime import datetime, timedelta
from dateutil import parser as dateutil_parser

from .. import api_protocol


@dataclass_json
@dataclass
class StatisticTimestamps:
    partial: datetime = datetime.utcnow() - timedelta(days = 30)
    payout: datetime = datetime.utcnow() - timedelta(days = 30)


def name_to_cls():
    """Used in mysql_store.py and pool_service.py to map json to object."""
    name_dict = api_protocol.name_to_cls()
    name_dict.update({
        "StatisticTimestamps": StatisticTimestamps
    })
    return name_dict
