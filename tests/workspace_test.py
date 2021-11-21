import time
import unittest
from dataclasses import dataclass, field
from dataclasses_json import dataclass_json
from typing import List
import pprint

from pool.util import update_json_file


@dataclass_json
@dataclass
class Circle(object):
    total_paid_xch: float = 1
    # Number of block this farmer found thus far.  Each block = 2 coins.
    block_found: int = 2


@dataclass_json
@dataclass
class CirclePlus:

    # Number of harvesters submitting partials.
    num_harvester: int = 3  # TODO: Test and calculate this.
    circles: List[Circle] = field(default_factory=list)


class WorkspaceTest(unittest.TestCase):

    def test_class(self):
        update_json_file("test.json", {"hello": "one"}, is_update=False)


if __name__ == "__main__":
    unittest.main()
