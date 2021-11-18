import time
import unittest
from dataclasses import dataclass, field
from dataclasses_json import dataclass_json
from typing import List
import pprint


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
        circle_plus = CirclePlus()
        circle_plus.circles.append(Circle())
        print("TYPE", circle_plus.__annotations__)


if __name__ == "__main__":
    unittest.main()
