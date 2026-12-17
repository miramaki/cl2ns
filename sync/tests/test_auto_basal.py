"""Tests for SmartGuard auto-basal markers.

Run from the sync/ directory:  python -m unittest discover -s tests
"""

import os
import sys
import tempfile
import unittest
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from nightscout import NightscoutUploader  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")


def auto_basal(local_time, **values):
    return {"type": "AUTO_BASAL_DELIVERY", "dateTime": f"2026-12-16T{local_time}.000-00:00",
            "data": {"dataValues": values}}


class AutoBasalTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.up = NightscoutUploader("http://ns.test", "secret", data_dir=self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def basals(self, markers):
        return [t for t in self.up._build_treatments(markers, {}, TZ) if t["eventType"] == "Temp Basal"]

    def test_zero_delivery_is_posted_as_zero_rate(self):
        items = self.basals([auto_basal("15:39:48", bolusAmount=0.0), auto_basal("15:44:48", bolusAmount="0")])
        self.assertEqual([(t["absolute"], t["duration"]) for t in items], [(0.0, 5), (0.0, 5)])

    def test_nonzero_delivery_unchanged(self):
        items = self.basals([auto_basal("15:39:48", bolusAmount=0.025)])
        self.assertEqual([(t["absolute"], t["duration"]) for t in items], [(0.3, 5)])

    def test_marker_without_amount_is_still_dropped(self):
        self.assertEqual(self.basals([auto_basal("15:39:48")]), [])


if __name__ == "__main__":
    unittest.main()
