"""Tests for 0 U/h temp basals: SmartGuard slots without a delivery marker, and suspends on low.

Run from the sync/ directory:  python -m unittest discover -s tests
"""

import asyncio
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import httpx

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from nightscout import NightscoutUploader  # noqa: E402
from test_dedup import FakeNightscout  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")
DAY0 = datetime(2026, 12, 17, tzinfo=TZ)


def epoch(local):
    h, mi, se = (int(x) for x in local.split(":"))
    return int((DAY0 + timedelta(hours=h, minutes=mi, seconds=se)).timestamp() * 1000)


def history(state="AUTO_BASAL", start="00:00:00", end="23:59:00", suspended=False):
    """Per-poll SmartGuard state every 5 minutes, as cl2ns records it."""
    out, t = [], epoch(start)
    while t <= epoch(end):
        out.append([t, state, suspended])
        t += 300_000
    return out


def m(kind, local, **values):
    """A marker shaped like the CareLink payload (local pump time in `timestamp`)."""
    return {"type": kind, "timestamp": f"2026-12-17T{local}", "data": {"dataValues": values}}


def delivery(local, units=0.025):
    return m("AUTO_BASAL_DELIVERY", local, bolusAmount=units, maxAutoBasalRate=2.0)


def mode_change(local):
    return m("AUTO_MODE_STATUS", local)


def lgs(local, suspended):
    return m("LOW_GLUCOSE_SUSPENDED", local, deliverySuspended=suspended)


def correction(local, units):
    return m("INSULIN", local, bolusType="FAST", activationType="AUTOCORRECTION",
             programmedFastAmount=units, deliveredFastAmount=units, completed=True)


class ZeroBasalTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.up = NightscoutUploader("http://ns.test", "secret", data_dir=self.tmp.name)
        self.up.mode_history = history()

    def tearDown(self):
        self.tmp.cleanup()

    def zeros(self, markers):
        items = self.up._build_treatments(markers, {}, TZ)
        return [(t["created_at"][11:19], t["duration"]) for t in items
                if t["eventType"] == "Temp Basal" and t["absolute"] == 0]

    def test_regular_spacing_adds_nothing(self):
        self.assertEqual(self.zeros([delivery("05:04:52"), delivery("05:09:50"), delivery("05:14:50")]), [])

    def test_gap_between_deliveries_is_filled(self):
        # 2026-12-17 morning: deliveries at 05:14:50 and 05:39:51, nothing in between.
        self.assertEqual(self.zeros([delivery("05:14:50"), delivery("05:39:51")]),
                         [("05:19:50", 5), ("05:24:50", 5), ("05:29:50", 5), ("05:34:50", 5)])

    def test_slot_used_by_auto_correction_is_zero_basal(self):
        zeros = self.zeros([delivery("04:54:52"), correction("04:59:47", 0.2), delivery("05:04:52")])
        self.assertEqual(zeros, [("04:59:52", 5)])

    def test_no_fill_across_smartguard_mode_change(self):
        self.assertEqual(self.zeros([delivery("13:04:41"), mode_change("13:05:41"), delivery("16:00:00")]), [])

    def test_no_fill_across_suspend(self):
        zeros = self.zeros([mode_change("00:00:00"), delivery("01:00:00"), lgs("01:02:00", True),
                            lgs("01:32:00", False), delivery("01:35:00")])
        self.assertEqual(zeros, [("01:02:00", 30.0)])

    def test_window_start_markers_do_not_block_or_post(self):
        # CareLink clamps state markers to the window start; they precede every delivery.
        zeros = self.zeros([mode_change("00:00:01"), lgs("00:00:01", False),
                            delivery("01:00:00"), delivery("01:20:00")])
        self.assertEqual(zeros, [("01:05:00", 5), ("01:10:00", 5), ("01:15:00", 5)])

    def test_suspend_clamped_to_window_start_is_not_posted(self):
        self.assertEqual(self.zeros([lgs("00:00:01", True), lgs("00:40:00", False), delivery("01:00:00")]), [])

    def test_suspend_still_running_is_not_posted(self):
        self.assertEqual(self.zeros([delivery("01:00:00"), lgs("01:02:00", True)]), [])

    def test_gap_over_limit_is_not_filled(self):
        self.assertEqual(self.zeros([delivery("01:00:00"), delivery("07:30:00")]), [])

    def test_no_fill_in_safe_basal(self):
        self.up.mode_history = history(end="05:20:00") + history("SAFE_BASAL", "05:25:00", "05:30:00") + \
            history(start="05:35:00")
        self.assertEqual(self.zeros([delivery("05:14:50"), delivery("05:39:51")]), [])

    def test_no_fill_without_recorded_state(self):
        self.up.mode_history = []
        self.assertEqual(self.zeros([delivery("05:14:50"), delivery("05:39:51")]), [])

    def test_no_fill_across_hole_in_recorded_state(self):
        self.up.mode_history = history(end="05:15:00") + history(start="05:35:00")
        self.assertEqual(self.zeros([delivery("05:14:50"), delivery("05:39:51")]), [])

    def test_repeated_shifted_polls_post_each_zero_slot_once(self):
        ns = FakeNightscout()
        self.up._http_client = httpx.AsyncClient(transport=httpx.MockTransport(ns.handler))

        async def poll(markers):
            await self.up.upload_carelink_payload({"markers": markers}, TZ)

        asyncio.run(poll([delivery("05:14:50"), delivery("05:39:51")]))
        asyncio.run(poll([delivery("05:14:51"), delivery("05:39:52")]))   # wobble
        asyncio.run(poll([delivery("05:14:46"), delivery("05:39:47")]))   # whole-poll shift
        zero_rows = [t for t in ns.treatments if t.get("absolute") == 0]
        self.assertEqual(len(zero_rows), 4)
        self.assertEqual(ns.posts, 6)


if __name__ == "__main__":
    unittest.main()
