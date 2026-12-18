"""Tests for boluses still being delivered, extended boluses and Sensor Change drift.

Run from the sync/ directory:  python -m unittest discover -s tests
"""

import asyncio
import os
import sys
import tempfile
import unittest
from zoneinfo import ZoneInfo

import httpx

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from nightscout import NightscoutUploader  # noqa: E402
from test_dedup import FakeNightscout  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")


def bolus(local, delivered, programmed, completed, **extra):
    vals = dict({"bolusType": "FAST"}, activationType="RECOMMENDED", insulinType="U100",
                programmedFastAmount=programmed, deliveredFastAmount=delivered, completed=completed)
    vals.update(extra)
    return {"type": "INSULIN", "timestamp": f"2026-12-17T{local}", "data": {"dataValues": vals}}


def meal(local, carbs):
    return {"type": "MEAL", "timestamp": f"2026-12-17T{local}", "data": {"dataValues": {"amount": carbs}}}


def sensor_payload(sg_local, remaining_min):
    return {"markers": [], "sensorDurationMinutes": remaining_min,
            "sgs": [{"timestamp": f"2026-12-17T{sg_local}", "sg": 100}]}


class BolusAndSensorTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.up = NightscoutUploader("http://ns.test", "secret", data_dir=self.tmp.name)
        self.ns = FakeNightscout()
        self.up._http_client = httpx.AsyncClient(transport=httpx.MockTransport(self.ns.handler))

    def tearDown(self):
        self.tmp.cleanup()

    def poll(self, payload):
        asyncio.run(self.up.upload_carelink_payload(payload, TZ))

    def test_bolus_in_progress_waits_and_is_posted_once(self):
        self.poll({"markers": [meal("12:00:00", 60), bolus("12:00:01", 1.85, 6.0, False)]})
        self.assertEqual(self.ns.treatments, [])
        self.poll({"markers": [meal("12:00:01", 60), bolus("12:00:00", 4.4, 6.0, False)]})
        self.assertEqual(self.ns.treatments, [])
        self.poll({"markers": [meal("12:00:00", 60), bolus("12:00:01", 6.0, 6.0, True)]})
        self.poll({"markers": [meal("12:00:01", 60), bolus("12:00:00", 6.0, 6.0, True)]})
        self.assertEqual(len(self.ns.treatments), 1)
        row = self.ns.treatments[0]
        self.assertEqual((row["eventType"], row["carbs"], row["insulin"]), ("Meal Bolus", 60, 6.0))

    def test_bolus_without_completed_field_is_posted(self):
        self.poll({"markers": [{"type": "INSULIN", "timestamp": "2026-12-17T12:00:00",
                                "data": {"dataValues": {"activationType": "RECOMMENDED", "deliveredFastAmount": 1.5}}}]})
        self.assertEqual([t["insulin"] for t in self.ns.treatments], [1.5])

    def test_extended_part_is_counted(self):
        self.poll({"markers": [bolus("12:00:00", 2.0, 2.0, True, bolusType="DUAL_WAVE",
                                     deliveredExtendedAmount=1.5, programmedExtendedAmount=1.5)]})
        self.assertEqual([t["insulin"] for t in self.ns.treatments], [3.5])

    def test_auto_correction_in_same_second_is_never_merged(self):
        auto = bolus("12:00:00", 0.3, 0.3, True, activationType="AUTOCORRECTION")
        self.poll({"markers": [meal("12:00:00", 40), bolus("12:00:00", 4.0, 4.0, True), auto]})
        rows = sorted((t["eventType"], t.get("carbs"), t.get("insulin"), t.get("notes")) for t in self.ns.treatments)
        self.assertEqual(rows, [("Correction Bolus", None, 0.3, "SmartGuard Auto-Correction"),
                                ("Meal Bolus", 40, 4.0, None)])

    def test_auto_correction_next_to_meal_stays_separate(self):
        auto = bolus("12:00:01", 0.3, 0.3, True, activationType="AUTOCORRECTION")
        self.poll({"markers": [meal("12:00:01", 20), auto]})
        rows = sorted((t["eventType"], t.get("carbs"), t.get("insulin")) for t in self.ns.treatments)
        self.assertEqual(rows, [("Carb Correction", 20, None), ("Correction Bolus", None, 0.3)])

    def test_sensor_change_drift_posts_one_row(self):
        # Remaining time and the reading time do not move in step, so the computed start drifts.
        self.poll(sensor_payload("08:00:00", 10080 - 480))   # start 00:00
        self.poll(sensor_payload("08:05:00", 10080 - 484))   # start 00:01
        self.poll(sensor_payload("09:00:00", 10080 - 543))   # start 00:57
        rows = [t for t in self.ns.treatments if t["eventType"] == "Sensor Change"]
        self.assertEqual(len(rows), 1)

    def test_next_sensor_a_week_later_is_posted(self):
        self.poll(sensor_payload("08:00:00", 10080 - 480))
        self.up.sent_treatments.clear()   # a week later the cache entry has expired
        self.poll({"markers": [], "sensorDurationMinutes": 10080 - 60,
                   "sgs": [{"timestamp": "2026-12-24T09:00:00", "sg": 100}]})
        rows = [t for t in self.ns.treatments if t["eventType"] == "Sensor Change"]
        self.assertEqual(len(rows), 2)


if __name__ == "__main__":
    unittest.main()
