"""Tests for treatment de-duplication when CareLink marker timestamps wobble by +-1 s.

Run from the sync/ directory:  python -m unittest discover -s tests
"""

import asyncio
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import httpx

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from nightscout import NightscoutUploader  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")


class FakeNightscout:
    """Minimal v1 treatments API: stores POSTs (created_at normalised to UTC) and answers finds."""

    def __init__(self):
        self.treatments = []
        self.posts = 0

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/api/v1/treatments":
            doc = json.loads(request.content)
            created = datetime.fromisoformat(doc["created_at"]).astimezone(timezone.utc)
            doc["created_at"] = created.strftime("%Y-%m-%dT%H:%M:%S.000Z")
            for field in ("carbs", "insulin", "absolute", "duration", "glucose"):
                if isinstance(doc.get(field), float) and doc[field].is_integer():
                    doc[field] = int(doc[field])        # JSON round trip through Node
            self.treatments.append(doc)
            self.posts += 1
            return httpx.Response(200, json=[doc])
        if request.method == "GET" and request.url.path == "/api/v1/treatments.json":
            q = request.url.params
            hits = [
                t for t in self.treatments
                if t["eventType"] == q.get("find[eventType]")
                and q.get("find[created_at][$gte]") <= t["created_at"] <= q.get("find[created_at][$lte]")
            ]
            return httpx.Response(200, json=hits)
        if request.method == "POST" and request.url.path in ("/api/v1/devicestatus", "/api/v1/entries"):
            return httpx.Response(200, json=[])
        return httpx.Response(404)


def marker(kind, local_time, **values):
    return {"type": kind, "dateTime": f"2026-12-16T{local_time}.000-00:00", "data": {"dataValues": values}}


def meal(local_time, grams):
    return marker("MEAL", local_time, amount=str(grams))


def bolus(local_time, units, activation="RECOMMENDED"):
    return marker("INSULIN", local_time, deliveredFastAmount=units, activationType=activation)


def auto_basal(local_time, units):
    return marker("AUTO_BASAL_DELIVERY", local_time, bolusAmount=units)


class DedupTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ns = FakeNightscout()

    def tearDown(self):
        self.tmp.cleanup()

    def uploader(self, data_dir=None):
        up = NightscoutUploader("http://ns.test", "secret", data_dir=data_dir or self.tmp.name)
        up._http_client = httpx.AsyncClient(transport=httpx.MockTransport(self.ns.handler))
        return up

    def poll(self, up, markers):
        async def run():
            return await up.upload_carelink_payload({"markers": markers}, TZ)
        return asyncio.run(run())

    def test_wobbling_meal_bolus_is_posted_once(self):
        up = self.uploader()
        for second in ("24", "25", "26"):
            self.poll(up, [meal(f"01:05:{second}", 8), bolus(f"01:05:{second}", 0.8)])
        self.assertEqual(self.ns.posts, 1)
        self.assertEqual(self.ns.treatments[0]["eventType"], "Meal Bolus")

    def test_wobbling_temp_basal_is_posted_once(self):
        up = self.uploader()
        for second in ("47", "48", "49"):
            self.poll(up, [auto_basal(f"03:14:{second}", 0.05)])
        self.assertEqual(self.ns.posts, 1)

    def test_whole_poll_shifted_by_seconds_is_not_reposted(self):
        # Observed once: every marker in a poll came back 4-6 s earlier than before.
        up = self.uploader()
        self.poll(up, [meal("15:58:13", 70), bolus("15:58:13", 7.0), auto_basal("15:39:48", 0.025),
                       marker("BG_READING", "15:14:58", unitValue=112)])
        self.poll(up, [meal("15:58:09", 70), bolus("15:58:09", 7.0), auto_basal("15:39:44", 0.025),
                       marker("BG_READING", "15:14:52", unitValue=112)])
        self.assertEqual(self.ns.posts, 3)

    def test_identical_bolus_beyond_window_is_posted(self):
        up = self.uploader()
        self.poll(up, [bolus("12:00:00", 1.0)])
        self.poll(up, [bolus("12:00:00", 1.0), bolus("12:00:15", 1.0)])
        self.assertEqual(self.ns.posts, 2)

    def test_identical_events_minutes_apart_are_both_posted(self):
        up = self.uploader()
        self.poll(up, [auto_basal("03:14:47", 0.05), auto_basal("03:19:47", 0.05)])
        self.poll(up, [auto_basal("03:14:48", 0.05), auto_basal("03:19:48", 0.05)])
        self.assertEqual(self.ns.posts, 2)

    def test_different_amount_within_window_is_posted(self):
        up = self.uploader()
        self.poll(up, [bolus("12:00:00", 1.0)])
        self.poll(up, [bolus("12:00:01", 1.5)])
        self.assertEqual(self.ns.posts, 2)

    def test_restart_keeps_sent_treatments(self):
        self.poll(self.uploader(), [meal("01:05:24", 8)])
        self.poll(self.uploader(), [meal("01:05:25", 8)])          # fresh instance, same data dir
        self.assertEqual(self.ns.posts, 1)
        self.assertTrue(os.path.exists(os.path.join(self.tmp.name, "ns_sent_treatments.json")))

    def test_lost_cache_is_covered_by_nightscout_lookup(self):
        self.poll(self.uploader(), [meal("01:05:24", 8), bolus("01:05:24", 0.8)])
        with tempfile.TemporaryDirectory() as empty:
            self.poll(self.uploader(empty), [meal("01:05:25", 8), bolus("01:05:25", 0.8)])
        self.assertEqual(self.ns.posts, 1)

    def test_lost_cache_lookup_matches_bg_with_float_glucose(self):
        self.poll(self.uploader(), [marker("BG_READING", "09:01:09", unitValue=147)])
        with tempfile.TemporaryDirectory() as empty:
            self.poll(self.uploader(empty), [marker("BG_READING", "09:01:10", unitValue=147)])
        self.assertEqual(self.ns.posts, 1)

    def test_meal_and_bolus_a_second_apart_merge(self):
        up = self.uploader()
        items = up._build_treatments([meal("01:05:24", 8), bolus("01:05:25", 0.8)], {}, TZ)
        self.assertEqual([t["eventType"] for t in items], ["Meal Bolus"])
        self.assertEqual((items[0]["carbs"], items[0]["insulin"]), (8, 0.8))

    def test_auto_correction_is_not_merged_into_meal(self):
        up = self.uploader()
        items = up._build_treatments([meal("01:05:24", 8), bolus("01:05:25", 0.3, "AUTOCORRECTION")], {}, TZ)
        self.assertEqual(sorted(t["eventType"] for t in items), ["Carb Correction", "Correction Bolus"])

    def test_expired_sent_treatments_are_purged(self):
        up = self.uploader()
        up.sent_treatments = {"k": [[0, "2000-01-01T00:00:00+00:00"]]}
        up.purge_expired_cache()
        self.assertEqual(up.sent_treatments, {})


if __name__ == "__main__":
    unittest.main()
