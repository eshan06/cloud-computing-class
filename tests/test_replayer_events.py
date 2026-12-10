import datetime as dt
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "replayer"))

from events import Pacer, make_event, parse_profile, trip_id  # noqa: E402

ROW = {
    "tpep_pickup_datetime": dt.datetime(2025, 1, 15, 8, 3, 12, 500000),
    "tpep_dropoff_datetime": dt.datetime(2025, 1, 15, 8, 19, 40),
    "PULocationID": 161,
    "DOLocationID": 237,
    "passenger_count": float("nan"),
    "trip_distance": 2.104,
    "fare_amount": 14.2,
    "total_amount": None,
}


class TripIdTest(unittest.TestCase):
    def test_matches_the_d1_event_example(self):
        # D1 section 5 shows trip 4213 of 2025-01-15 as "20250115-004213".
        self.assertEqual(trip_id("2025-01-15", 4213), "20250115-004213")

    def test_experiment_runs_get_their_own_ids(self):
        self.assertEqual(trip_id("2025-01-15", 4213, "e1-500-r1-p0"), "e1-500-r1-p0-20250115-0004213")
        self.assertNotEqual(trip_id("2025-01-15", 7, "e1-500-r1"), trip_id("2025-01-15", 7, "e1-500-r2"))


class ProfileTest(unittest.TestCase):
    def test_parse(self):
        self.assertEqual(parse_profile("240:500, 180:1500"), [(240.0, 500.0), (180.0, 1500.0)])
        self.assertEqual(parse_profile(""), [])

    def test_rejects_bad_segments(self):
        for bad in ("180", "180:0", "x:5", "-1:5"):
            with self.assertRaises(ValueError):
                parse_profile(bad)


class MakeEventTest(unittest.TestCase):
    def test_fields_and_null_handling(self):
        ev = make_event(ROW, "2025-01-15", 4213, 1796306731482.9)
        self.assertEqual(ev, {
            "trip_id": "20250115-004213",
            "pickup_ts": "2025-01-15T08:03:12",   # whole seconds, ISO "T" separator
            "dropoff_ts": "2025-01-15T08:19:40",
            "pu_zone": 161,
            "do_zone": 237,
            "passengers": 0,                       # NaN in the TLC data -> 0
            "distance_mi": 2.1,
            "fare": 14.2,
            "total": 0.0,                          # null in the TLC data -> 0
            "sent_at_ms": 1796306731482,
        })


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.slept = []

    def clock(self):
        return self.now

    def sleep(self, secs):
        self.slept.append(secs)
        self.now += secs


class PacerTest(unittest.TestCase):
    def test_ten_per_second_takes_one_second_for_ten_sends(self):
        fc = FakeClock()
        pacer = Pacer(10, clock=fc.clock, sleep=fc.sleep)
        for _ in range(10):
            pacer.wait()
        self.assertAlmostEqual(fc.now, 1.0)

    def test_slow_sends_are_not_slowed_down_further(self):
        fc = FakeClock()
        pacer = Pacer(10, clock=fc.clock, sleep=fc.sleep)
        fc.now = 0.5  # the first send itself took half a second
        pacer.wait()
        self.assertEqual(fc.slept, [])

    def test_rejects_non_positive_rate(self):
        with self.assertRaises(ValueError):
            Pacer(0)


if __name__ == "__main__":
    unittest.main()
