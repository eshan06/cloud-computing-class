import datetime as dt
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "jobs", "mapreduce"))

from mr import run_in_memory  # noqa: E402


def trip(pu, do, hh, mm, fare):
    return {"PULocationID": pu, "DOLocationID": do,
            "tpep_pickup_datetime": dt.datetime(2025, 1, 15, hh, mm), "fare_amount": fare}


# Five trips worked out by hand:
#   zone 161, hour 8: fares 10 and 20 -> 2 trips, avg 15.00
#   zone 161, hour 9: fare 15        -> 1 trip,  avg 15.00
#   zone 132, hour 8: fares 50, null -> 2 trips, avg 25.00 (null fare counts as 0)
#   routes: 132->161 x2, 161->237 x2, 161->236 x1
SAMPLE = [
    trip(161, 237, 8, 5, 10.0),
    trip(161, 237, 8, 40, 20.0),
    trip(161, 236, 9, 10, 15.0),
    trip(132, 161, 8, 0, 50.0),
    trip(132, 161, 8, 30, None),
]


class MapReduceTest(unittest.TestCase):
    def test_trips_and_average_fare_per_zone_per_hour(self):
        hourly, _ = run_in_memory(SAMPLE)
        self.assertEqual(hourly, [
            {"zone": 132, "hour": 8, "trips": 2, "avg_fare": 25.0},
            {"zone": 161, "hour": 8, "trips": 2, "avg_fare": 15.0},
            {"zone": 161, "hour": 9, "trips": 1, "avg_fare": 15.0},
        ])

    def test_top_routes_most_trips_first_ties_by_zone(self):
        _, routes = run_in_memory(SAMPLE, top_n=2)
        self.assertEqual(routes, [
            {"pu_zone": 132, "do_zone": 161, "trips": 2},
            {"pu_zone": 161, "do_zone": 237, "trips": 2},
        ])

    def test_total_trips_preserved(self):
        hourly, routes = run_in_memory(SAMPLE)
        self.assertEqual(sum(r["trips"] for r in hourly), 5)
        self.assertEqual(sum(r["trips"] for r in routes), 5)


if __name__ == "__main__":
    unittest.main()
