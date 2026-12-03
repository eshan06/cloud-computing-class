import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "api"))

from views import busiest_hours, parse_zone_lookup, top_zones  # noqa: E402

# First lines of the real taxi_zone_lookup.csv format
LOOKUP = '''"LocationID","Borough","Zone","service_zone"
132,"Queens","JFK Airport","Airports"
161,"Manhattan","Midtown Center","Yellow Zone"
237,"Manhattan","Upper East Side South","Yellow Zone"
'''


class ViewsTest(unittest.TestCase):
    def test_zone_lookup(self):
        names = parse_zone_lookup(LOOKUP)
        self.assertEqual(names[161], "Midtown Center, Manhattan")
        self.assertEqual(len(names), 3)

    def test_top_zones_from_redis_hash_strings(self):
        counts = {"161": "5", "237": "9", "132": "5"}  # Redis returns strings
        names = parse_zone_lookup(LOOKUP)
        self.assertEqual(top_zones(counts, names, n=2), [
            {"zone": 237, "name": "Upper East Side South, Manhattan", "trips": 9},
            {"zone": 132, "name": "JFK Airport, Queens", "trips": 5},  # tie with 161, lower id first
        ])

    def test_unknown_zone_name(self):
        self.assertEqual(top_zones({"264": 1}, {}, 1)[0]["name"], "unknown")

    def test_busiest_hours_sum_across_zones(self):
        hourly = [
            {"zone": 1, "hour": 8, "trips": 3, "avg_fare": 1.0},
            {"zone": 2, "hour": 8, "trips": 4, "avg_fare": 1.0},
            {"zone": 1, "hour": 17, "trips": 5, "avg_fare": 1.0},
            {"zone": 3, "hour": 9, "trips": 7, "avg_fare": 1.0},
        ]
        self.assertEqual(busiest_hours(hourly, 2), [{"hour": 8, "trips": 7}, {"hour": 9, "trips": 7}])


if __name__ == "__main__":
    unittest.main()
