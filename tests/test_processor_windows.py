import datetime as dt
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "processor"))

from windows import IntervalStats, percentile, window_of, window_score  # noqa: E402


class WindowTest(unittest.TestCase):
    def test_window_is_the_pickup_minute(self):
        self.assertEqual(window_of("2025-01-15T08:03:12"), "2025-01-15T08:03")
        self.assertEqual(window_of("2025-01-15T08:03:59"), "2025-01-15T08:03")

    def test_score_is_minutes_since_epoch_utc(self):
        self.assertEqual(window_score("1970-01-01T00:01"), 1)
        expected = int(dt.datetime(2025, 1, 15, 8, 3, tzinfo=dt.timezone.utc).timestamp()) // 60
        self.assertEqual(window_score("2025-01-15T08:03"), expected)

    def test_later_window_scores_higher(self):
        self.assertLess(window_score("2025-01-15T08:59"), window_score("2025-01-15T09:00"))


class PercentileTest(unittest.TestCase):
    def test_nearest_rank_on_1_to_100(self):
        values = list(range(1, 101))
        self.assertEqual([percentile(values, p) for p in (50, 95, 99)], [50, 95, 99])

    def test_nearest_rank_small_list(self):
        # n = 4: p50 -> rank 2, p95 -> rank ceil(3.8) = 4
        self.assertEqual(percentile([10, 20, 30, 40], 50), 20)
        self.assertEqual(percentile([10, 20, 30, 40], 95), 40)

    def test_empty(self):
        self.assertIsNone(percentile([], 50))


class IntervalStatsTest(unittest.TestCase):
    def test_duplicates_are_counted_but_not_timed(self):
        t = [0.0]
        stats = IntervalStats(clock=lambda: t[0])
        stats.add(100, True)
        stats.add(300, True)
        stats.add(999, False)
        t[0] = 2.0
        s = stats.snapshot()
        self.assertEqual((s["events"], s["duplicates"], s["rate_per_s"]), (3, 1, 1.5))
        self.assertEqual((s["wait_p50_ms"], s["wait_p99_ms"]), (100, 300))
        self.assertEqual(stats.snapshot()["events"], 0)  # snapshot starts a new interval


if __name__ == "__main__":
    unittest.main()
