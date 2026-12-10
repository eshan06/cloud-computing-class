import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "lagmon"))

from lag import drained, make_sample, partition_lag, percentile, summarize  # noqa: E402


class PartitionLagTest(unittest.TestCase):
    def test_lag_is_newest_minus_committed(self):
        self.assertEqual(partition_lag(high=1000, committed=900), 100)

    def test_caught_up_partition_has_no_lag(self):
        self.assertEqual(partition_lag(high=1000, committed=1000), 0)

    def test_never_committed_counts_from_oldest_kept_message(self):
        self.assertEqual(partition_lag(high=1000, committed=-1001, low=400), 600)

    def test_lag_is_never_negative(self):
        self.assertEqual(partition_lag(high=10, committed=12), 0)


class SampleTest(unittest.TestCase):
    def test_sample_has_total_and_per_partition_lag(self):
        s = make_sample("e1-500-r1", 123, highs=[10, 20, 30], committed=[10, 15, -1001], lows=[0, 0, 5])
        self.assertEqual(s, {"run": "e1-500-r1", "t": 123, "lag": 30, "lag_p": [0, 5, 25]})


class DrainedTest(unittest.TestCase):
    def test_not_drained_before_any_lag(self):
        self.assertFalse(drained([0, 0, 0, 0]))

    def test_drained_after_three_zero_samples(self):
        self.assertFalse(drained([0, 50, 20, 0, 0]))
        self.assertTrue(drained([0, 50, 20, 0, 0, 0]))

    def test_new_lag_resets_drained(self):
        self.assertFalse(drained([50, 0, 0, 0, 10]))


class SummarizeTest(unittest.TestCase):
    def test_percentile_nearest_rank(self):
        self.assertEqual(percentile(list(range(1, 101)), 95), 95)
        self.assertIsNone(percentile([], 50))

    def test_summary_of_one_run(self):
        samples = [{"t": 0, "lag": 0}, {"t": 5000, "lag": 40}, {"t": 10000, "lag": 90},
                   {"t": 15000, "lag": 10}, {"t": 20000, "lag": 0}]
        s = summarize("e1-200-r1", 200, 4, samples, [300, 100, 400, 200])
        self.assertEqual(s["counted"], 4)
        self.assertEqual(s["max_lag"], 90)
        self.assertEqual(s["lag_seconds"], 10.0)
        self.assertEqual(s["wait_p50_ms"], 200)
        self.assertEqual(s["wait_p99_ms"], 400)


if __name__ == "__main__":
    unittest.main()
