import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "experiments"))

import expcore  # noqa: E402


class PlanTest(unittest.TestCase):
    def cfg(self, **over):
        return dict(expcore.DEFAULTS, **over)

    def test_e1_is_ordered_round_by_round(self):
        runs = expcore.plan("e1", self.cfg(E1_RATES="500,1000", RUNS="2", STEP_S="180"))
        self.assertEqual([r["run"] for r in runs], ["e1-500-r1", "e1-1000-r1", "e1-500-r2", "e1-1000-r2"])
        self.assertEqual(runs[1]["profile"], [[180.0, 1000.0]])
        self.assertTrue(all(r["pods"] == 2 and not r["hpa"] for r in runs))

    def test_e2_fixed_pods_at_one_rate(self):
        runs = expcore.plan("e2", self.cfg(E2_PODS="1,6", E2_RATE="3000", RUNS="1", E2_STEP_S="120"))
        self.assertEqual([(r["run"], r["pods"], r["rate"]) for r in runs], [("e2-1p-r1", 1, 3000), ("e2-6p-r1", 6, 3000)])
        self.assertEqual(runs[0]["profile"], [[120.0, 3000.0]])

    def test_hpa_burst_profile(self):
        (run,) = expcore.plan("hpa", self.cfg(RUNS="1", HPA_BASE="1000", HPA_BURST_X="3",
                                               HPA_BASE_S="240", HPA_BURST_S="180", HPA_TAIL_S="420"))
        self.assertEqual(run["profile"], [[240.0, 1000.0], [180.0, 3000.0], [240.0, 1000.0]])
        self.assertTrue(run["hpa"])
        self.assertEqual((run["pods"], run["tail_s"]), (1, 420.0))

    def test_unknown_experiment(self):
        with self.assertRaises(ValueError):
            expcore.plan("e3", self.cfg())


class ReplayerSplitTest(unittest.TestCase):
    def test_parts_cover_the_peak_rate(self):
        self.assertEqual(expcore.replayer_parts(500, 2000), 1)
        self.assertEqual(expcore.replayer_parts(2000, 2000), 1)
        self.assertEqual(expcore.replayer_parts(3000, 2000), 2)

    def test_split_profile_and_spec(self):
        per_pod = expcore.split_profile([[240.0, 1000.0], [180.0, 3000.0]], 2)
        self.assertEqual(per_pod, [[240.0, 500.0], [180.0, 1500.0]])
        self.assertEqual(expcore.profile_spec(per_pod), "240:500,180:1500")


class LagTest(unittest.TestCase):
    def test_lag_is_high_minus_committed(self):
        lag = expcore.partition_lag({0: 100, 1: 50, 2: 7}, {0: 90, 1: 50, 2: -1001}, {0: 0, 1: 0, 2: 5})
        self.assertEqual(lag, {0: 10, 1: 0, 2: 2})  # partition 2 never committed: counts from the low mark

    def test_group_settled(self):
        self.assertTrue(expcore.group_settled({"a": {0, 1, 2}, "b": {3, 4, 5}}, 6, 2))
        self.assertFalse(expcore.group_settled({"a": {0, 1, 2}, "b": {3, 4}}, 6, 2))       # 5 unowned
        self.assertFalse(expcore.group_settled({"a": {0, 1, 2, 3}, "b": {3, 4, 5}}, 6, 2))  # 3 owned twice
        self.assertFalse(expcore.group_settled({"a": set(range(6))}, 6, 2))                # a pod missing
        self.assertFalse(expcore.group_settled({"a": set(range(6)), "b": set()}, 6, 2))    # b not joined yet
        self.assertTrue(expcore.group_settled({str(i): {i % 6} if i < 6 else set() for i in range(7)}, 6, 7))


class MathTest(unittest.TestCase):
    def test_percentile_nearest_rank(self):
        values = list(range(1, 101))
        self.assertEqual([expcore.percentile(values, p) for p in (50, 95, 99)], [50, 95, 99])
        self.assertIsNone(expcore.percentile([], 50))

    def test_cpu_quantities(self):
        self.assertEqual(expcore.cpu_millicores("250m"), 250)
        self.assertEqual(expcore.cpu_millicores("123456789n"), 123.456789)
        self.assertEqual(expcore.cpu_millicores("1500u"), 1.5)
        self.assertEqual(expcore.cpu_millicores("2"), 2000)

    def test_rate_between_uses_first_and_last_sample_inside(self):
        samples = [{"t": 0, "committed": 0}, {"t": 5000, "committed": 4000},
                   {"t": 10000, "committed": 9000}, {"t": 15000, "committed": 15000}]
        self.assertEqual(expcore.rate_between(samples, "committed", 5000, 15000), 1100.0)
        self.assertIsNone(expcore.rate_between(samples, "committed", 20000, 30000))


class CompareTest(unittest.TestCase):
    def test_windows_add_up_per_zone_and_hour(self):
        windows = {"2025-01-15T08:03": {"161": "2", "237": "1"}, "2025-01-15T08:59": {"161": "3"},
                   "2025-01-15T09:00": {"161": "1"}}
        self.assertEqual(expcore.hourly_from_windows(windows), {(161, 8): 5, (237, 8): 1, (161, 9): 1})

    def test_compare_reports_each_difference(self):
        out = expcore.compare_counts({(161, 8): 5, (237, 8): 1}, {(161, 8): 5, (237, 8): 2, (4, 0): 1})
        self.assertEqual((out["pairs"], out["pairs_equal"], out["stream_total"], out["batch_total"]), (3, 1, 6, 8))
        self.assertEqual(out["diffs"], [{"zone": 4, "hour": 0, "stream": 0, "batch": 1},
                                        {"zone": 237, "hour": 8, "stream": 1, "batch": 2}])


if __name__ == "__main__":
    unittest.main()
