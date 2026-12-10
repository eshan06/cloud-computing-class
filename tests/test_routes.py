"""Tests for the routes report: the map and reduce steps in jobs/mapreduce/mr.py
and the GET /report/routes endpoint in services/api/app.py.

The API tests run without FastAPI, Redis or OCI installed (CI has none of them):
_load_api() puts small stand-ins for fastapi and redis in sys.modules while it
imports app.py, and the tests replace zone_names() and the Object Storage read.
"""
import datetime as dt
import importlib.util
import itertools
import os
import random
import sys
import types
import unittest
from unittest import mock

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "jobs", "mapreduce"))
sys.path.insert(0, os.path.join(ROOT, "services", "api"))

from mr import (_reduce_by_key, finish_route, map_route, reduce_sum,  # noqa: E402
                route_rank, run_in_memory)


def trip(pu, do, hh=8, mm=0, fare=10.0):
    return {"PULocationID": pu, "DOLocationID": do,
            "tpep_pickup_datetime": dt.datetime(2025, 1, 15, hh, mm), "fare_amount": fare}


def trips(pu, do, n):
    return [trip(pu, do, mm=i % 60) for i in range(n)]


# Twelve trips worked out by hand:
#   161->237 x4, 132->161 x3, 237->161 x3 (the reverse trip is its own route),
#   161->161 x1 (same zone), 48->68 x1
#   ranked: 161->237 (4), 132->161 (3), 237->161 (3), 48->68 (1), 161->161 (1)
SAMPLE = (trips(161, 237, 4) + trips(132, 161, 3) + trips(237, 161, 3)
          + trips(161, 161, 1) + trips(48, 68, 1))

SAMPLE_ROUTES = [
    {"pu_zone": 161, "do_zone": 237, "trips": 4},
    {"pu_zone": 132, "do_zone": 161, "trips": 3},
    {"pu_zone": 237, "do_zone": 161, "trips": 3},
    {"pu_zone": 48, "do_zone": 68, "trips": 1},
    {"pu_zone": 161, "do_zone": 161, "trips": 1},
]


def routes_of(rows, top_n=10):
    return run_in_memory(rows, top_n=top_n)[1]


class MapRouteTest(unittest.TestCase):
    def test_key_is_pickup_then_dropoff_and_value_is_one(self):
        self.assertEqual(map_route(trip(161, 237)), ((161, 237), 1))

    def test_zone_ids_become_ints(self):
        # Parquet can hand back numpy ints, floats or strings; the key must always be (int, int)
        for pu, do in [("161", "237"), (161.0, 237.0)]:
            key, _ = map_route(trip(pu, do))
            self.assertEqual(key, (161, 237))
            self.assertTrue(all(type(z) is int for z in key))

    def test_fare_and_time_do_not_matter(self):
        a = map_route(trip(132, 161, hh=0, fare=None))
        b = map_route(trip(132, 161, hh=23, mm=59, fare=99.5))
        self.assertEqual(a, b)

    def test_direction_matters(self):
        self.assertNotEqual(map_route(trip(161, 237))[0], map_route(trip(237, 161))[0])

    def test_same_pickup_and_dropoff_zone(self):
        self.assertEqual(map_route(trip(161, 161)), ((161, 161), 1))

    def test_extra_columns_are_ignored(self):
        row = dict(trip(1, 2), passenger_count=3, trip_distance=4.2)
        self.assertEqual(map_route(row), ((1, 2), 1))


class ReduceSumTest(unittest.TestCase):
    def test_adds(self):
        self.assertEqual(reduce_sum(3, 4), 7)

    def test_order_and_grouping_do_not_matter(self):
        # Spark combines partial counts in any order, so the reduce must be
        # commutative and associative for the counts to be right
        for a, b, c in itertools.product([0, 1, 5, 1000], repeat=3):
            self.assertEqual(reduce_sum(a, b), reduce_sum(b, a))
            self.assertEqual(reduce_sum(reduce_sum(a, b), c), reduce_sum(a, reduce_sum(b, c)))

    def test_reduce_by_key_counts_each_route(self):
        counts = _reduce_by_key(map(map_route, SAMPLE), reduce_sum)
        self.assertEqual(counts, {(161, 237): 4, (132, 161): 3, (237, 161): 3,
                                  (161, 161): 1, (48, 68): 1})


class RouteRankTest(unittest.TestCase):
    def test_most_trips_first(self):
        kvs = [((1, 2), 5), ((3, 4), 9), ((5, 6), 7)]
        self.assertEqual([t for _, t in sorted(kvs, key=route_rank)], [9, 7, 5])

    def test_ties_by_lower_pickup_zone_then_lower_dropoff_zone(self):
        kvs = [((161, 237), 2), ((132, 236), 2), ((132, 161), 2), ((48, 999), 2)]
        self.assertEqual([k for k, _ in sorted(kvs, key=route_rank)],
                         [(48, 999), (132, 161), (132, 236), (161, 237)])

    def test_trips_outrank_zone_ids(self):
        kvs = [((1, 1), 1), ((265, 265), 2)]
        self.assertEqual(sorted(kvs, key=route_rank)[0][0], (265, 265))

    def test_rank_is_a_total_order(self):
        # Two different routes never get the same key, so the top 10 cannot depend on input order
        kvs = [((pu, do), t) for pu in range(1, 6) for do in range(1, 6) for t in (1, 2)]
        keys = [route_rank(kv) for kv in kvs]
        self.assertEqual(len(set(keys)), len(keys))


class FinishRouteTest(unittest.TestCase):
    def test_shape_matches_routes_json(self):
        self.assertEqual(finish_route(((132, 161), 7)), {"pu_zone": 132, "do_zone": 161, "trips": 7})


class RunInMemoryRoutesTest(unittest.TestCase):
    def test_hand_worked_sample(self):
        self.assertEqual(routes_of(SAMPLE), SAMPLE_ROUTES)

    def test_top_n_keeps_the_busiest(self):
        self.assertEqual(routes_of(SAMPLE, top_n=3), SAMPLE_ROUTES[:3])

    def test_top_n_larger_than_number_of_routes(self):
        self.assertEqual(routes_of(SAMPLE, top_n=100), SAMPLE_ROUTES)

    def test_default_is_top_ten(self):
        rows = [trip(pu, pu + 1) for pu in range(1, 16) for _ in range(pu)]  # 15 routes, 1..15 trips
        routes = routes_of(rows)
        self.assertEqual(len(routes), 10)
        self.assertEqual([r["trips"] for r in routes], list(range(15, 5, -1)))

    def test_top_n_zero(self):
        self.assertEqual(routes_of(SAMPLE, top_n=0), [])

    def test_no_trips(self):
        self.assertEqual(run_in_memory([]), ([], []))

    def test_single_trip(self):
        self.assertEqual(routes_of([trip(43, 236)]), [{"pu_zone": 43, "do_zone": 236, "trips": 1}])

    def test_input_order_does_not_change_the_result(self):
        rows = list(SAMPLE)
        rng = random.Random(4218)
        for _ in range(20):
            rng.shuffle(rows)
            self.assertEqual(routes_of(rows), SAMPLE_ROUTES)

    def test_cut_at_top_n_breaks_ties_by_zone(self):
        # Four routes tie at 2 trips but only 2 places are left after the leader
        rows = trips(10, 20, 5) + trips(40, 1, 2) + trips(30, 9, 2) + trips(30, 2, 2) + trips(50, 1, 2)
        self.assertEqual(routes_of(rows, top_n=3), [
            {"pu_zone": 10, "do_zone": 20, "trips": 5},
            {"pu_zone": 30, "do_zone": 2, "trips": 2},
            {"pu_zone": 30, "do_zone": 9, "trips": 2},
        ])

    def test_route_counts_add_up_when_every_route_fits(self):
        _, routes = run_in_memory(SAMPLE, top_n=100)
        self.assertEqual(sum(r["trips"] for r in routes), len(SAMPLE))

    def test_hourly_and_routes_count_the_same_trips(self):
        hourly, routes = run_in_memory(SAMPLE, top_n=100)
        self.assertEqual(sum(r["trips"] for r in hourly), sum(r["trips"] for r in routes))

    def test_partitioned_reduce_matches_single_reduce(self):
        # What Spark does: reduce each partition, then merge the partial counts
        rng = random.Random(7)
        rows = [trip(rng.randint(1, 8), rng.randint(1, 8)) for _ in range(500)]
        whole = _reduce_by_key(map(map_route, rows), reduce_sum)
        for parts in (2, 3, 6):
            partials = [_reduce_by_key(map(map_route, rows[i::parts]), reduce_sum) for i in range(parts)]
            merged = _reduce_by_key((kv for p in partials for kv in p.items()), reduce_sum)
            self.assertEqual(merged, whole)


# ---- GET /report/routes ---------------------------------------------------

class _HTTPException(Exception):
    def __init__(self, status_code, detail=None):
        super().__init__(status_code, detail)
        self.status_code = status_code
        self.detail = detail


class _FastAPI:
    def __init__(self, **kwargs):
        pass

    def get(self, path):
        return lambda fn: fn


def _load_api():
    """Import services/api/app.py with stand-ins for fastapi and redis."""
    fastapi = types.ModuleType("fastapi")
    fastapi.FastAPI, fastapi.HTTPException = _FastAPI, _HTTPException
    redis = types.ModuleType("redis")
    redis.Redis = mock.MagicMock
    redis.RedisError = type("RedisError", (Exception,), {})
    path = os.path.join(ROOT, "services", "api", "app.py")
    spec = importlib.util.spec_from_file_location("cityflow_api", path)
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {"fastapi": fastapi, "redis": redis}):
        spec.loader.exec_module(module)
    return module


ROUTES_JSON = [
    {"pu_zone": 132, "do_zone": 161, "trips": 120},
    {"pu_zone": 161, "do_zone": 237, "trips": 95},
    {"pu_zone": 264, "do_zone": 264, "trips": 40},
]
NAMES = {132: "JFK Airport, Queens", 161: "Midtown Center, Manhattan",
         237: "Upper East Side South, Manhattan"}


class ReportRoutesEndpointTest(unittest.TestCase):
    def setUp(self):
        self.api = _load_api()
        self.api._cache["routes"] = (float("inf"), ROUTES_JSON)  # never expires
        names = mock.patch.object(self.api, "zone_names", return_value=NAMES)
        names.start()
        self.addCleanup(names.stop)

    def test_adds_zone_names(self):
        first = self.api.report_routes()["routes"][0]
        self.assertEqual(first, {"pu_zone": 132, "do_zone": 161, "trips": 120,
                                 "pu_name": "JFK Airport, Queens",
                                 "do_name": "Midtown Center, Manhattan"})

    def test_keeps_mapreduce_order_and_counts(self):
        routes = self.api.report_routes()["routes"]
        self.assertEqual([(r["pu_zone"], r["do_zone"], r["trips"]) for r in routes],
                         [(r["pu_zone"], r["do_zone"], r["trips"]) for r in ROUTES_JSON])

    def test_unknown_zone_names(self):
        last = self.api.report_routes()["routes"][-1]
        self.assertEqual((last["pu_name"], last["do_name"]), ("unknown", "unknown"))

    def test_works_without_the_zone_lookup(self):
        with mock.patch.object(self.api, "zone_names", return_value={}):
            routes = self.api.report_routes()["routes"]
        self.assertTrue(all(r["pu_name"] == r["do_name"] == "unknown" for r in routes))

    def test_does_not_change_the_cached_result(self):
        self.api.report_routes()
        self.assertNotIn("pu_name", ROUTES_JSON[0])

    def test_day_comes_from_the_environment(self):
        with mock.patch.dict(os.environ, {"DAY": "2025-01-15"}):
            self.assertEqual(self.api.report_routes()["day"], "2025-01-15")

    def test_output_of_run_in_memory_is_served_unchanged(self):
        self.api._cache["routes"] = (float("inf"), routes_of(SAMPLE))
        served = [{k: r[k] for k in ("pu_zone", "do_zone", "trips")}
                  for r in self.api.report_routes()["routes"]]
        self.assertEqual(served, SAMPLE_ROUTES)

    def test_overview_shows_the_top_five_routes(self):
        many = [{"pu_zone": z, "do_zone": z + 1, "trips": 100 - z} for z in range(1, 9)]
        self.api._cache["routes"] = (float("inf"), many)
        self.api._cache["hourly"] = (float("inf"), [{"zone": 1, "hour": 8, "trips": 3, "avg_fare": 1.0}])
        with mock.patch.object(self.api, "zones_live", return_value={}):
            top = self.api.overview()["report"]["top_routes"]
        self.assertEqual([r["pu_zone"] for r in top], [1, 2, 3, 4, 5])


class ResultCacheTest(unittest.TestCase):
    def setUp(self):
        self.api = _load_api()
        env = mock.patch.dict(os.environ, {"RESULTS_BUCKET": "results",
                                           "RESULTS_PREFIX": "cityflow/2025-01-15"})
        env.start()
        self.addCleanup(env.stop)

    def test_reads_routes_json_under_the_prefix(self):
        with mock.patch.object(self.api, "_get_text", return_value="[]") as get:
            self.assertEqual(self.api.result("routes"), [])
        get.assert_called_once_with("results", "cityflow/2025-01-15/routes.json")

    def test_second_read_within_ttl_uses_the_cache(self):
        with mock.patch.object(self.api, "_get_text", return_value="[]") as get:
            self.api.result("routes")
            self.api.result("routes")
        self.assertEqual(get.call_count, 1)

    def test_reads_again_after_ttl(self):
        with mock.patch.object(self.api, "_get_text", return_value="[]") as get, \
                mock.patch.object(self.api.time, "time", side_effect=[0, self.api.RESULTS_TTL_S + 1, 0]):
            self.api.result("routes")
            self.api.result("routes")
        self.assertEqual(get.call_count, 2)

    def test_missing_result_is_a_503(self):
        with mock.patch.object(self.api, "_get_text", side_effect=RuntimeError("404 object not found")):
            with self.assertRaises(_HTTPException) as err:
                self.api.result("routes")
        self.assertEqual(err.exception.status_code, 503)
        self.assertIn("routes.json", err.exception.detail)

    def test_failed_read_is_not_cached(self):
        with mock.patch.object(self.api, "_get_text", side_effect=RuntimeError("down")):
            with self.assertRaises(_HTTPException):
                self.api.result("routes")
        self.assertNotIn("routes", self.api._cache)


if __name__ == "__main__":
    unittest.main()
