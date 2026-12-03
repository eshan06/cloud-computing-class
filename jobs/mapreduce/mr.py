"""Map and reduce functions for the CityFlow daily report.

Spark runs them in job.py; run_in_memory() applies the same functions without Spark,
so the unit tests check the logic on a small hand-worked sample.
"""
import math


def _fare(value):
    if value is None:
        return 0.0
    value = float(value)
    return 0.0 if math.isnan(value) else value


# (a) trips and average fare per pickup zone per hour
def map_zone_hour(row):
    """trip -> ((pickup zone, pickup hour), (1 trip, fare))"""
    return (int(row["PULocationID"]), row["tpep_pickup_datetime"].hour), (1, _fare(row["fare_amount"]))


def reduce_trips_fares(a, b):
    """add (trips, fare sum) pairs"""
    return a[0] + b[0], a[1] + b[1]


def finish_zone_hour(kv):
    (zone, hour), (trips, fare_sum) = kv
    return {"zone": zone, "hour": hour, "trips": trips, "avg_fare": round(fare_sum / trips, 2)}


# (b) most common pickup -> drop-off zone pairs
def map_route(row):
    """trip -> ((pickup zone, drop-off zone), 1)"""
    return (int(row["PULocationID"]), int(row["DOLocationID"])), 1


def reduce_sum(a, b):
    return a + b


def route_rank(kv):
    """sort key: most trips first, then lower zone ids"""
    (pu, do), trips = kv
    return -trips, pu, do


def finish_route(kv):
    (pu, do), trips = kv
    return {"pu_zone": pu, "do_zone": do, "trips": trips}


def _reduce_by_key(pairs, reduce_fn):
    out = {}
    for key, value in pairs:
        out[key] = reduce_fn(out[key], value) if key in out else value
    return out


def run_in_memory(rows, top_n=10):
    """Same map -> reduceByKey -> finish chain as job.py, on a Python list."""
    hourly = [finish_zone_hour(kv) for kv in _reduce_by_key(map(map_zone_hour, rows), reduce_trips_fares).items()]
    routes = sorted(_reduce_by_key(map(map_route, rows), reduce_sum).items(), key=route_rank)[:top_n]
    return sorted(hourly, key=lambda r: (r["zone"], r["hour"])), [finish_route(kv) for kv in routes]
