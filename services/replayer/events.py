"""Pure helpers for the replayer: trip row -> Kafka event, and send pacing.

No third-party imports, so the unit tests run without Kafka, pyarrow or OCI.
"""
import math
import time

# Columns the replayer reads from the TLC yellow-taxi Parquet files.
TRIP_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "total_amount",
]


def trip_id(day, index):
    """Stable id for the index-th trip of a day, e.g. ("2025-01-15", 4213) -> "20250115-004213"."""
    return "%s-%06d" % (day.replace("-", ""), index)


def _iso(ts):
    """Datetime (or ISO string) -> "YYYY-MM-DDTHH:MM:SS", whole seconds."""
    if hasattr(ts, "strftime"):
        return ts.strftime("%Y-%m-%dT%H:%M:%S")
    return str(ts).replace(" ", "T")[:19]


def _num(value, default=0.0):
    """TLC columns can be null or NaN; treat both as the default."""
    if value is None:
        return default
    value = float(value)
    return default if math.isnan(value) else value


def make_event(row, day, index, sent_at_ms):
    """One trip row (dict of TRIP_COLUMNS) -> the JSON-ready event published to `trips`."""
    return {
        "trip_id": trip_id(day, index),
        "pickup_ts": _iso(row["tpep_pickup_datetime"]),
        "dropoff_ts": _iso(row["tpep_dropoff_datetime"]),
        "pu_zone": int(row["PULocationID"]),
        "do_zone": int(row["DOLocationID"]),
        "passengers": int(_num(row["passenger_count"])),
        "distance_mi": round(_num(row["trip_distance"]), 2),
        "fare": round(_num(row["fare_amount"]), 2),
        "total": round(_num(row["total_amount"]), 2),
        "sent_at_ms": int(sent_at_ms),
    }


class Pacer:
    """Keeps a fixed send rate: send number n goes out no earlier than start + n / rate seconds.

    Pacing against the start time (instead of sleeping 1/rate after every send) stops
    small sleep overshoots from adding up, so the average rate stays on target.
    """

    def __init__(self, rate, clock=time.monotonic, sleep=time.sleep):
        if rate <= 0:
            raise ValueError("rate must be positive")
        self.rate = float(rate)
        self.clock = clock
        self.sleep = sleep
        self.start = clock()
        self.sent = 0

    def wait(self):
        self.sent += 1
        delay = self.start + self.sent / self.rate - self.clock()
        if delay > 0:
            self.sleep(delay)
