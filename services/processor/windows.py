"""Pure helpers for the zone processor: one-minute windows and wait-time percentiles.

No third-party imports, so the unit tests run without Kafka or Redis.
"""
import calendar
import math
import time


def window_of(pickup_ts):
    """Pickup time -> its one-minute window, e.g. "2025-01-15T08:03:12" -> "2025-01-15T08:03"."""
    return pickup_ts[:16]


def window_score(window):
    """Window -> minutes since the Unix epoch (UTC), used as the sort score in Redis."""
    return calendar.timegm(time.strptime(window, "%Y-%m-%dT%H:%M")) // 60


def percentile(sorted_values, p):
    """Nearest-rank percentile of an already sorted list (None if empty)."""
    if not sorted_values:
        return None
    rank = max(1, math.ceil(p / 100.0 * len(sorted_values)))
    return sorted_values[rank - 1]


class IntervalStats:
    """Counts events, duplicates and wait times between two log lines."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.reset()

    def reset(self):
        self.started = self.clock()
        self.events = 0
        self.duplicates = 0
        self.waits = []

    def add(self, wait_ms, is_new):
        self.events += 1
        if is_new:
            self.waits.append(wait_ms)
        else:
            self.duplicates += 1

    def snapshot(self):
        """Summary of the interval so far, then start a new interval."""
        secs = max(self.clock() - self.started, 1e-9)
        waits = sorted(self.waits)
        out = {
            "events": self.events,
            "duplicates": self.duplicates,
            "rate_per_s": round(self.events / secs, 1),
            "wait_p50_ms": percentile(waits, 50),
            "wait_p95_ms": percentile(waits, 95),
            "wait_p99_ms": percentile(waits, 99),
        }
        self.reset()
        return out
