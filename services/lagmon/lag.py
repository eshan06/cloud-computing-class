"""Pure helpers for the lag monitor and the E1 summary: lag per partition, when a run has drained,
and the numbers we report for one run.

No third-party imports, so the unit tests run without Kafka or Redis.
"""
import math


def partition_lag(high, committed, low=0):
    """Messages waiting in one partition: the newest offset minus the group's committed offset.

    A partition the group has never committed (committed < 0) counts from its oldest kept message.
    """
    start = committed if committed >= 0 else low
    return max(high - start, 0)


def make_sample(run, t_ms, highs, committed, lows):
    """One lag sample: total lag and lag per partition, in partition order."""
    lags = [partition_lag(h, c, l) for h, c, l in zip(highs, committed, lows)]
    return {"run": run, "t": t_ms, "lag": sum(lags), "lag_p": lags}


def drained(lags, quiet=3):
    """True once the run has started (some lag above 0) and the last `quiet` samples are all 0."""
    if len(lags) < quiet or not any(lags):
        return False
    return all(lag == 0 for lag in lags[-quiet:])


def percentile(sorted_values, p):
    """Nearest-rank percentile of an already sorted list (None if empty)."""
    if not sorted_values:
        return None
    rank = max(1, math.ceil(p / 100.0 * len(sorted_values)))
    return sorted_values[rank - 1]


def summarize(run, rate, sent, samples, waits):
    """The numbers we report for one run, from its lag samples and its events' wait times (ms)."""
    waits = sorted(waits)
    lags = [s["lag"] for s in samples]
    busy = [s["t"] for s in samples if s["lag"] > 0]
    return {
        "run": run,
        "rate": rate,
        "sent": sent,
        "counted": len(waits),
        "max_lag": max(lags) if lags else None,
        "lag_seconds": round((busy[-1] - busy[0]) / 1000.0, 1) if busy else 0.0,
        "wait_p50_ms": percentile(waits, 50),
        "wait_p95_ms": percentile(waits, 95),
        "wait_p99_ms": percentile(waits, 99),
    }
