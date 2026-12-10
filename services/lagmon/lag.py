import math


def partition_lag(high, committed, low=0):
    # a partition the group never committed starts at its oldest message
    if committed < 0:
        committed = low
    lag = high - committed
    if lag < 0:
        lag = 0
    return lag


def make_sample(run, t_ms, highs, committed, lows):
    lags = []
    for i in range(len(highs)):
        lags.append(partition_lag(highs[i], committed[i], lows[i]))
    return {"run": run, "t": t_ms, "lag": sum(lags), "lag_p": lags}


def drained(lags, quiet=3):
    # done once there was some lag and the last few samples are all zero
    if len(lags) < quiet or max(lags) == 0:
        return False
    for lag in lags[-quiet:]:
        if lag != 0:
            return False
    return True


def percentile(values, p):
    if len(values) == 0:
        return None
    rank = math.ceil(p / 100 * len(values))
    if rank < 1:
        rank = 1
    return values[rank - 1]


def summarize(run, rate, sent, samples, waits):
    waits = sorted(waits)
    lags = [s["lag"] for s in samples]
    busy_times = [s["t"] for s in samples if s["lag"] > 0]

    max_lag = None
    if len(lags) > 0:
        max_lag = max(lags)

    lag_seconds = 0.0
    if len(busy_times) > 0:
        lag_seconds = round((busy_times[-1] - busy_times[0]) / 1000, 1)

    return {
        "run": run,
        "rate": rate,
        "sent": sent,
        "counted": len(waits),
        "max_lag": max_lag,
        "lag_seconds": lag_seconds,
        "wait_p50_ms": percentile(waits, 50),
        "wait_p95_ms": percentile(waits, 95),
        "wait_p99_ms": percentile(waits, 99),
    }
