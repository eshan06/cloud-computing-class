"""Pure helpers for the experiment runner (run.py) and the analysis (analyze.py).

No third-party imports, so the unit tests run without Kafka, Redis or Kubernetes.
"""
import math

# Settings of each experiment. run.py reads overrides from environment variables of the same name.
DEFAULTS = {
    "RUNS": "2",                       # runs per setting
    "STEP_S": "180",                   # seconds of sending per E1 run
    "E1_RATES": "2000,4000,6000,8000", # events/s, 2 processor pods, no HPA (1 pod takes ~3,000/s)
    "E1_PODS": "2",
    "E2_STEP_S": "120",                # seconds of sending per E2 run (1 pod then drains for minutes)
    "E2_RATE": "9000",                 # events/s, above what 2 pods can take
    "E2_PODS": "1,2,3,6",
    "HPA_CPU": "30",                   # HPA target, % of the 200m CPU request (see k8s/50-hpa.yaml)
    "HPA_BASE": "1500",                # events/s before and after the burst
    "HPA_BURST_X": "3",                # burst rate = HPA_BASE * HPA_BURST_X
    "HPA_BASE_S": "240",
    "HPA_BURST_S": "180",
    "HPA_TAIL_S": "420",               # keep watching after the replayer stops, to see the scale-down
    "CALIB_RATE": "6000",
    "CALIB_S": "90",
    "REPLAYER_MAX": "2500",            # events/s one replayer pod is asked to send at most
    "START_DELAY_S": "45",             # replayer pods start sending together, this long after the Job starts
}


def ints(text):
    return [int(x) for x in str(text).split(",") if x.strip()]


def replayer_parts(peak_rate, per_pod_max):
    """How many replayer pods a run needs so no pod is asked for more than per_pod_max events/s."""
    return max(1, int(math.ceil(float(peak_rate) / per_pod_max)))


def split_profile(profile, parts):
    """Profile of the whole run -> the profile each of `parts` replayer pods sends."""
    return [[secs, round(rate / float(parts), 3)] for secs, rate in profile]


def profile_spec(profile):
    """[[180, 500.0]] -> "180:500" (the replayer's PROFILE variable)."""
    return ",".join("%g:%g" % (secs, rate) for secs, rate in profile)


def plan(experiment, cfg):
    """List of runs for one experiment; cfg is DEFAULTS with the overrides applied.

    Runs are ordered round by round (every setting once, then every setting again) so a slow
    period of the cloud service affects all settings alike instead of one setting's two runs.
    """
    runs = int(cfg["RUNS"])
    step = float(cfg["STEP_S"])
    out = []
    if experiment == "e1":
        for r in range(1, runs + 1):
            for rate in ints(cfg["E1_RATES"]):
                out.append({"run": "e1-%d-r%d" % (rate, r), "experiment": "e1", "round": r,
                            "pods": int(cfg["E1_PODS"]), "hpa": False, "rate": rate,
                            "profile": [[step, float(rate)]], "tail_s": 0})
    elif experiment == "e2":
        rate = int(cfg["E2_RATE"])
        for r in range(1, runs + 1):
            for pods in ints(cfg["E2_PODS"]):
                out.append({"run": "e2-%dp-r%d" % (pods, r), "experiment": "e2", "round": r,
                            "pods": pods, "hpa": False, "rate": rate,
                            "profile": [[float(cfg["E2_STEP_S"]), float(rate)]], "tail_s": 0})
    elif experiment == "hpa":
        base = float(cfg["HPA_BASE"])
        burst = base * float(cfg["HPA_BURST_X"])
        for r in range(1, runs + 1):
            out.append({"run": "hpa-r%d" % r, "experiment": "hpa", "round": r,
                        "pods": 1, "hpa": True, "rate": base,
                        "profile": [[float(cfg["HPA_BASE_S"]), base], [float(cfg["HPA_BURST_S"]), burst],
                                    [float(cfg["HPA_BASE_S"]), base]],
                        "tail_s": float(cfg["HPA_TAIL_S"])})
    elif experiment == "calib":
        rate = float(cfg["CALIB_RATE"])
        for pods in (1, 2):
            out.append({"run": "calib-%dp" % pods, "experiment": "calib", "round": 1,
                        "pods": pods, "hpa": False, "rate": rate,
                        "profile": [[float(cfg["CALIB_S"]), rate]], "tail_s": 0})
    else:
        raise ValueError("unknown experiment %r (e1, e2, hpa or calib)" % experiment)
    return out


def partition_lag(high, committed, low):
    """Messages written to each partition but not yet committed by the consumer group.

    high, low: partition -> high / low watermark; committed: partition -> committed offset,
    negative when the group has never committed on that partition (then it starts at `low`).
    """
    out = {}
    for p, h in high.items():
        c = committed.get(p, -1)
        start = c if c is not None and c >= 0 else low.get(p, 0)
        out[p] = max(0, h - start)
    return out


def percentile(sorted_values, p):
    """Nearest-rank percentile of an already sorted list (None if empty); same rule as the processor."""
    if not sorted_values:
        return None
    rank = max(1, int(math.ceil(p / 100.0 * len(sorted_values))))
    return sorted_values[rank - 1]


def cpu_millicores(quantity):
    """Kubernetes CPU quantity -> millicores: "250m" -> 250, "123456789n" -> 123.5, "1" -> 1000."""
    q = str(quantity)
    if q.endswith("n"):
        return int(q[:-1]) / 1e6
    if q.endswith("u"):
        return int(q[:-1]) / 1e3
    if q.endswith("m"):
        return float(q[:-1])
    return float(q) * 1000


def group_settled(owned_by_pod, partitions, pods):
    """True when `pods` processors share all partitions, each partition owned exactly once,
    and (while there are no more pods than partitions) every pod owns at least one."""
    if len(owned_by_pod) != pods:
        return False
    if pods <= partitions and not all(owned_by_pod.values()):
        return False  # a pod that has not joined the group yet: another rebalance is coming
    seen = []
    for owned in owned_by_pod.values():
        seen.extend(owned)
    return sorted(seen) == list(range(partitions))


def rate_between(samples, key, t0, t1):
    """Average growth per second of samples[key] between times t0 and t1 (ms).

    Uses the first sample at or after t0 and the last at or before t1; None if fewer than two.
    For key "committed" this is the consumer group's throughput, for "high" the producers'.
    """
    inside = [s for s in samples if t0 <= s["t"] <= t1]
    if len(inside) < 2 or inside[-1]["t"] == inside[0]["t"]:
        return None
    a, b = inside[0], inside[-1]
    return (b[key] - a[key]) * 1000.0 / (b["t"] - a["t"])


def hourly_from_windows(windows):
    """Streaming counts {window "YYYY-MM-DDTHH:MM": {zone: trips}} -> {(zone, hour): trips}."""
    out = {}
    for window, counts in windows.items():
        hour = int(window[11:13])
        for zone, trips in counts.items():
            key = (int(zone), hour)
            out[key] = out.get(key, 0) + int(trips)
    return out


def compare_counts(stream, batch):
    """Compare two {(zone, hour): trips} maps; returns totals and every (zone, hour) that differs."""
    keys = sorted(set(stream) | set(batch))
    diffs = [{"zone": z, "hour": h, "stream": stream.get((z, h), 0), "batch": batch.get((z, h), 0)}
             for z, h in keys if stream.get((z, h), 0) != batch.get((z, h), 0)]
    return {"pairs": len(keys), "pairs_equal": len(keys) - len(diffs),
            "stream_total": sum(stream.values()), "batch_total": sum(batch.values()), "diffs": diffs}
