"""Stretch goal: do the streaming counts add up to the MapReduce counts?

  python compare.py

Runs in the cluster (processor image, like run.py). Reads every one-minute window the processors
wrote to Redis, adds them up per pickup zone per hour, and compares that with the MapReduce report the
API serves (GET /report/hourly). Also sums the duplicates the processors skipped and, given EXPECTED (the
number of trips the replayer sent), the gaps: trips sent but never counted. Prints one COMPARE line.
Use it after replaying the whole day once into an empty Redis (see scripts/stretch_kill_test.sh).
"""
import json
import os
import urllib.request

import redis

import expcore


def main():
    r = redis.Redis(host=os.environ.get("REDIS_HOST", "redis"), port=6379, decode_responses=True)
    windows = {key[4:]: r.hgetall(key) for key in r.scan_iter("win:*", count=1000)}
    unique = sum(r.scard(key) for key in r.scan_iter("seen:*", count=1000))
    stats = [json.loads(x) for x in r.lrange("stats", 0, -1)]
    api = os.environ.get("API_URL", "http://api/report/hourly")
    with urllib.request.urlopen(api, timeout=60) as resp:
        rows = json.loads(resp.read().decode())["rows"]
    batch = {(row["zone"], row["hour"]): row["trips"] for row in rows}
    out = expcore.compare_counts(expcore.hourly_from_windows(windows), batch)
    expected = int(os.environ["EXPECTED"]) if os.environ.get("EXPECTED") else None
    out.update({"windows": len(windows), "sent": expected, "unique_trip_ids": unique,
                "gaps": None if expected is None else expected - unique,
                # A crashed pod's last 10-second stats line is lost, but the duplicates are skipped by the
                # partition's next owner, which reports them.
                "duplicates_skipped": sum(s["duplicates"] for s in stats),
                "diffs": out["diffs"][:20]})
    print("COMPARE " + json.dumps(out), flush=True)


if __name__ == "__main__":
    main()
