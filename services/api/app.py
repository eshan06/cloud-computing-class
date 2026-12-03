"""CityFlow API.

  GET /healthz          Redis reachable (readiness probe)
  GET /zones/live       busiest 10 pickup zones in the latest one-minute window   (streaming result)
  GET /zones/{id}       one zone's trips in the 15 most recent windows            (streaming result)
  GET /report/hourly    trips and average fare per zone per hour, ?zone= filter  (MapReduce result)
  GET /report/routes    10 most common pickup -> drop-off zone pairs             (MapReduce result)
  GET /overview         both results in one response
"""
import json
import os
import time

import redis
from fastapi import FastAPI, HTTPException

from views import busiest_hours, parse_zone_lookup, top_zones

RESULTS_TTL_S = 60

app = FastAPI(title="CityFlow API")
r = redis.Redis(host=os.environ.get("REDIS_HOST", "redis"), port=6379, decode_responses=True)
_cache = {}


def _object_storage():
    if "os" not in _cache:
        import oci

        config = oci.config.from_file(os.environ.get("OCI_CONFIG", "/etc/oci/config"))
        client = oci.object_storage.ObjectStorageClient(config)
        _cache["os"] = (client, os.environ.get("OS_NAMESPACE") or client.get_namespace().data)
    return _cache["os"]


def _get_text(bucket, name):
    client, ns = _object_storage()
    return client.get_object(ns, bucket, name).data.content.decode("utf-8")


def zone_names():
    if "names" not in _cache:
        try:
            _cache["names"] = parse_zone_lookup(
                _get_text(os.environ["DATASETS_BUCKET"], "nyc-tlc/taxi_zone_lookup.csv"))
        except Exception as e:  # names are a nicety; counts still work without them
            print("zone lookup unavailable: %s" % e, flush=True)
            return {}
    return _cache["names"]


def result(name):
    """MapReduce output object, cached for RESULTS_TTL_S seconds."""
    hit = _cache.get(name)
    if hit and time.time() - hit[0] < RESULTS_TTL_S:
        return hit[1]
    prefix = os.environ.get("RESULTS_PREFIX", "cityflow/2025-01-15")
    try:
        data = json.loads(_get_text(os.environ["RESULTS_BUCKET"], "%s/%s.json" % (prefix, name)))
    except Exception as e:
        raise HTTPException(503, "MapReduce result %s/%s.json not available: %s" % (prefix, name, e))
    _cache[name] = (time.time(), data)
    return data


@app.get("/healthz")
def healthz():
    try:
        r.ping()
    except redis.RedisError as e:
        raise HTTPException(503, "redis: %s" % e)
    return {"ok": True}


@app.get("/zones/live")
def zones_live():
    latest = r.zrevrange("windows", 0, 0)
    if not latest:
        return {"window": None, "total_trips": 0, "zones": []}
    counts = r.hgetall("win:" + latest[0])
    return {
        "window": latest[0],
        "total_trips": sum(int(c) for c in counts.values()),
        "zones": top_zones(counts, zone_names(), 10),
    }


@app.get("/zones/{zone_id}")
def zone_history(zone_id: int):
    windows = r.zrevrange("windows", 0, 14)
    pipe = r.pipeline(transaction=False)
    for w in windows:
        pipe.hget("win:" + w, str(zone_id))
    counts = pipe.execute()
    return {
        "zone": zone_id,
        "name": zone_names().get(zone_id, "unknown"),
        "windows": [{"window": w, "trips": int(c or 0)} for w, c in zip(windows, counts)],
    }


@app.get("/report/hourly")
def report_hourly(zone: int = None):
    rows = result("hourly")
    if zone is not None:
        rows = [row for row in rows if row["zone"] == zone]
    return {"day": os.environ.get("DAY"), "rows": rows}


@app.get("/report/routes")
def report_routes():
    names = zone_names()
    return {
        "day": os.environ.get("DAY"),
        "routes": [dict(row, pu_name=names.get(row["pu_zone"], "unknown"),
                        do_name=names.get(row["do_zone"], "unknown")) for row in result("routes")],
    }


@app.get("/overview")
def overview():
    return {
        "live": zones_live(),
        "report": {
            "day": os.environ.get("DAY"),
            "busiest_hours": busiest_hours(result("hourly"), 5),
            "top_routes": report_routes()["routes"][:5],
        },
    }
