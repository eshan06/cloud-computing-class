"""CityFlow MapReduce job (Spark local mode, run as a Kubernetes Job).

Input:  <RAW_BUCKET>/trips/<DAY>.parquet  (the same day the replayer streams)
Output: <RESULTS_BUCKET>/<RESULTS_PREFIX>/hourly.json  trips and average fare per zone per hour
        <RESULTS_BUCKET>/<RESULTS_PREFIX>/routes.json  10 most common pickup -> drop-off pairs
"""
import json
import os
import time

import oci
from pyspark.sql import SparkSession

from mr import (finish_route, finish_zone_hour, map_route, map_zone_hour,
                reduce_sum, reduce_trips_fares, route_rank)

DAY = os.environ.get("DAY", "2025-01-15")


def log(msg):
    print("[mapreduce] %s" % msg, flush=True)


def main():
    config = oci.config.from_file(os.environ.get("OCI_CONFIG", "/etc/oci/config"))
    client = oci.object_storage.ObjectStorageClient(config)
    ns = os.environ.get("OS_NAMESPACE") or client.get_namespace().data
    raw_bucket = os.environ["RAW_BUCKET"]
    src = "trips/%s.parquet" % DAY

    resp = client.get_object(ns, raw_bucket, src)
    with open("/tmp/day.parquet", "wb") as f:
        for chunk in resp.data.raw.stream(1 << 20, decode_content=False):
            f.write(chunk)
    log("input %s/%s (%.1f MB)" % (raw_bucket, src, os.path.getsize("/tmp/day.parquet") / 1e6))

    t0 = time.time()
    spark = SparkSession.builder.master("local[*]").appName("cityflow-mapreduce").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    trips = spark.read.parquet("/tmp/day.parquet") \
        .select("tpep_pickup_datetime", "PULocationID", "DOLocationID", "fare_amount").rdd.cache()

    hourly = trips.map(map_zone_hour).reduceByKey(reduce_trips_fares).map(finish_zone_hour).collect()
    hourly.sort(key=lambda r: (r["zone"], r["hour"]))
    routes = [finish_route(kv) for kv in
              trips.map(map_route).reduceByKey(reduce_sum).takeOrdered(10, key=route_rank)]
    n_trips = trips.count()
    spark.stop()
    log("%d trips -> %d (zone, hour) rows and top %d routes in %.1fs"
        % (n_trips, len(hourly), len(routes), time.time() - t0))

    results_bucket = os.environ["RESULTS_BUCKET"]
    prefix = os.environ.get("RESULTS_PREFIX", "cityflow/%s" % DAY)
    for name, data in (("hourly", hourly), ("routes", routes)):
        body = json.dumps(data, indent=1).encode()
        client.put_object(ns, results_bucket, "%s/%s.json" % (prefix, name), body,
                          content_type="application/json")
        log("wrote %s/%s/%s.json (%d bytes)" % (results_bucket, prefix, name, len(body)))
    log("top routes: %s" % json.dumps(routes[:3]))


if __name__ == "__main__":
    main()
