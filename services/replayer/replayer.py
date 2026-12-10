"""CityFlow replayer.

  python replayer.py extract   copy one day of trips from the shared dataset into the raw bucket
  python replayer.py replay    publish that day to Kafka topic `trips`, one event per trip, at RATE events/s

Experiment runs set PROFILE instead of RATE/LIMIT, e.g. PROFILE="180:1000" (1,000 events/s for 180 s)
or "300:500,180:1500,300:500" (a rush-hour burst). The replayer then sends for as long as the profile
lasts, going round the day again if it runs out of trips; RUN_ID keeps the trip ids of every run unique.
START_AT_MS (epoch ms) makes the replayer pods of one run start sending at the same moment.

Settings come from environment variables (ConfigMap cityflow-config); KAFKA_PASS comes from Secret kafka-auth.
"""
import datetime as dt
import json
import os
import socket
import sys
import time

from events import TRIP_COLUMNS, Pacer, make_event, parse_profile

HOST = socket.gethostname()
DAY = os.environ.get("DAY", "2025-01-15")
DAY_OBJECT = "trips/%s.parquet" % DAY


def log(msg):
    print("[replayer %s] %s" % (HOST, msg), flush=True)


def object_storage():
    import oci

    config = oci.config.from_file(os.environ.get("OCI_CONFIG", "/etc/oci/config"))
    client = oci.object_storage.ObjectStorageClient(config)
    namespace = os.environ.get("OS_NAMESPACE") or client.get_namespace().data
    return client, namespace


def download(client, namespace, bucket, name, path):
    resp = client.get_object(namespace, bucket, name)
    with open(path, "wb") as f:
        for chunk in resp.data.raw.stream(1 << 20, decode_content=False):
            f.write(chunk)
    return os.path.getsize(path)


def extract():
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    client, ns = object_storage()
    src_bucket = os.environ["DATASETS_BUCKET"]
    src = os.environ["SOURCE_OBJECT"]
    size = download(client, ns, src_bucket, src, "/tmp/month.parquet")
    log("downloaded %s/%s (%.1f MB)" % (src_bucket, src, size / 1e6))

    table = pq.read_table("/tmp/month.parquet", columns=TRIP_COLUMNS)
    col = table["tpep_pickup_datetime"]
    start = dt.datetime.strptime(DAY, "%Y-%m-%d")
    end = start + dt.timedelta(days=1)
    mask = pc.and_(
        pc.greater_equal(col, pa.scalar(start, type=col.type)),
        pc.less(col, pa.scalar(end, type=col.type)),
    )
    day = table.filter(mask).sort_by("tpep_pickup_datetime")
    pq.write_table(day, "/tmp/day.parquet")

    raw_bucket = os.environ["RAW_BUCKET"]
    with open("/tmp/day.parquet", "rb") as f:
        client.put_object(ns, raw_bucket, DAY_OBJECT, f)
    log("extract: %d trips in the month, %d on %s -> %s/%s"
        % (table.num_rows, day.num_rows, DAY, raw_bucket, DAY_OBJECT))


def kafka_conf():
    conf = {
        "bootstrap.servers": os.environ["BOOTSTRAP"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_USER"],
        "sasl.password": os.environ["KAFKA_PASS"],
        "client.id": HOST,
    }
    for ca in ("/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt"):
        if os.path.exists(ca):
            conf["ssl.ca.location"] = ca
            break
    return conf


def send(producer, topic, event, on_delivery):
    value = json.dumps(event, separators=(",", ":"))
    while True:
        try:
            producer.produce(topic, key=str(event["pu_zone"]), value=value, on_delivery=on_delivery)
            break
        except BufferError:
            producer.poll(0.5)  # local queue full; let deliveries drain
    producer.poll(0)
    return value


def finish(producer, topic, sent, t0, failed):
    left = producer.flush(60)
    secs = time.time() - t0
    ok = sent - left - len(failed)
    log("produced %d/%d events to '%s' in %.1fs (%.0f events/s)%s"
        % (ok, sent, topic, secs, sent / secs if secs else 0,
           "; first error: %s" % failed[0] if failed else ""))
    if ok != sent:
        sys.exit(1)


def replay():
    import pyarrow.parquet as pq
    from confluent_kafka import Producer

    client, ns = object_storage()
    download(client, ns, os.environ["RAW_BUCKET"], DAY_OBJECT, "/tmp/day.parquet")
    rows = pq.read_table("/tmp/day.parquet", columns=TRIP_COLUMNS).to_pylist()

    topic = os.environ.get("TOPIC", "trips")
    offset = int(os.environ.get("OFFSET", "0"))
    profile = parse_profile(os.environ.get("PROFILE", ""))
    producer = Producer({**kafka_conf(), "linger.ms": 20, "acks": "all"})
    failed = []

    def on_delivery(err, _msg):
        if err is not None:
            failed.append(err)

    if profile:
        run = os.environ.get("RUN_ID", "")
        # An Indexed Job runs PARTS replayer pods side by side; each sends its own share of the rate
        # from its own part of the day, with its own trip ids.
        parts = int(os.environ.get("PARTS", "1"))
        index = int(os.environ.get("JOB_COMPLETION_INDEX", "0"))
        if parts > 1:
            run = "%s-p%d" % (run, index)
            offset += index * (len(rows) // parts)
        replay_profile(producer, topic, rows, offset, profile, run, on_delivery, failed)
        return

    rate = float(os.environ.get("RATE", "100"))
    limit = int(os.environ.get("LIMIT", "0"))
    end = offset + limit if limit > 0 else len(rows)
    rows = rows[offset:end]
    log("replaying %d trips of %s (rows %d..%d) to '%s' at %.0f events/s"
        % (len(rows), DAY, offset, offset + len(rows) - 1, topic, rate))

    pacer = Pacer(rate)
    t0 = time.time()
    for i, row in enumerate(rows, start=offset):
        value = send(producer, topic, make_event(row, DAY, i, time.time() * 1000), on_delivery)
        if i == offset or (i - offset + 1) % 1000 == 0:
            log("sent #%d %s" % (i - offset + 1, value))
        pacer.wait()
    finish(producer, topic, len(rows), t0, failed)


def replay_profile(producer, topic, rows, offset, profile, run, on_delivery, failed):
    """Send for the whole profile, one segment (seconds, events/s) after the other.

    Trip n of the run is row (offset + n) of the day, wrapping round at the end, with id
    <run>-<day>-<n>, so a run that sends more trips than one day holds still has unique ids.
    Each segment logs a SEGMENT line with its start and end time; the experiment analysis uses them.
    """
    log("run %r: profile %s to '%s', starting at row %d of %d"
        % (run, ",".join("%gs@%g/s" % seg for seg in profile), topic, offset, len(rows)))
    producer.list_topics(topic, timeout=30)  # connect before the start time, not after it
    start_at = float(os.environ.get("START_AT_MS", "0")) / 1000.0
    if start_at:
        late = time.time() - start_at
        if late < 0:
            time.sleep(-late)
        else:
            log("WARNING started %.1fs after START_AT_MS" % late)
    n = 0
    t0 = time.time()
    for k, (secs, rate) in enumerate(profile):
        pacer = Pacer(rate)
        start_ms = time.time() * 1000
        seg_end = time.monotonic() + secs
        next_log = time.monotonic() + 10
        sent = 0
        while time.monotonic() < seg_end:
            row = rows[(offset + n) % len(rows)]
            send(producer, topic, make_event(row, DAY, n, time.time() * 1000, run), on_delivery)
            n += 1
            sent += 1
            if time.monotonic() >= next_log:
                log("segment %d: sent %d so far (%.0f events/s)"
                    % (k, sent, sent * 1000.0 / (time.time() * 1000 - start_ms)))
                next_log += 10
            pacer.wait()
        end_ms = time.time() * 1000
        log("SEGMENT " + json.dumps({
            "run": run, "segment": k, "target_rate": rate, "sent": sent,
            "start_ms": int(start_ms), "end_ms": int(end_ms),
            "rate": round(sent * 1000.0 / max(end_ms - start_ms, 1), 1),
        }))
    finish(producer, topic, n, t0, failed)


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "extract":
        extract()
    elif mode == "replay":
        replay()
    else:
        print(__doc__)
        sys.exit(2)
