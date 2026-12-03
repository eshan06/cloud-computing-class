"""CityFlow replayer.

  python replayer.py extract   copy one day of trips from the shared dataset into the raw bucket
  python replayer.py replay    publish that day to Kafka topic `trips`, one event per trip, at RATE events/s

Settings come from environment variables (ConfigMap cityflow-config); KAFKA_PASS comes from Secret kafka-auth.
"""
import datetime as dt
import json
import os
import socket
import sys
import time

from events import TRIP_COLUMNS, Pacer, make_event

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


def replay():
    import pyarrow.parquet as pq
    from confluent_kafka import Producer

    client, ns = object_storage()
    download(client, ns, os.environ["RAW_BUCKET"], DAY_OBJECT, "/tmp/day.parquet")
    rows = pq.read_table("/tmp/day.parquet", columns=TRIP_COLUMNS).to_pylist()

    topic = os.environ.get("TOPIC", "trips")
    rate = float(os.environ.get("RATE", "100"))
    offset = int(os.environ.get("OFFSET", "0"))
    limit = int(os.environ.get("LIMIT", "0"))
    end = offset + limit if limit > 0 else len(rows)
    rows = rows[offset:end]
    log("replaying %d trips of %s (rows %d..%d) to '%s' at %.0f events/s"
        % (len(rows), DAY, offset, offset + len(rows) - 1, topic, rate))

    producer = Producer({**kafka_conf(), "linger.ms": 20, "acks": "all"})
    failed = []

    def on_delivery(err, _msg):
        if err is not None:
            failed.append(err)

    pacer = Pacer(rate)
    t0 = time.time()
    for i, row in enumerate(rows, start=offset):
        event = make_event(row, DAY, i, time.time() * 1000)
        value = json.dumps(event, separators=(",", ":"))
        while True:
            try:
                producer.produce(topic, key=str(event["pu_zone"]), value=value, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)  # local queue full; let deliveries drain
        producer.poll(0)
        if i == offset or (i - offset + 1) % 1000 == 0:
            log("sent #%d %s" % (i - offset + 1, value))
        pacer.wait()

    left = producer.flush(60)
    secs = time.time() - t0
    ok = len(rows) - left - len(failed)
    log("produced %d/%d events to '%s' in %.1fs (%.0f events/s)%s"
        % (ok, len(rows), topic, secs, len(rows) / secs if secs else 0,
           "; first error: %s" % failed[0] if failed else ""))
    if ok != len(rows):
        sys.exit(1)


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "extract":
        extract()
    elif mode == "replay":
        replay()
    else:
        print(__doc__)
        sys.exit(2)
