"""CityFlow zone processor.

Reads topic `trips` in consumer group `zone-processor`, counts trips per pickup zone in
one-minute windows of pickup time and keeps the counts in Redis:

  win:<window>   hash  zone id -> trips          (e.g. win:2025-01-15T08:03)
  seen:<window>  set   trip ids already counted  (skips replays after a restart)
  windows        zset  window -> minutes since epoch
  wait_ms        list  recent event wait times (now - sent_at_ms), newest first

Offsets are committed only after the Redis writes succeed, so delivery is at-least-once;
the seen:<window> set makes a replayed event a no-op, and the processor counts those duplicates.
"""
import json
import os
import signal
import socket
import time

import redis
from confluent_kafka import Consumer

from windows import IntervalStats, window_of, window_score

HOST = socket.gethostname()
TTL_S = 2 * 24 * 3600
STATS_EVERY_S = 10
LOG_FIRST = int(os.environ.get("LOG_FIRST", "20"))
LOG_EVERY = int(os.environ.get("LOG_EVERY", "500"))

# Count a trip only the first time its id is seen in its window.
COUNT_ONCE = """
local added = redis.call('SADD', KEYS[1], ARGV[1])
if added == 1 then
  redis.call('HINCRBY', KEYS[2], ARGV[2], 1)
  redis.call('EXPIRE', KEYS[1], ARGV[4])
  redis.call('EXPIRE', KEYS[2], ARGV[4])
  redis.call('ZADD', KEYS[3], ARGV[3], ARGV[5])
end
return added
"""


def log(msg):
    print("[processor %s] %s" % (HOST, msg), flush=True)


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


def main():
    topic = os.environ.get("TOPIC", "trips")
    group = os.environ.get("GROUP", "zone-processor")
    r = redis.Redis(host=os.environ.get("REDIS_HOST", "redis"), port=6379, decode_responses=True)
    count_once = r.register_script(COUNT_ONCE)

    consumer = Consumer({
        **kafka_conf(),
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(
        [topic],
        on_assign=lambda _c, parts: log("assigned partitions %s" % sorted(p.partition for p in parts)),
        on_revoke=lambda _c, parts: log("revoked partitions %s" % sorted(p.partition for p in parts)),
    )
    log("consuming '%s' as group '%s', Redis at %s" % (topic, group, r.connection_pool.connection_kwargs["host"]))

    running = [True]
    signal.signal(signal.SIGTERM, lambda *_: running.__setitem__(0, False))

    stats = IntervalStats()
    last_stats = time.monotonic()
    total = 0
    try:
        while running[0]:
            msgs = consumer.consume(num_messages=500, timeout=1.0)
            batch = []
            pipe = r.pipeline(transaction=False)
            for m in msgs:
                if m.error():
                    log("kafka error: %s" % m.error())
                    continue
                ev = json.loads(m.value())
                w = window_of(ev["pickup_ts"])
                count_once(
                    keys=["seen:" + w, "win:" + w, "windows"],
                    args=[ev["trip_id"], ev["pu_zone"], window_score(w), TTL_S, w],
                    client=pipe,
                )
                batch.append((m, ev, w))
            if batch:
                added = pipe.execute()
                now_ms = time.time() * 1000
                waits = []
                for (m, ev, w), new in zip(batch, added):
                    wait = int(now_ms - ev["sent_at_ms"])
                    stats.add(wait, new == 1)
                    waits.append(wait)
                    total += 1
                    if total <= LOG_FIRST or total % LOG_EVERY == 0:
                        log("event #%d p%d@%d trip=%s zone=%s window=%s sent_at_ms=%d wait_ms=%d%s"
                            % (total, m.partition(), m.offset(), ev["trip_id"], ev["pu_zone"], w,
                               ev["sent_at_ms"], wait, "" if new == 1 else " DUPLICATE"))
                r.pipeline(transaction=False).lpush("wait_ms", *waits).ltrim("wait_ms", 0, 199999).execute()
                consumer.commit(asynchronous=False)
            if time.monotonic() - last_stats >= STATS_EVERY_S:
                s = stats.snapshot()
                if s["events"]:
                    log("stats %s" % json.dumps(s))
                last_stats = time.monotonic()
    finally:
        consumer.close()
        log("stopped after %d events" % total)


if __name__ == "__main__":
    main()
