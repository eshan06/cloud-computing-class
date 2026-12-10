"""CityFlow lag monitor (E1, E2): every EVERY_S seconds, how many messages are waiting in each
partition of topic `trips` for the processors' consumer group.

Lag of a partition = newest offset in the partition - offset the group has committed.
It looks the group's offsets up without subscribing, so it never joins the group and never moves
partitions between processor pods.

Prints one line per sample, e.g.
  LAG {"run":"e1-500-r1","t":1796864735911,"lag":120,"lag_p":[20,0,40,10,50,0]}

Stops when the run has drained (some lag, then 0 for three samples in a row) or after MAX_S.
"""
import json
import os
import socket
import time

from confluent_kafka import Consumer, TopicPartition

from lag import drained, make_sample

HOST = socket.gethostname()


def log(msg):
    print("[lagmon %s] %s" % (HOST, msg), flush=True)


def kafka_conf(group):
    conf = {
        "bootstrap.servers": os.environ["BOOTSTRAP"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_USER"],
        "sasl.password": os.environ["KAFKA_PASS"],
        "group.id": group,  # only used to look up the group's committed offsets
        "enable.auto.commit": False,
        "client.id": "lagmon-" + HOST,
    }
    for ca in ("/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt"):
        if os.path.exists(ca):
            conf["ssl.ca.location"] = ca
            break
    return conf


def main():
    topic = os.environ.get("TOPIC", "trips")
    group = os.environ.get("GROUP", "zone-processor")
    run = os.environ.get("RUN_ID", "manual")
    every_s = float(os.environ.get("EVERY_S", "5"))
    max_s = float(os.environ.get("MAX_S", "900"))

    consumer = Consumer(kafka_conf(group))
    meta = consumer.list_topics(topic, timeout=30)
    partitions = sorted(meta.topics[topic].partitions)
    tps = [TopicPartition(topic, p) for p in partitions]
    log("run %s: watching '%s' partitions %s for group '%s' every %.0fs"
        % (run, topic, partitions, group, every_s))

    lags = []
    t0 = time.monotonic()
    while True:
        started = time.monotonic()
        committed = [tp.offset for tp in consumer.committed(tps, timeout=30)]
        lows, highs = [], []
        for tp in tps:
            low, high = consumer.get_watermark_offsets(tp, timeout=30, cached=False)
            lows.append(low)
            highs.append(high)
        sample = make_sample(run, int(time.time() * 1000), highs, committed, lows)
        print("LAG %s" % json.dumps(sample, separators=(",", ":")), flush=True)
        lags.append(sample["lag"])

        if drained(lags):
            log("run %s drained after %d samples" % (run, len(lags)))
            break
        if time.monotonic() - t0 >= max_s:
            log("run %s: stopping after MAX_S=%.0fs, lag still %d" % (run, max_s, sample["lag"]))
            break
        time.sleep(max(every_s - (time.monotonic() - started), 0))
    consumer.close()


if __name__ == "__main__":
    main()
