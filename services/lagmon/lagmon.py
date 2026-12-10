import json
import os
import time

from confluent_kafka import Consumer, TopicPartition

from lag import drained, make_sample


def main():
    topic = os.environ.get("TOPIC", "trips")
    group = os.environ.get("GROUP", "zone-processor")
    run = os.environ.get("RUN_ID", "manual")
    every_s = float(os.environ.get("EVERY_S", "5"))
    max_s = float(os.environ.get("MAX_S", "900"))

    # the group id is only used to read its offsets so this never joins the group
    conf = {
        "bootstrap.servers": os.environ["BOOTSTRAP"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_USER"],
        "sasl.password": os.environ["KAFKA_PASS"],
        "group.id": group,
        "enable.auto.commit": False,
    }
    if os.path.exists("/etc/ssl/certs/ca-certificates.crt"):
        conf["ssl.ca.location"] = "/etc/ssl/certs/ca-certificates.crt"
    consumer = Consumer(conf)

    meta = consumer.list_topics(topic, timeout=30)
    partitions = sorted(meta.topics[topic].partitions)
    tps = [TopicPartition(topic, p) for p in partitions]
    print("lagmon run", run, "group", group, "partitions", partitions, flush=True)

    lags = []
    start = time.time()
    while True:
        committed = []
        for tp in consumer.committed(tps, timeout=30):
            committed.append(tp.offset)
        lows = []
        highs = []
        for tp in tps:
            low, high = consumer.get_watermark_offsets(tp, timeout=30, cached=False)
            lows.append(low)
            highs.append(high)

        sample = make_sample(run, int(time.time() * 1000), highs, committed, lows)
        print("LAG " + json.dumps(sample), flush=True)
        lags.append(sample["lag"])

        if drained(lags):
            print("lagmon run", run, "drained", flush=True)
            break
        if time.time() - start > max_s:
            print("lagmon run", run, "hit max time with lag", sample["lag"], flush=True)
            break
        time.sleep(every_s)

    consumer.close()


if __name__ == "__main__":
    main()
