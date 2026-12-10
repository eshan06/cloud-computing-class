#!/usr/bin/env bash
# E1 (R8): how lag and wait time grow with the send rate, with 2 processor pods and the HPA off.
# For each rate in RATES, ROUNDS times:
#   1. empty Redis database 0 (the processor skips trip ids it has already counted, so a replay of
#      the same trips would only count duplicates);
#   2. start the lag monitor (k8s/43-job-lagmon.yaml) and replay RATE*SEND_S trips (k8s/41-job-replay.yaml);
#   3. wait until the replayer is done and the lag is back to 0;
#   4. save the lag samples, the replayer's last log lines and a summary line in $OUT.
# Needs the cluster to itself: it stops if any other Job in the namespace is still running.
# Run from a laptop or Cloud Shell where kubectl reaches the cluster:  scripts/e1.sh
set -euo pipefail

NS=cityflow
RATES="${RATES:-200 500 1000 2000}"
ROUNDS="${ROUNDS:-2}"
SEND_S="${SEND_S:-60}"
OUT="${OUT:-docs/experiments/e1}"

k() { kubectl -n "$NS" "$@"; }

cd "$(dirname "$0")/.."
mkdir -p "$OUT"
waits="$(mktemp)"
trap 'rm -f "$waits"' EXIT

running="$(k get jobs -o jsonpath='{range .items[?(@.status.active)]}{.metadata.name} {end}')"
if [ -n "$running" ]; then
  echo "Jobs still running in $NS: $running. Wait until they finish." >&2
  exit 1
fi

echo "== setup: HPA off, 2 processor pods, lag monitor code in ConfigMap lagmon"
k delete hpa processor --ignore-not-found
k scale deploy/processor --replicas=2
k rollout status deploy/processor --timeout=5m
k create configmap lagmon --from-file=services/lagmon/lag.py --from-file=services/lagmon/lagmon.py \
  --dry-run=client -o yaml | k apply -f -
sleep 30  # give both pods time to get their partitions

for round in $(seq 1 "$ROUNDS"); do
  for rate in $RATES; do
    run="e1-$rate-r$round"
    limit=$((rate * SEND_S))
    echo "== $run: $limit trips at $rate/s"

    k delete job lagmon replayer --ignore-not-found --wait=true
    k exec deploy/redis -- redis-cli -n 0 FLUSHDB

    sed "s/{name: RUN_ID, value: \"manual\"}/{name: RUN_ID, value: \"$run\"}/" k8s/43-job-lagmon.yaml | k apply -f -
    sed -e "s/{name: RATE, value: \"100\"}/{name: RATE, value: \"$rate\"}/" \
        -e "s/{name: LIMIT, value: \"3000\"}/{name: LIMIT, value: \"$limit\"}/" \
        k8s/41-job-replay.yaml | k apply -f -

    k wait --for=condition=complete job/replayer --timeout=15m
    k wait --for=condition=complete job/lagmon --timeout=20m

    k logs job/lagmon | sed -n 's/^LAG //p' > "$OUT/$run.lag.jsonl"
    k logs job/replayer | tail -n 3 > "$OUT/$run.replayer.log"
    k exec deploy/redis -- redis-cli -n 0 LRANGE wait_ms 0 -1 > "$waits"
    python3 scripts/e1_summary.py "$run" "$rate" "$limit" "$OUT/$run.lag.jsonl" "$waits" | tee -a "$OUT/summary.jsonl"
  done
done

k delete job lagmon replayer --ignore-not-found
echo "== E1 done: $OUT/summary.jsonl"
