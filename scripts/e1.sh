#!/usr/bin/env bash
# E1 with 2 processor pods and no HPA
set -euo pipefail

NS=cityflow
RATES="${RATES:-200 500 1000 2000}"
ROUNDS="${ROUNDS:-2}"
SEND_S="${SEND_S:-60}"
OUT="${OUT:-docs/experiments/e1}"

cd "$(dirname "$0")/.."
mkdir -p "$OUT"
waits="$(mktemp)"

running="$(kubectl -n $NS get jobs -o jsonpath='{range .items[?(@.status.active)]}{.metadata.name} {end}')"
if [ -n "$running" ]; then
  echo "other jobs are still running $running"
  exit 1
fi

kubectl -n $NS delete hpa processor --ignore-not-found
kubectl -n $NS scale deploy/processor --replicas=2
kubectl -n $NS rollout status deploy/processor --timeout=5m
kubectl -n $NS create configmap lagmon --from-file=services/lagmon/lag.py --from-file=services/lagmon/lagmon.py \
  --dry-run=client -o yaml | kubectl apply -f -
sleep 30

for round in $(seq 1 "$ROUNDS"); do
  for rate in $RATES; do
    run="e1-$rate-r$round"
    limit=$((rate * SEND_S))
    echo "starting $run with $limit trips at $rate per second"

    kubectl -n $NS delete job lagmon replayer --ignore-not-found --wait=true
    # empty redis so the same trips are not skipped as duplicates
    kubectl -n $NS exec deploy/redis -- redis-cli -n 0 FLUSHDB

    sed "s/{name: RUN_ID, value: \"manual\"}/{name: RUN_ID, value: \"$run\"}/" k8s/43-job-lagmon.yaml | kubectl apply -f -
    sed -e "s/{name: RATE, value: \"100\"}/{name: RATE, value: \"$rate\"}/" \
        -e "s/{name: LIMIT, value: \"3000\"}/{name: LIMIT, value: \"$limit\"}/" \
        k8s/41-job-replay.yaml | kubectl apply -f -

    kubectl -n $NS wait --for=condition=complete job/replayer --timeout=15m
    kubectl -n $NS wait --for=condition=complete job/lagmon --timeout=20m

    kubectl -n $NS logs job/lagmon | sed -n 's/^LAG //p' > "$OUT/$run.lag.jsonl"
    kubectl -n $NS logs job/replayer | tail -n 3 > "$OUT/$run.replayer.log"
    kubectl -n $NS exec deploy/redis -- redis-cli -n 0 LRANGE wait_ms 0 -1 > "$waits"
    python3 scripts/e1_summary.py "$run" "$rate" "$limit" "$OUT/$run.lag.jsonl" "$waits" | tee -a "$OUT/summary.jsonl"
  done
done

kubectl -n $NS delete job lagmon replayer --ignore-not-found
rm -f "$waits"
echo "E1 done"
