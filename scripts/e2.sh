#!/usr/bin/env bash
# E2 with fixed processor pods and then the HPA with a rush hour burst
set -euo pipefail

NS=cityflow
PODS_LIST="${PODS_LIST:-1 2 3 6}"
ROUNDS="${ROUNDS:-2}"
REPLAYERS="${REPLAYERS:-4}"
REPLAYER_RATE="${REPLAYER_RATE:-2250}"
SEND_S="${SEND_S:-120}"
HPA_REPLAYERS="${HPA_REPLAYERS:-2}"
HPA_PROFILE="${HPA_PROFILE:-240:750,180:2250,240:750}"
AFTER_S="${AFTER_S:-360}"
OUT="${OUT:-results/e2-kaleb}"

cd "$(dirname "$0")/.."
mkdir -p "$OUT"
waits="$(mktemp)"
trap 'kill $(jobs -p) 2>/dev/null || true; rm -f "$waits"' EXIT

running="$(kubectl -n $NS get jobs -o jsonpath='{range .items[?(@.status.active)]}{.metadata.name} {end}')"
if [ -n "$running" ]; then
  echo "other jobs are still running $running"
  exit 1
fi

kubectl -n $NS create configmap lagmon --from-file=services/lagmon/lag.py --from-file=services/lagmon/lagmon.py \
  --dry-run=client -o yaml | kubectl apply -f -

# each replayer sends its own trip ids so no trip is sent twice
start_replayer() {
  name=$1
  profile=$2
  sed -e "s/^  name: replayer$/  name: $name/" \
      -e "s/{name: RATE, value: \"100\"}/{name: PROFILE, value: \"$profile\"}/" \
      -e "s/{name: LIMIT, value: \"3000\"}/{name: RUN_ID, value: \"$name\"}/" \
      k8s/41-job-replay.yaml | kubectl apply -f -
}

start_lagmon() {
  sed -e "s/{name: RUN_ID, value: \"manual\"}/{name: RUN_ID, value: \"$1\"}/" \
      -e "s/{name: MAX_S, value: \"900\"}/{name: MAX_S, value: \"1500\"}/" \
      k8s/43-job-lagmon.yaml | kubectl apply -f -
}

# every 5 s write time, pods, ready pods, HPA desired pods and HPA cpu percent
sample_pods() {
  while true; do
    t=$(date +%s%3N)
    pods=$(kubectl -n $NS get deploy processor -o jsonpath='{.spec.replicas} {.status.readyReplicas}' || true)
    hpa=$(kubectl -n $NS get hpa processor -o jsonpath='{.status.desiredReplicas} {.status.currentMetrics[0].resource.current.averageUtilization}' 2>/dev/null || true)
    echo "$t $pods $hpa" >> "$1"
    sleep 5
  done
}

clean_up() {
  kubectl -n $NS delete job lagmon --ignore-not-found --wait=true
  for j in $(kubectl -n $NS get jobs -o name | grep 'job.batch/replayer' || true); do
    kubectl -n $NS delete "$j" --wait=true
  done
  # empty redis so the processors start from the same state every run
  kubectl -n $NS exec deploy/redis -- redis-cli -n 0 FLUSHDB
}

wait_and_save() {
  run=$1
  rate=$2
  for j in $(kubectl -n $NS get jobs -o name | grep 'job.batch/replayer'); do
    kubectl -n $NS wait --for=condition=complete "$j" --timeout=30m
  done
  kubectl -n $NS wait --for=condition=complete job/lagmon --timeout=30m
  kubectl -n $NS logs job/lagmon | sed -n 's/^LAG //p' > "$OUT/$run.lag.jsonl"
  for j in $(kubectl -n $NS get jobs -o name | grep 'job.batch/replayer'); do
    kubectl -n $NS logs "$j" | tail -n 1 >> "$OUT/$run.replayer.log"
  done
  kubectl -n $NS exec deploy/redis -- redis-cli -n 0 LRANGE wait_ms 0 -1 > "$waits"
  # trips the replayers really sent, from their last log line
  sent=$(sed -n 's/.*produced \([0-9]*\)\/.*/\1/p' "$OUT/$run.replayer.log" | awk '{ total += $1 } END { print total }')
  python3 scripts/e1_summary.py "$run" "$rate" "$sent" "$OUT/$run.lag.jsonl" "$waits" | tee -a "$OUT/summary.jsonl"
}

for round in $(seq 1 "$ROUNDS"); do
  for pods in $PODS_LIST; do
    run="e2-${pods}p-r$round"
    rate=$((REPLAYERS * REPLAYER_RATE))
    echo "starting $run with $pods pods at $rate per second"
    kubectl -n $NS delete hpa processor --ignore-not-found
    clean_up
    kubectl -n $NS scale deploy/processor --replicas="$pods"
    kubectl -n $NS rollout status deploy/processor --timeout=5m
    sleep 30

    rm -f "$OUT/$run".*
    sample_pods "$OUT/$run.pods.txt" &
    sampler=$!
    start_lagmon "$run"
    for i in $(seq 1 "$REPLAYERS"); do
      start_replayer "replayer-$run-$i" "$SEND_S:$REPLAYER_RATE"
    done
    wait_and_save "$run" "$rate"
    kill $sampler
  done

  run="e2-hpa-r$round"
  echo "starting $run with the HPA from 1 pod and a burst"
  kubectl -n $NS delete hpa processor --ignore-not-found
  clean_up
  kubectl -n $NS scale deploy/processor --replicas=1
  kubectl -n $NS rollout status deploy/processor --timeout=5m
  kubectl apply -f k8s/50-hpa.yaml
  sleep 60

  rm -f "$OUT/$run".*
  sample_pods "$OUT/$run.pods.txt" &
  sampler=$!
  start_lagmon "$run"
  for i in $(seq 1 "$HPA_REPLAYERS"); do
    start_replayer "replayer-$run-$i" "$HPA_PROFILE"
  done
  wait_and_save "$run" 1500
  sleep "$AFTER_S"
  kill $sampler
done

kubectl -n $NS delete hpa processor --ignore-not-found
kubectl -n $NS scale deploy/processor --replicas=2
clean_up
echo "E2 done"
