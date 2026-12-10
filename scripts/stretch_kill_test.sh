#!/usr/bin/env bash
# Stretch goals (Cloud Shell, from the repository root, after the experiments):
#   1. crash a processor pod in the middle of a replay and count the duplicates and gaps it causes, and
#   2. check that the streaming counts per zone per hour equal the MapReduce counts.
# Replays the whole day (125,359 trips) at RATE events/s into an empty Redis with 2 processor pods.
# KILL_AFTER seconds in, it sends one pod SIGUSR1: the processor then exits right after its next Redis
# write and before committing that batch, without leaving the group (see services/processor/processor.py),
# so Kafka has to deliver the batch again. It waits until every trip is counted, then runs
# experiments/compare.py. Output goes to results/stretch.txt. Leaves Redis holding the full day.
set -euo pipefail
cd "$(dirname "$0")/.."
RATE="${RATE:-1000}"
KILL_AFTER="${KILL_AFTER:-60}"
IMAGE=ord.ocir.io/axfjmzzptl5d/4218-team5/processor:v3
ns="kubectl -n cityflow"
mkdir -p results
out=results/stretch.txt
: > "$out"
say() { echo "$*" | tee -a "$out"; }

counted() {  # trips counted in Redis so far, over every one-minute window
  $ns exec deploy/redis -- redis-cli eval "local s=0 for _,k in ipairs(redis.call('keys','win:*')) do \
for _,v in ipairs(redis.call('hvals',k)) do s=s+tonumber(v) end end return s" 0
}

wait_job() {  # wait_job JOB SECONDS: 0 when the Job succeeded, 1 when it failed or ran out of time
  local end=$((SECONDS + $2)) s
  while [ "$SECONDS" -lt "$end" ]; do
    s="$($ns get job "$1" -o jsonpath='{.status.succeeded}/{.status.failed}')"
    case "$s" in
      1/*) return 0 ;;
      */[1-9]*) say "Job $1 failed"; $ns logs "job/$1" --tail=20 || true; return 1 ;;
    esac
    sleep 5
  done
  say "Job $1 still running after $2 s"
  return 1
}

if [ -n "$($ns get pods -l app=exp-runner --field-selector=status.phase=Running -o name)" ]; then
  echo "an experiment runner is still running; wait for it to finish first" >&2
  exit 1
fi

# 2 processor pods from the manifest (image with the crash hook), no HPA, no replayer left over.
$ns delete hpa processor --ignore-not-found
$ns delete job replayer --ignore-not-found --wait=true
kubectl apply -f k8s/20-processor.yaml
$ns scale deploy/processor --replicas=2
$ns rollout status deploy/processor --timeout=5m
sleep 45                                            # both pods join the group and take 3 partitions each
$ns exec deploy/redis -- redis-cli flushdb

sed -e "s/{name: RATE, value: \"100\"}/{name: RATE, value: \"$RATE\"}/" \
    -e 's/{name: LIMIT, value: "3000"}/{name: LIMIT, value: "0"}/' k8s/41-job-replay.yaml | $ns apply -f -
until $ns get pods -l job-name=replayer -o name | grep -q .; do sleep 2; done
$ns wait --for=condition=ready pod -l job-name=replayer --timeout=5m
sleep "$KILL_AFTER"
victim="$($ns exec deploy/redis -- redis-cli --scan --pattern 'owner:*' | sed -n 1p | cut -d: -f2)"  # owns partitions now
say "$(date -u +%T) crashing $victim with SIGUSR1"
$ns exec "$victim" -- python -c 'import os, signal; os.kill(1, signal.SIGUSR1)'

wait_job replayer 1800
sent="$($ns logs job/replayer | sed -n 's/.*produced \([0-9]*\)\/.*/\1/p' | tail -1)"
[ -n "$sent" ] || { say "no 'produced' line in the replayer log"; exit 1; }
say "replayer: $($ns logs job/replayer | grep produced | tail -1)"
say "$victim: $($ns logs "$victim" --previous 2>/dev/null | grep SIGUSR1 || echo 'no crash line')"
say "$victim restarts: $($ns get pod "$victim" -o jsonpath='{.status.containerStatuses[0].restartCount}')"

end=$((SECONDS + 900))
while n="$(counted)"; [ "$n" != "$sent" ]; do
  echo "$(date -u +%T) counted $n of $sent"
  if [ "$SECONDS" -ge "$end" ]; then say "only $n of $sent trips counted after 15 minutes"; break; fi
  sleep 10
done

$ns create configmap exp-scripts --from-file=experiments/run.py --from-file=experiments/expcore.py \
  --from-file=experiments/compare.py --dry-run=client -o yaml | $ns apply -f -
$ns delete pod compare --ignore-not-found --wait=true
$ns run compare --restart=Never --image="$IMAGE" --overrides='{"spec":{"imagePullSecrets":[{"name":"ocir-secret"}],
  "containers":[{"name":"compare","image":"'"$IMAGE"'","command":["python","-u","/exp/compare.py"],
    "env":[{"name":"EXPECTED","value":"'"$sent"'"}],
    "envFrom":[{"configMapRef":{"name":"cityflow-config"}}],
    "volumeMounts":[{"name":"scripts","mountPath":"/exp"}]}],
  "volumes":[{"name":"scripts","configMap":{"name":"exp-scripts"}}]}}'
end=$((SECONDS + 300))
until phase="$($ns get pod compare -o jsonpath='{.status.phase}')"; [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; do
  [ "$SECONDS" -lt "$end" ] || break
  sleep 3
done
$ns logs compare | tee -a "$out"
$ns delete pod compare
