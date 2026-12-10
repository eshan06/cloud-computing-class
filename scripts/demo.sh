#!/usr/bin/env bash
# Live demo helper (Cloud Shell, repository root, HPA applied with k8s/50-hpa.yaml).
#   scripts/demo.sh status           processor, API and Redis pods, the HPA, and the replayer pod if any
#   scripts/demo.sh replay [RATE]    empty the live counts and replay the day at RATE events/s (default 2500)
#   scripts/demo.sh logs             follow every processor pod's log
#   scripts/demo.sh api              port-forward the API to localhost:8080 (in the background)
#   scripts/demo.sh live | report    call GET /zones/live (streaming) or GET /report/routes (MapReduce)
set -euo pipefail
cd "$(dirname "$0")/.."
ns="kubectl -n cityflow"

case "${1:-}" in
  status)
    $ns get pods -o wide -l 'app in (processor, api, redis)'
    $ns get hpa processor --ignore-not-found
    $ns get pods -l job-name=replayer --no-headers 2>/dev/null || true
    ;;
  replay)
    rate="${2:-2500}"
    $ns delete job replayer --ignore-not-found --wait=true >/dev/null
    $ns exec deploy/redis -- redis-cli flushdb >/dev/null
    sed -e "s/{name: RATE, value: \"100\"}/{name: RATE, value: \"$rate\"}/" \
        -e 's/{name: LIMIT, value: "3000"}/{name: LIMIT, value: "0"}/' k8s/41-job-replay.yaml | $ns apply -f -
    echo "replaying 2025-01-15 at $rate events/s"
    ;;
  logs)
    $ns logs -f -l app=processor --prefix --max-log-requests 6 --tail=3
    ;;
  api)
    $ns port-forward svc/api 8080:80 >/dev/null 2>&1 &
    sleep 2
    echo "API on localhost:8080 (pid $!)"
    ;;
  live)
    curl -s localhost:8080/zones/live | python3 -m json.tool | head -22
    ;;
  report)
    curl -s localhost:8080/report/routes | python3 -m json.tool | head -24
    ;;
  *)
    sed -n '2,7p' "$0"
    exit 1
    ;;
esac
