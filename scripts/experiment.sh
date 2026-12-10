#!/usr/bin/env bash
# Run one experiment in the cluster and save its output (Cloud Shell, from the repository root).
#   scripts/experiment.sh calib                       short overload runs with 1 and 2 pods
#   scripts/experiment.sh e1 E1_RATES=500,1000,2000   E1 with other rates (settings: experiments/expcore.py)
#   scripts/experiment.sh e2 | hpa
#   scripts/experiment.sh "e1 e2 hpa"                 all three, one after the other, as Job exp-all
# The runner is a Job (exp-<name>) in the processor image.
# Runs that finished cleanly are kept in Redis db 1 and skipped, so running the same command again resumes
# (deleting the old runner Job also stops its replayer Jobs, which it owns).
set -euo pipefail
cd "$(dirname "$0")/.."

experiments="${1:?usage: scripts/experiment.sh calib|e1|e2|hpa|\"e1 e2 hpa\" [VAR=value ...]}"
shift
name="$experiments"
case "$name" in *" "*) name=all ;; esac
args=""
for e in $experiments; do args="$args, \"$e\""; done
env_lines=""
for kv in "$@"; do
  env_lines="${env_lines}            - {name: \"${kv%%=*}\", value: \"${kv#*=}\"}
"
done

kubectl apply -f k8s/60-experiment-rbac.yaml
kubectl -n cityflow create configmap exp-scripts \
  --from-file=experiments/run.py --from-file=experiments/expcore.py \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n cityflow delete job "exp-$name" --ignore-not-found --wait=true

kubectl apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: exp-$name
  namespace: cityflow
spec:
  backoffLimit: 0
  template:
    metadata:
      labels: {app: exp-runner}
    spec:
      serviceAccountName: exp-runner
      restartPolicy: Never
      imagePullSecrets:
        - name: ocir-secret
      containers:
        - name: runner
          image: ord.ocir.io/axfjmzzptl5d/4218-team5/processor:v3
          command: ["python", "-u", "/exp/run.py"$args]
          envFrom:
            - configMapRef: {name: cityflow-config}
          env:
            - name: KAFKA_PASS
              valueFrom:
                secretKeyRef: {name: kafka-auth, key: KAFKA_PASS}
${env_lines}          resources:
            requests: {cpu: 100m, memory: 256Mi}
            limits: {cpu: 500m, memory: 768Mi}
          volumeMounts:
            - {name: scripts, mountPath: /exp, readOnly: true}
      volumes:
        - name: scripts
          configMap: {name: exp-scripts}
EOF

mkdir -p results
echo "following exp-$name; Ctrl-C stops only the log, not the Job."
echo "When it is done, save the whole output: kubectl -n cityflow logs job/exp-$name > results/$name.jsonl"
kubectl -n cityflow logs -f --pod-running-timeout=5m "job/exp-$name" | grep --line-buffered -E '^\[runner\]|^RESULT'
