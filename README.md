# CityFlow (CS 4218 final project, team 5)

Live and daily taxi-trip analytics on Oracle Cloud, Option 1 of the CS 4218/5218 final project.
One day of NYC yellow-taxi trips (2025-01-15) is replayed through Kafka, counted per pickup zone per minute by a consumer group on Kubernetes, and served by an HTTP API next to a daily report computed with MapReduce over the same day.

Team 4218-team5: Eshan Shah (Driver, keeps the Terraform state), Kaleb Tafesse, Nirvaan Nagaldinne.

## Architecture

```
4218-datasets (nyc-tlc Parquet)
   | replayer extract (Job)
   v
4218-team5-raw/trips/2025-01-15.parquet ----------------------+
   | replayer replay (Job), RATE events/s, key = pickup zone   | mapreduce (Job, PySpark local mode)
   v                                                           v
OCI Streaming topic `trips` (6 partitions)          4218-team5-results/cityflow/2025-01-15/
   | consumer group `zone-processor-v2` (Deployment,       hourly.json, routes.json
   | 2 pods, 1 to 6 under the HPA)
   v                                                           |
Redis (win:<minute> hashes) --------> api (Deployment + Service) <-+
                                        GET /zones/live  /zones/{id}  /report/hourly  /report/routes  /overview
```

Everything we wrote runs on OKE (3 x VM.Standard.A1.Flex, Arm) in namespace `cityflow`.
Kafka (OCI Streaming), Object Storage and the container registry (OCIR) come from the instructor's Terraform scaffold.

## Repository layout

| Path | What |
|---|---|
| `services/replayer/` | `extract` copies one day into the raw bucket, `replay` publishes it to `trips` with a send timestamp |
| `services/processor/` | consumer group, one-minute windows, duplicate-safe counting in Redis, wait-time stats |
| `services/api/` | FastAPI app serving the live counts and the MapReduce report |
| `jobs/mapreduce/` | PySpark job: `map` + `reduceByKey` for trips/fare per zone per hour and the top 10 routes |
| `k8s/` | namespace and ConfigMap, Redis, processor, API + Service, Jobs, HPA (for E2), experiment runner RBAC |
| `experiments/` | experiment runner (`run.py`, runs in the cluster), analysis and graphs (`analyze.py`), stretch-goal check (`compare.py`) |
| `results/` | raw experiment logs (`*.jsonl`) and the summary tables |
| `infra/project.auto.tfvars` | our scaffold settings (CityFlow preset plus a `mapreduce` repository) |
| `scripts/` | `build_push.sh` (multi-arch images to OCIR), `cloudshell_secrets.sh` (Kubernetes Secrets), `experiment.sh` (start an experiment Job), `stretch_kill_test.sh` (stretch goals) |
| `tests/` | unit tests for the pure logic of every component |
| `docs/` | D1 proposal, D2 progress report and slides, final report and slides (`docs/final/`), contribution notes |
| `.claude/plans/` | the implementation plan for D1 and D2 |

## Run it

Infrastructure (Driver, in Cloud Shell, `~/terraform-scaffold`):

```bash
cp <this repo>/infra/project.auto.tfvars project.auto.tfvars
terraform plan && terraform apply
oci os object put -bn 4218-team5-tfstate --file terraform.tfstate --name terraform.tfstate --force
eval "$(terraform output -raw kubeconfig_command)"
```

Pause with `node_count = 0` in `terraform.tfvars` and `terraform apply` whenever nobody is working; resume with `node_count = 3`.

Images (laptop with Docker Desktop):

```bash
docker login ord.ocir.io -u 'axfjmzzptl5d/<your-oci-username>'   # password: your auth token
TAG=v3 scripts/build_push.sh processor                           # the tags in k8s/ are replayer:v2, processor:v3, api:v1, mapreduce:v1
```

Deploy and run the thin path (Cloud Shell):

```bash
kubectl apply -f k8s/00-config.yaml
scripts/cloudshell_secrets.sh                      # oci-api, kafka-auth, ocir-secret
kubectl apply -f k8s/10-redis.yaml -f k8s/20-processor.yaml -f k8s/30-api.yaml
kubectl apply -f k8s/40-job-extract.yaml           # one day -> 4218-team5-raw
kubectl -n cityflow wait --for=condition=complete job/replayer-extract --timeout=10m
kubectl apply -f k8s/41-job-replay.yaml            # 3000 trips at 100 events/s (edit RATE/OFFSET/LIMIT)
kubectl apply -f k8s/42-job-mapreduce.yaml         # daily report -> 4218-team5-results
kubectl -n cityflow get pods -o wide
kubectl -n cityflow logs deploy/processor --tail=40
kubectl -n cityflow port-forward svc/api 8080:80 &
curl -s localhost:8080/overview
```

To replay again, delete the finished Job first: `kubectl -n cityflow delete job replayer && kubectl apply -f k8s/41-job-replay.yaml`.

Autoscaling (R4): OKE Basic does not ship metrics-server, so install it before the HPA or `kubectl get hpa` shows `<unknown>` for CPU.
The experiment runner deletes and recreates the HPA itself; delete it by hand only when you want a fixed pod count:

```bash
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.9.1/components.yaml
kubectl top nodes                                  # should print CPU and memory
kubectl apply -f k8s/50-hpa.yaml                   # 1 to 6 processor pods, 30% CPU (see the comment in the file)
kubectl -n cityflow get hpa processor
kubectl -n cityflow delete hpa processor           # back to a fixed count
```

Tests (no cloud access needed):

```bash
python3 -m unittest discover -s tests -v
```

GitHub Actions (`.github/workflows/ci.yml`) runs the same tests on every pull request, checks that the scripts parse, and parses every Kubernetes manifest.

## Events

Topic `trips`, key = pickup zone id, one JSON event per trip:

```json
{"trip_id":"20250115-004213","pickup_ts":"2025-01-15T08:03:12","dropoff_ts":"2025-01-15T08:19:40",
 "pu_zone":161,"do_zone":237,"passengers":1,"distance_mi":2.1,"fare":14.2,"total":21.64,"sent_at_ms":1796306731482}
```

The processor commits offsets only after its Redis writes, so delivery is at-least-once.
A replayed event is skipped because its `trip_id` is already in `seen:<window>`; the processor logs how many duplicates it skipped.

## Experiments (R8)

Every run is driven by an experiment runner Job inside the cluster (`experiments/run.py`, in the processor image, with the RBAC in `k8s/60-experiment-rbac.yaml`).
For each run it sets the processor pod count (or creates the HPA), waits until every partition has exactly one owner, empties Redis, starts the replayer pods on a shared start time, samples Kafka lag, pod counts and CPU every 5 s, and waits until the lag is back to 0.
Lag is the newest offset minus the group's committed offset per partition; wait time is the processor's clock minus `sent_at_ms`, with exact percentiles over every event.

```bash
scripts/experiment.sh calib                       # capacity of 1 and 2 pods at 10,000 events/s
scripts/experiment.sh "e1 e2 hpa"                 # E1, E2 and the HPA burst, 2 runs each, about 2 hours
kubectl -n cityflow logs job/exp-all > results/all.jsonl
kubectl -n cityflow logs job/exp-calib > results/calib.jsonl
python3 experiments/analyze.py results docs/final/fig      # graphs, results/summary.csv and summary.md
```

Settings are environment variables with defaults in `experiments/expcore.py` (`DEFAULTS`); pass them as `VAR=value` after the experiment names.
A run whose replayers did not all finish, or whose group never settled, is not saved; rerun it with `REDO=<run name>`.

Stretch goals (after the experiments): `scripts/stretch_kill_test.sh` replays the whole day at 1,000 events/s with 2 processor pods and crashes one of them 60 s in.
The crash is real: `kubectl delete --force` would still send SIGTERM, and the processor stops cleanly on SIGTERM, so the script sends SIGUSR1 instead, and the processor (image `processor:v3`) exits right after a Redis write and before committing it, without leaving the consumer group.
When every trip is counted, `experiments/compare.py` compares the streaming counts per zone per hour with the MapReduce report and reports the duplicates the processors skipped and the gaps (trips sent but never counted).
Output: `results/stretch.txt`.
It leaves Redis holding the full day, which is the state the demo uses.

## Live demo

```bash
kubectl -n cityflow get pods -o wide
kubectl -n cityflow get hpa processor
kubectl -n cityflow delete job replayer --ignore-not-found && kubectl apply -f k8s/41-job-replay.yaml
kubectl -n cityflow logs -f deploy/processor --tail=5
kubectl -n cityflow port-forward svc/api 8080:80 &
curl -s localhost:8080/zones/live | python3 -m json.tool | head -30
curl -s localhost:8080/report/routes | python3 -m json.tool | head -20
```

## Status

Final submission (tag `final`): R1 to R9 done, experiments E1 and E2 measured twice per setting, report and slides in `docs/final/`.
The cluster is destroyed with `terraform destroy` after grading.
