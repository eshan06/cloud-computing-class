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

## What is in this folder

| Path | What |
|---|---|
| `services/replayer/` | `extract` copies one day into the raw bucket, `replay` publishes it to `trips` with a send timestamp |
| `services/processor/` | consumer group, one-minute windows, duplicate-safe counting in Redis, wait-time stats |
| `services/lagmon/` | lag monitor: every 5 s, the lag of each partition for the processors' consumer group, without joining it |
| `services/api/` | FastAPI app serving the live counts and the MapReduce report |
| `jobs/mapreduce/` | PySpark job: `map` + `reduceByKey` for trips/fare per zone per hour and the top 10 routes |
| `k8s/` | namespace and ConfigMap, Redis, processor, API + Service, Jobs, lag monitor Job, HPA (for E2), experiment runner RBAC |
| `experiments/` | experiment runner (`run.py`, runs in the cluster), analysis and graphs (`analyze.py`), stretch-goal check (`compare.py`) |
| `infra/project.auto.tfvars` | our scaffold settings (CityFlow preset plus a `mapreduce` repository) |
| `tests/` | unit tests for the pure logic of every component (no cloud access needed) |
| `scripts/` | `build_push.sh` (multi-arch images to OCIR), `cloudshell_secrets.sh` (Kubernetes Secrets), `e1.sh` and `e2.sh` (E1 and E2 with the lag monitor), `e1_charts.py` and `e2_charts.py` (their graphs), `experiment.sh` (experiment runner Job), `stretch_kill_test.sh` (stretch goals), `demo.sh` (live demo) |

## Run it

On your own OCI account, change these values from ours to yours before you build and deploy.
Terraform prints most of them after `terraform apply`.

| Value | Ours | Where |
|---|---|---|
| Object Storage namespace | `axfjmzzptl5d` | `OS_NAMESPACE` in `k8s/00-config.yaml`, and in every image name below |
| Image repository prefix | `ord.ocir.io/axfjmzzptl5d/4218-team5` | `image:` in `k8s/20-processor.yaml`, `30-api.yaml`, `40-job-extract.yaml`, `41-job-replay.yaml`, `42-job-mapreduce.yaml`, `43-job-lagmon.yaml`; `REG` in `scripts/build_push.sh`; `REPLAYER_IMAGE` in `experiments/run.py`; `IMAGE` in `scripts/experiment.sh` and `scripts/stretch_kill_test.sh` |
| Kafka user | `<tenancy>/<domain>/<oci-username>/<stream-pool-ocid>` | `KAFKA_USER` in `k8s/00-config.yaml` |
| Kafka endpoint | `cell-1.streaming.us-chicago-1.oci.oraclecloud.com:9092` | `BOOTSTRAP` in `k8s/00-config.yaml` |
| Buckets | `4218-team5-raw`, `4218-team5-results`, `4218-team5-tfstate` | `RAW_BUCKET` and `RESULTS_BUCKET` in `k8s/00-config.yaml`; the `oci os object put` line below |
| Registry login | `<namespace>/<oci-username>` | `OCIR_USER` when you run `scripts/cloudshell_secrets.sh`, for example `OCIR_USER='<namespace>/<oci-username>' scripts/cloudshell_secrets.sh` |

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

## Events

Topic `trips`, key = pickup zone id, one JSON event per trip:

```json
{"trip_id":"20250115-004213","pickup_ts":"2025-01-15T08:03:12","dropoff_ts":"2025-01-15T08:19:40",
 "pu_zone":161,"do_zone":237,"passengers":1,"distance_mi":2.1,"fare":14.2,"total":21.64,"sent_at_ms":1796306731482}
```

The processor commits offsets only after its Redis writes, so delivery is at-least-once.
A replayed event is skipped because its `trip_id` is already in `seen:<window>`; the processor logs how many duplicates it skipped.

## Experiments (R8)

The graphs need matplotlib: `python3 -m venv .venv && .venv/bin/pip install matplotlib`.
Run one experiment at a time: they all empty Redis and share the topic and the processor pods.

E1 and E2 with the lag monitor (from a machine where `kubectl` reaches the cluster):

```bash
scripts/e1.sh                                      # E1: 2 pods, HPA off, 200/500/1,000/2,000 events/s, 60 s each, 2 runs
.venv/bin/python scripts/e1_charts.py results/e1-low
scripts/e2.sh                                      # E2: 1/2/3/6 pods at 9,000 events/s, then the HPA burst, 2 runs
.venv/bin/python scripts/e2_charts.py results/e2
```

Each run's lag samples, replayer results and a summary line (sent, counted, max lag, p50/p95/p99) go to `results/e1-low/` and `results/e2/`.

Additional runs with the experiment runner: every run is driven by an experiment runner Job inside the cluster (`experiments/run.py`, in the processor image, with the RBAC in `k8s/60-experiment-rbac.yaml`).
For each run it sets the processor pod count (or creates the HPA), waits until every partition has exactly one owner, empties Redis, starts the replayer pods on a shared start time, samples Kafka lag, pod counts and CPU every 5 s, and waits until the lag is back to 0.
Lag is the newest offset minus the group's committed offset per partition; wait time is the processor's clock minus `sent_at_ms`, with exact percentiles over every event.

```bash
scripts/experiment.sh calib                       # capacity of 1 and 2 pods at 10,000 events/s
scripts/experiment.sh "e1 e2 hpa"                 # E1, E2 and the HPA burst, 2 runs each, about 2 hours
kubectl -n cityflow logs job/exp-all > results/all.jsonl
kubectl -n cityflow logs job/exp-calib > results/calib.jsonl
.venv/bin/python experiments/analyze.py results results/fig   # graphs, results/summary.csv and summary.md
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
kubectl apply -f k8s/50-hpa.yaml && kubectl -n cityflow scale deploy/processor --replicas=1
scripts/demo.sh status          # processor, API and Redis pods and the HPA
scripts/demo.sh replay 2500     # empty the live counts and replay the day at 2,500 events/s
scripts/demo.sh logs            # trips flowing from Kafka into the processors (second terminal)
scripts/demo.sh api             # port-forward the API to localhost:8080
scripts/demo.sh live            # streaming result: busiest zones in the latest minute
scripts/demo.sh report          # MapReduce result: top routes
scripts/demo.sh status          # the HPA has added processor pods
```

## After grading

The cluster is destroyed with `terraform destroy` in `~/terraform-scaffold`.
