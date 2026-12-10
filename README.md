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
   | consumer group `zone-processor` (Deployment, 2 pods)   hourly.json, routes.json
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
| `k8s/` | namespace and ConfigMap, Redis, processor, API + Service, Jobs, HPA (for E2) |
| `infra/project.auto.tfvars` | our scaffold settings (CityFlow preset plus a `mapreduce` repository) |
| `scripts/` | `build_push.sh` (multi-arch images to OCIR), `cloudshell_secrets.sh` (Kubernetes Secrets) |
| `tests/` | unit tests for the pure logic of every component |
| `docs/` | D1 proposal, D2 progress report and slides, contribution notes |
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
scripts/build_push.sh                                            # replayer, processor, api, mapreduce for arm64 + amd64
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
Delete the HPA before E1, which needs exactly 2 pods:

```bash
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.9.1/components.yaml
kubectl top nodes                                  # should print CPU and memory
kubectl apply -f k8s/50-hpa.yaml                   # 1 to 6 processor pods, 60% CPU
kubectl -n cityflow get hpa processor
kubectl -n cityflow delete hpa processor           # before E1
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

## Status

D2 checkpoint: the thin path works on real data (see `docs/d2/`).
Autoscaling (R4) and experiments E1 and E2 (R8) are the work for 12/4 to 12/10.
