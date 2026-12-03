# Plan: CityFlow thin path for D1 and D2

**Source**: CS4218_Final_Project.pdf (Option 1), D1 dropbox text, Project_Milestone2_Checklist.pdf
**Selected milestone**: D1 initial work (late) and D2 checkpoint (Thu 12/3, 11:59 pm)
**Complexity**: Large

## Summary

Build the smallest complete CityFlow pipeline on team 5's OCI resources.
One day of NYC yellow-taxi trips (2025-01-15) flows from Object Storage through the replayer into Kafka topic `trips` (6 partitions), is counted per pickup zone per minute by a 2-pod consumer group, lands in Redis, and is served by an HTTP API next to the output of a PySpark MapReduce job.
The same work produces the D1 appendix evidence and the D2 end-to-end evidence.

## Requirements restatement

- R1: switch the scaffold to `presets/option1-cityflow.auto.tfvars` (repos replayer, processor, api, loadgen; topic `trips` = 6), node pool back to 3, state backed up to `4218-team5-tfstate` after every apply.
- R2: replayer, processor, api and mapreduce images built for linux/arm64 and linux/amd64, pushed to `ord.ocir.io/axfjmzzptl5d/4218-team5/<repo>`.
- R3: everything in namespace `cityflow`; processor, api, redis as Deployments, replayer and mapreduce as Jobs; api behind a ClusterIP Service with a `/healthz` readiness probe; settings from ConfigMap `cityflow-config`; Kafka token, OCIR pull secret and OCI API key from Secrets; requests and limits on every container.
- R5: consumer group `zone-processor` with 2 pods on a 6-partition topic; offsets committed after the Redis write (at-least-once), duplicates skipped by `trip_id` per window and counted.
- R6: PySpark RDD job with our own map and reduce functions, input from Object Storage, output `hourly.json` and `routes.json` to `4218-team5-results`.
- R7: `GET /zones/live`, `GET /zones/{id}`, `GET /report/hourly`, `GET /report/routes`, plus `GET /overview` returning both results in one response.
- Every event carries `sent_at_ms`; the processor logs it and the wait time.
- Not in scope for D2: HPA experiments (R4, R8). The HPA manifest is written but applied later.

## Patterns to mirror

The repository was empty, so there are no in-repo conventions to copy.
External patterns used: `kafka_smoke.py` from the instructor's project-starter (confluent-kafka config, CA bundle lookup, SASL PLAIN), the scaffold README (pause, resume, state backup) and `hello/hello.yaml` (Deployment and Service shape, `ocir-secret`).

## Files to change

| File | Action | Why |
|---|---|---|
| `README.md`, `.gitignore`, `.dockerignore` | CREATE | D1 repository requirements, no secrets or state committed |
| `infra/project.auto.tfvars` | CREATE | CityFlow preset as applied (the scaffold says this file is committed) |
| `services/replayer/*` | CREATE | extract one day to the raw bucket, replay it to `trips` |
| `services/processor/*` | CREATE | consumer group, minute windows, dedup, Redis |
| `services/api/*` | CREATE | FastAPI serving Redis and MapReduce results |
| `jobs/mapreduce/*` | CREATE | PySpark map and reduce over the same day |
| `k8s/*.yaml` | CREATE | namespace, config, Redis, Deployments, Jobs, Service, HPA |
| `scripts/*.sh` | CREATE | build and push images, Cloud Shell setup |
| `tests/*` | CREATE | unit tests for the pure logic (events, windows, percentiles, map and reduce) |
| `docs/*` | CREATE | D1 proposal, D2 report, slides, contribution notes |

## Tasks

### Task 1: infrastructure
- **Action**: copy the CityFlow preset to `project.auto.tfvars`, set `node_count = 3`, plan, check that only repos, the topic and the node pool change, apply, back up the state, refresh kubeconfig.
- **Validate**: `terraform output`, `kubectl get nodes -o wide` shows 3 Ready aarch64 nodes.

### Task 2: replayer
- **Action**: `extract` mode filters the January file to 2025-01-15, sorts by pickup time and writes Parquet to `4218-team5-raw/trips/2025-01-15.parquet`; `replay` mode publishes one JSON event per trip keyed by pickup zone at `RATE` events/s, stopping after `LIMIT` events if set.
- **Validate**: unit tests for event building and rate limiting; Job logs `produced N/N`.

### Task 3: zone processor
- **Action**: consume `trips` in group `zone-processor`, window = pickup minute, Lua script does `SADD seen:<window> trip_id` then `HINCRBY win:<window> <zone> 1` only for new ids, tracks `latest_window`, logs sampled events with `sent_at_ms` and wait time, commits offsets after Redis writes.
- **Validate**: unit tests for windowing and percentiles; pod logs show assigned partitions and real trips.

### Task 4: MapReduce job
- **Action**: download the day file, `rdd.map` to `((zone, hour), (1, fare))` and `((pu, do), 1)`, `reduceByKey`, write JSON to the results bucket.
- **Validate**: pure-Python run of the same map and reduce functions on a hand-checked sample; Job log and the objects in `4218-team5-results`.

### Task 5: API
- **Action**: FastAPI app with the endpoints above, zone names from `taxi_zone_lookup.csv`, results cached for 60 s.
- **Validate**: unit tests for top-zone ranking; `curl` through `kubectl port-forward` returns both results.

### Task 6: deploy and evidence
- **Action**: build and push images, create Secrets and ConfigMap, apply manifests, run extract, replay a slice, run MapReduce, capture `kubectl get pods -o wide`, consumer logs, bucket listing and curl output.
- **Validate**: the D2 "thin path works" row for CityFlow.

### Task 7: documents
- **Action**: fill the D1 appendix with the real evidence, write the D2 progress report, 5 status slides and contribution notes.
- **Validate**: PDFs render; D1 body stays within 3 pages.

### Task 8: delivery
- **Action**: commit on `feat/cityflow-thin-path`, run no-mistakes, merge, tag `checkpoint`, add the instructor as a collaborator.
- **Validate**: `git ls-files` shows no tfvars, state, keys or tokens.

## Validation

```bash
python3 -m unittest discover -s tests -v
docker buildx build --platform linux/arm64,linux/amd64 services/processor
kubectl -n cityflow get pods -o wide
kubectl -n cityflow logs deploy/processor --tail=30
curl -s localhost:8080/overview
```

## Risks

| Risk | Likelihood | Mitigation |
|---|---|---|
| Auth token needed for `docker login` and the Kafka and OCIR Secrets, and only Eshan can type it | High | prepare everything else first, then ask once for both prompts |
| Spark image too large or slow on Arm | Medium | `python:3.12-slim-bookworm` + OpenJDK 17 + pyspark; fall back to a plain Python mapper and reducer (allowed by R6) |
| OCI Streaming rejects the producer at higher rates | Medium | thin path uses 100 events/s; batching and compression for E1 |
| Driving Cloud Shell through the browser is slow | High | paste whole scripts at once and keep output short |
| Teammates unavailable | High | contribution notes state what each person actually did |

## Acceptance

- [ ] All tasks complete
- [ ] Unit tests pass
- [ ] Thin path evidence captured from the real cluster
- [ ] No secrets or state files in Git
