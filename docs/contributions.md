# Contribution notes

One short note per member on what they built, with commits.
Each member reviews and edits their own note.

## Eshan Shah

Driver: applied the Terraform scaffold (11/17), switched it to the CityFlow preset with a `mapreduce` repository, brought the node pool back to 3 nodes and backs up the state after every apply.
Ran the ICA producer and consumer 1 of group g1, and the Part 4 isolation check.
Wrote the replayer, zone processor, API, MapReduce job, Kubernetes manifests, build and Secret scripts and the unit tests on branch `feat/cityflow-thin-path`, deployed them to OKE and captured the D1 appendix and D2 evidence.
Commits: see `git log --author=eshan06` (all commits up to tag `checkpoint`).

## Kaleb Tafesse

ICA (11/19): consumer 2 of group g1 with his own auth token (partition 2, 125 of the 300 messages), the only consumer of group g2 in Experiment B (all 300 messages), and the Part 4 bucket and isolation checks.
No commits in this repository as of tag `checkpoint`.
Owns the zone processor, Redis, the HPA with metrics-server, and experiments E1 and E2 from here on.

12/4: autoscaling (R4) setup on the cluster.
The node pool was paused at 0 nodes, so all `cityflow` pods were Pending. Scaled `4218-team5-pool1` back to 3 nodes in the OCI console and checked that all 3 nodes were Ready and the pods were Running again.
Installed metrics-server v0.9.1 (the official `components.yaml`, unchanged) in `kube-system`. The instructor confirmed that installing it is allowed. `kubectl top nodes` and `kubectl top pods` now show CPU and memory.
Applied `k8s/50-hpa.yaml` (1 to 6 processor pods, 60% CPU target). `kubectl get hpa` shows `cpu: 0%/60%`, so the HPA can read CPU.
These were changes to the running cluster, so there are no commits for them. Because the pool was scaled in the console, Eshan's Terraform `node_count` has to be set to match.

12/9: lag measurement and E1 (R8).
Wrote the lag monitor in `services/lagmon/` with its Job `k8s/43-job-lagmon.yaml`. Every 5 s it reads the newest offset and the processors' committed offset of each of the 6 partitions of `trips` and prints the lag, without joining the consumer group. Unit tests are in `tests/test_lag.py`.
Wrote `scripts/e1.sh` and `scripts/e1_summary.py`. They run E1 at 200, 500, 1,000 and 2,000 trips per second with 2 processor pods and the HPA off, twice each, and save the lag samples and wait time percentiles of each run in `docs/experiments/e1/`.
The E1 runs are next, once the cluster is free.

## Nirvaan Nagaldinne

Worked side by side with Eshan on the MapReduce job and the API. Those commits went in through Eshan's GitHub account, so they show up under `eshan06` in PR #2 (`feat/cityflow-thin-path`, commit `f3ee192`).
Routes report: the map and reduce steps that count each pickup to drop-off zone pair (`map_route`, `reduce_sum`, ranked by `route_rank` in `jobs/mapreduce/mr.py`), the Spark job that keeps the top 10 in `routes.json`, and the `GET /report/routes` endpoint in `services/api/app.py` that serves it.
Owns the streaming vs MapReduce count comparison and the API clean-up from here on.

## Final submission (12/10)

### Nirvaan Nagaldinne

Wrote the AI tool disclosure: report section 8 and the disclosure on the cost and wrap up slide, with Claude Code's help.
[Nirvaan: add the rest of your final work, such as the stretch test, PDFs and submission.]
