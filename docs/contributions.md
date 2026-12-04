# Contribution notes (D2 checkpoint)

One short note per member on what they built, with commits.
Each member reviews and edits their own note.

## Eshan Shah

Driver: applied the Terraform scaffold (11/17), switched it to the CityFlow preset with a `mapreduce` repository, brought the node pool back to 3 nodes and backs up the state after every apply.
Ran the ICA producer and consumer 1 of group g1, and the Part 4 isolation check.
Wrote the replayer, zone processor, API, MapReduce job, Kubernetes manifests, build and Secret scripts and the unit tests on branch `feat/cityflow-thin-path`, deployed them to OKE and captured the D1 appendix and D2 evidence.
Commits: see `git log --author=eshan06` (all commits up to tag `checkpoint`).

## Kaleb Tafesse

ICA (11/19): consumer 2 of group g1 with his own auth token (partition 2, 125 of the 300 messages), the only consumer of group g2 in Experiment B (all 300 messages), and the Part 4 bucket and isolation checks.
No commits in this repository yet as of tag `checkpoint`.
Owns the zone processor, Redis, the HPA with metrics-server, and experiments E1 and E2 from here on.

## Nirvaan Nagaldinne

Worked side by side with Eshan on the MapReduce job and the API. Those commits went in through Eshan's GitHub account, so they show up under `eshan06` in PR #2 (`feat/cityflow-thin-path`, commit `f3ee192`).
Routes report: the map and reduce steps that count each pickup to drop-off zone pair (`map_route`, `reduce_sum`, ranked by `route_rank` in `jobs/mapreduce/mr.py`), the Spark job that keeps the top 10 in `routes.json`, and the `GET /report/routes` endpoint in `services/api/app.py` that serves it.
Owns the streaming vs MapReduce count comparison and the API clean-up from here on.
