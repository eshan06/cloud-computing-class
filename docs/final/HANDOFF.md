# Final submission handoff: Eshan to Kaleb and Nirvaan

Due Thursday 12/10, before class.
Everything below is on branch `feat/final-experiments` (open pull request into `main`).
Eshan is done except for `terraform destroy` after grading, so Kaleb and Nirvaan own the rest.

## What we submit

| File | What it is | Made from | Who |
|---|---|---|---|
| `group5-report.pdf` | Report, 5 to 7 pages plus appendices | `docs/final/group5-report.html` | Kaleb and Nirvaan fill it in, Nirvaan makes the PDF |
| `group5-slides.pdf` | 11 slides for the 8-minute talk | `docs/final/group5-slides.html` | Kaleb and Nirvaan fill it in, Nirvaan makes the PDF |
| `group5-demo.mp4` | Backup video of the demo, about 2 minutes | Cloud Shell screen recording | Kaleb |
| `group5-code.zip` | Code, experiment scripts and raw results | `git archive` of tag `final` | Nirvaan |

Also: Git tag `final` on `main`, and the cluster at 3 nodes with the pods running for the live demo on Thursday.

The report must cover: goal, architecture diagram, design decisions, E1 and E2 graphs (titled, labelled axes) with tables (p50, p95, p99, at least 2 runs per setting) and explanations, what went wrong and what we learned, the cost table, the AI-tool disclosure, and the stretch goals.
The slides follow the checklist order: title, problem, architecture (autoscaled part marked), R1 to R9, design, MapReduce, E1/E2, explanation, what went wrong, cost and wrap-up.

Anything highlighted in yellow in the report or the slides (class `todo`) still needs filling in; delete the highlight when it's done.

## What is done

- Code on this branch:
  - `experiments/run.py`: experiment runner, runs as a Job in the cluster.
  - `experiments/analyze.py`: tables and graphs.
  - `experiments/compare.py`: streaming vs MapReduce counts.
  - `scripts/experiment.sh`: starts the runner.
  - `scripts/stretch_kill_test.sh`: pod-crash test.
  - `scripts/demo.sh`: live demo helper.
  - Processor image `processor:v3`: a crash hook for the stretch test, and it reports its last stats interval when it stops.
- Experiments, all in Job `exp-all`.
  Every run counted every event, with 0 duplicates.
  - E1: 2 pods, HPA off, at 2,000, 4,000, 6,000 and 8,000 events/s, 3 minutes each, 2 runs each.
  - E2: 1, 2, 3 and 6 fixed pods at 9,000 events/s, 2 minutes each, 2 runs each.
  - HPA burst: 1,500/s, then 4,500/s for 3 minutes, then 1,500/s, 2 runs.
- Report draft: sections 1 to 3, 4.1 (E1), 6 and 7 are written, with the architecture diagram, requirements table and cost table.
- Slides: all 11 drafted.
- Speaker notes, the demo script and backup video steps: `docs/final/speaker-notes.md`.
- Evidence screenshots:
  - `docs/evidence/10-cost-table.jpg`: OCI Cost Analysis, $0.44 in total.
  - `docs/evidence/11-hpa-scaling.png`: the HPA going from 1 to 2 to 3 pods.

### Results so far (to write from)

E1, 2 pods:
- Up to 4,000/s they keep up: p99 wait about 1 s, lag drains within seconds.
- At 6,000/s the two runs differed: p99 30 s and 3.8 s, max lag 88k and 25k. The limit is about 5,500 to 6,000/s, and OCI Streaming speed varies from run to run.
- At 8,000/s: p99 47 s and 129 s, and lag grows in a straight line.
- The pod with partitions 3 to 5 gets about 57% of the trips (key = pickup zone), so it saturates first.

E2 at 9,000/s:

| Pods | p99 wait (run 1, run 2) | Max lag (run 1, run 2) |
|---|---|---|
| 1 | 246 s, 236 s | 747k, 728k |
| 2 | 96 s, 85 s | 344k, 364k |
| 3 | 14.1 s, 13.7 s | 50k, 61k |
| 6 | 1.0 s, 1.1 s | 7.4k, 7.8k |

HPA run 1:
- The HPA added a 2nd pod about 40 s after sending started, already at the 1,500/s base (CPU 45% against the 30% target).
- It added a 3rd pod 25 s into the 4,500/s burst.

HPA run 2 finished at about 8:25 pm CT on 12/9.

Running `analyze.py` gives the full tables (`results/summary.md`) and all the graphs.

### Where the raw results are

If `results/all.jsonl` is not in the repository yet, save it from the finished Job's log (works as long as Job `exp-all` exists):

```bash
mkdir -p results && kubectl -n cityflow logs job/exp-all > results/all.jsonl
grep -c '^RESULT' results/all.jsonl     # 18
```

The runner also keeps every finished run in Redis database 1; emptying the live counts (`redis-cli flushdb`, database 0) does not touch them.
If Job `exp-all` is gone, print the saved runs again without re-running anything (a run that is already saved is only printed):

```bash
scripts/experiment.sh "e1 e2 hpa"
kubectl -n cityflow wait --for=condition=complete job/exp-all --timeout=10m
kubectl -n cityflow logs job/exp-all > results/all.jsonl
```

Commit `results/` so the code zip has the raw results.

## Kaleb

1. Before you start, check that nothing else is running:
   ```bash
   kubectl -n cityflow get jobs
   ```
   Every Job should be Complete.
2. Run your E1 with `scripts/e1.sh`.
   - One replayer pod sends at most about 2,500 events/s, and 2 processor pods handle about 5,500 to 6,000/s. So 200 to 2,000/s will never overload them, and lag will stay near 0.
   - That still works as the low range of E1: report your 200 to 2,000/s runs next to the 2,000 to 8,000/s runs, which use several replayer pods.
3. Your E2 runs: add a 3rd run per setting with the existing runner. It skips the runs already saved and only runs `e2-*-r3`:
   ```bash
   scripts/experiment.sh e2 RUNS=3
   ```
   Then save its log:
   ```bash
   kubectl -n cityflow logs job/exp-e2 > results/e2-r3.jsonl
   ```
   The same works for the HPA burst: `scripts/experiment.sh hpa RUNS=3`.
4. Make the graphs and tables:
   ```bash
   pip install --user matplotlib
   python3 experiments/analyze.py results docs/final/fig
   ```
   Open every PNG and check it.
5. Fill in report section 4:
   - the E1, E2 and HPA tables, copied from `results/summary.md`;
   - the explanations, wherever the report has a yellow placeholder.
6. Fill in the one-line conclusions on slides 7 to 9.
7. Record the backup video: see "Backup video" in `docs/final/speaker-notes.md`.
   Do it when no experiment is running, because the replay empties Redis.
8. Before class:
   - Do the "Before class" steps in the speaker notes.
   - Present the first half of the demo and slides 7 to 10.
9. Do not pause the cluster or scale the node pool down: the live demo needs it on Thursday.

## Nirvaan

1. Stretch goals, after Kaleb's runs are done. This is the count comparison from our D2 plan.
   ```bash
   scripts/stretch_kill_test.sh
   ```
   - It takes about 15 minutes and refuses to start while an experiment runner is running.
   - It replays the whole day with 2 processor pods and crashes one pod 60 s in.
   - It writes `results/stretch.txt`: the duplicates the processors skipped, the gaps (trips sent but never counted), and whether the streaming counts per zone per hour equal the MapReduce report.
2. Fill in report section 5 and the two stretch-goal lines on slide 11.
3. Write the AI-tool disclosure, in report section 8 and on slide 11. The course rule is that the core logic is ours, and the report says where AI was used.
   - Everything on this branch was written with Claude Code (Anthropic's Claude), as Eshan directed:
     - the experiment runner, analysis and graph code, and the compare, crash-test and demo scripts;
     - the processor and replayer changes;
     - the report and slide drafts, the architecture diagram, the speaker notes and this handoff.
   - Ask Eshan about the code and documents from D1 and D2.
   - Add whatever you and Kaleb used AI for.
4. Make the PDFs. On a Mac with Google Chrome:
   ```bash
   scripts/render_docs.sh
   ```
   It writes `docs/final/group5-report.pdf` and `docs/final/group5-slides.pdf`.
   Otherwise, open each HTML file in Chrome and print to PDF with headers and footers off and background graphics on.
   Check that the report is 5 to 7 pages before the appendices.
5. Merge the pull request into `main`, then tag and zip:
   ```bash
   git checkout main && git pull
   git tag final && git push origin final
   git archive --format=zip -o group5-code.zip final
   ```
6. Submit the four files.
7. In class, present slides 1 to 6, the API part of the demo, and slide 11.

## Eshan

Run `terraform destroy` after grading (R9), since Eshan has the Terraform state.
Until then the cluster stays up.

## Cluster notes

- Work in OCI Cloud Shell, in your own copy of the repository:
  ```bash
  git clone https://github.com/eshan06/cloud-computing-class.git
  cd cloud-computing-class && git checkout feat/final-experiments
  ```
  Once the pull request is merged, use `main` instead.
- Run one thing at a time. Every experiment, the stretch test and the demo empty Redis and share the topic and the processor pods.
  Check `kubectl -n cityflow get jobs` before starting anything.
- The consumer group is `zone-processor-v2`.
  The old `zone-processor` group stopped working on OCI's side after the node pool was paused with consumers in it. Do not change `GROUP` in `k8s/00-config.yaml`.
- Capacity:
  - 1 processor pod handles about 2,900 events/s, and 2 pods about 5,500 to 6,000/s.
  - One replayer pod sends at most about 2,500/s.
- The HPA is `k8s/50-hpa.yaml`: 1 to 6 pods at a 30% CPU target.
  We planned 60%, but an overloaded processor uses only about half its CPU request while it waits on Kafka commits, so 60% would never trigger.
  Delete the HPA before any fixed-pod run:
  ```bash
  kubectl -n cityflow delete hpa processor
  ```
- `k8s/20-processor.yaml` now uses `processor:v3`, which is already pushed to OCIR.
  The cluster runs `processor:v2` until someone applies that file; the stretch test applies it.
- Never commit `terraform.tfvars`, keys or tokens.
