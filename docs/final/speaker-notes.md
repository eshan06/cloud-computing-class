# CityFlow final presentation: speaker notes and demo script

8 minutes of talk and demo, then 3 minutes of questions.
Order: slides 1 to 6, live demo, slides 7 to 11.

| Part | Speaker | Time |
|---|---|---|
| Slides 1 to 6: title, goal, architecture, R1 to R9, design, MapReduce | Nirvaan | 3:00 |
| Live demo: pods, HPA, replay, logs | Kaleb | 0:50 |
| Live demo: API calls | Nirvaan | 0:40 |
| Slides 7 to 10: E1, E2, HPA, what went wrong | Kaleb | 2:50 |
| Slide 11: cost and wrap-up | Nirvaan | 0:40 |

Nirvaan talks for about 4:20 and Kaleb for about 3:40.

## Slide notes

### 1. Title (Nirvaan)

We are Team 5, and we built CityFlow, Option 1.
Eshan was the Driver: Terraform, the replayer and Kafka, and the deployment of the pipeline.
I built the MapReduce routes report and the API, and Kaleb set up metrics-server and the autoscaler and ran the experiments.

### 2. Problem and goal (Nirvaan)

A city wants two views of its taxis: which zones are busy right now, and a daily report of the busiest hours and routes.
We take one real day, January 15 2025, 125,359 trips, and replay it through Kafka as if it were live.
The question we measured: how fast can this go on 3 small Arm nodes, and does adding pods help?

### 3. Architecture (Nirvaan)

Follow the arrows from the top left.
The extract Job copies one day into our raw bucket.
The replayer publishes each trip to topic `trips`, 6 partitions, keyed by pickup zone.
The zone processor, the orange box, is a consumer group that the HPA scales from 1 to 6 pods; it counts trips per zone per minute in Redis.
The MapReduce Job reads the same day from the raw bucket and writes two reports to the results bucket.
The API serves both.
The dashed box is our experiment runner, a Job that drives every experiment run.

### 4. Requirements (Nirvaan)

One line each; point at R4, R5 and R8, which the rest of the talk shows.

### 5. Design decisions (Nirvaan)

Every event carries `sent_at_ms`, so the processor can measure how long each trip waited.
We key by pickup zone so one pod owns each zone's counter; the cost is uneven partitions.
Delivery is at-least-once: we write to Redis first and commit offsets second.
If a pod dies in between, Kafka redelivers, and our Lua script skips any trip already in that minute's `seen` set, so nothing is counted twice, and we count how often it happens.

### 6. MapReduce (Nirvaan)

Two reports from the same day.
For the hourly report, map emits (zone, hour) to (1, fare), and reduceByKey adds them, which gives trips and average fare.
For routes, map emits (pickup zone, drop-off zone) to 1, reduceByKey sums, and we keep the top 10.
It runs as a Kubernetes Job with Spark in local mode and takes 16.8 seconds for the whole day.
The busiest zone-hour is Midtown Center at 6 pm with 864 trips, and the top route is Upper East Side South to North.

### Live demo (Kaleb, then Nirvaan)

See the demo script below.

### 7. E1 (Kaleb)

Two pods, autoscaler off, four rates, three minutes each, two runs per rate.
Left: up to 4,000 events per second the pods process everything; at 6,000 they start to fall behind.
Middle: below the limit, 99% of trips are counted within about one second; above it, the wait is time spent queued.
Right: above the limit, lag grows in a straight line, the sent rate minus what the pods can process.
The limit is below twice one pod's rate because the pod with partitions 3 to 5 gets 57% of the trips and saturates first: the slowest part sets the pace, as in The Tail at Scale.
At 6,000 the two runs differed a lot (p99 30 s and 3.8 s): that rate is right at the edge, and OCI Streaming's speed varies.

### 8. E2 fixed pods (Kaleb)

FILL IN after the runs: one sentence per graph.
More than 6 pods cannot help: Kafka gives each partition to one consumer in a group, so a 7th pod would get no partition.

### 9. HPA burst (Kaleb)

FILL IN after the runs: when the first pod was added, the peak lag, and the scale-down after 5 minutes.
We planned a 60% CPU target, but an overloaded pod uses only half its CPU request because it waits on Kafka commits, so 60% would never fire; we used 30%.
For a consumer like ours, lag is a better scaling signal than CPU.

### 10. What went wrong (Kaleb)

The biggest problem: after we paused the nodes with consumers still in the group, OCI Streaming answered every join for that group with "Not coordinator", for hours.
A new group name fixed it; the lesson is to scale consumers to 0 before pausing.

### 11. Cost and wrap-up (Nirvaan)

Our total spend was 44 cents, almost all block storage; the Arm nodes fall under Always Free.
FILL IN the stretch goal results and the AI-tool disclosure.

## Demo script

Before class (Kaleb, about 30 minutes before, in Cloud Shell from the repository root):

```bash
kubectl get nodes                                                   # 3 nodes, all Ready
kubectl -n cityflow get jobs                                        # no experiment still running
kubectl apply -f k8s/50-hpa.yaml
kubectl -n cityflow scale deploy/processor --replicas=1             # so the HPA has room to add pods
scripts/demo.sh status                                              # processor, api and redis Running
scripts/demo.sh api && scripts/demo.sh report                       # MapReduce result answers
```

Open two Cloud Shell tabs: tab 1 for commands, tab 2 for `scripts/demo.sh logs` (start it when the replay starts).

In class:

1. Kaleb, tab 1: `scripts/demo.sh status`. Point at the processor pod, the API and Redis, and the HPA line `cpu: x%/30%`, min 1, max 6.
2. Kaleb, tab 1: `scripts/demo.sh replay 2500`. The whole day at 2,500 events per second.
3. Kaleb, tab 2: `scripts/demo.sh logs`. Point at `event #… p3@… zone=… wait_ms=…`: trips are flowing from Kafka into the processor.
4. Nirvaan, tab 1: `scripts/demo.sh api` (starts the port-forward again in case it stopped), then `scripts/demo.sh live`. The busiest zones in the latest minute of the replay; call it again a few seconds later and the window moves forward.
5. Nirvaan, tab 1: `scripts/demo.sh report`. The top routes from MapReduce, from the results bucket.
6. Kaleb, tab 1: `scripts/demo.sh status` again. If the HPA has reacted, there are 2 or more processor pods now (it takes 30 to 60 seconds).

If anything fails, switch to the backup video right away.

## Backup video (group5-demo.mp4, about 2 minutes, Kaleb)

Record it when no experiment is running: the replay empties Redis and fills the topic.
Do the "before class" setup first, then record the same six steps in Cloud Shell (on a Mac: QuickTime, File, New Screen Recording), with the browser zoomed so the terminal text is readable.
Say each step out loud as in the live version.
Wait at step 6 until the HPA shows 2 or more pods, then cut the waiting time in editing.
Afterwards, if an experiment comes next, delete the HPA again: `kubectl -n cityflow delete hpa processor`.
