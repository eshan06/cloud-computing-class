# CityFlow final presentation, speaker script

8 minutes in total, then 3 minutes of questions.
Read the script as written. It is timed for talking at a quick, steady pace.

| Part | Speaker | Time |
|---|---|---|
| Slides 1 to 4 | Eshan | 1:30 |
| Slides 5 and 6 | Nirvaan | 1:00 |
| Slides 7 to 9 | Kaleb | 2:05 |
| Slide 10 | Nirvaan | 0:30 |
| Live demo, first half | Kaleb | 0:50 |
| Live demo, second half | Nirvaan | 0:40 |
| Live demo, last step | Kaleb | 0:15 |
| Total | | 7:00 |

That leaves about a minute of slack for switching between slides and the terminal.

Words to know before presenting:
- **Kafka** is a message queue. Producers write messages into it and consumers read them out.
- A **topic** is one named stream of messages. Ours is called trips.
- A **partition** is one slice of a topic. Our topic has 6, and each one is read by exactly one consumer.
- A **consumer group** is a set of pods that share the work of reading one topic.
- **Lag** is how many messages are waiting in Kafka that nobody has processed yet. It is our backlog.
- **p50, p95, p99** mean that half, 95 percent or 99 percent of trips waited less than that time.
- The **HPA**, or Horizontal Pod Autoscaler, is the part of Kubernetes that adds or removes pods based on CPU use.
- **Redis** is a fast in-memory database where we keep the live counts.
- **MapReduce** is a way to process a big data set in two steps. Map turns each record into a key and a value, and reduce combines all the values that share a key.

---

## Slide 1. Title (Eshan, 15 seconds)

Hi everyone, we are Team 5, and our project is CityFlow, which is Option 1.
I'm Eshan, and I set up the cloud infrastructure and the data pipeline.
Kaleb handled autoscaling and ran our experiments, and Nirvaan built the MapReduce report and the API.

## Slide 2. Problem and goal (Eshan, 20 seconds)

Imagine a city that wants to know which taxi zones are busy right now, and also wants a daily report of the busiest hours and routes.
To simulate this, we replay one real day of New York taxi trips, about 125,000 trips, as if they were happening live.
Our question was how fast our system can process them, and whether more pods make it faster.

## Slide 3. Architecture (Eshan, 30 seconds)

*Point at each box as you say it, from left to right.*

Here is how the data flows.
We start with one day of taxi trips in an Object Storage bucket.
The replayer sends those trips into Kafka, into a topic with 6 partitions.
The zone processor, a group of pods, reads from Kafka and counts trips per zone per minute in Redis. The thick box marks it as the part the autoscaler scales.
On the side, a MapReduce job reads the same day and writes a daily report.
Finally, our API serves both results.

## Slide 4. Requirements (Eshan, 20 seconds)

This slide shows how we met each of the nine requirements.
Three of them are the focus of the rest of our talk.
R4, the autoscaler scales our processor from 1 to 6 pods.
R5, Kafka with 6 partitions and a consumer group.
And R8, every experiment was run at least twice.
Now Nirvaan will cover our design decisions.

## Slide 5. Design decisions (Nirvaan, 35 seconds)

Thanks Eshan.
First, every trip carries the time it was sent, so we know exactly how long it waited before being counted.
Second, the pickup zone is our Kafka key, so all trips for one zone go to one partition and one pod. The downside is that busy Manhattan zones make some partitions much bigger.
Third, we save the count first and only then tell Kafka we are done, so a crash can repeat a trip but never lose one.
And we remember every trip id, so a repeated trip is never counted twice.

## Slide 6. MapReduce (Nirvaan, 25 seconds)

Our MapReduce job builds two reports from the same day.
For the hourly report, map emits the zone and hour as the key, with a count of one and the fare, and reduce adds them up.
For top routes, map emits each pickup and drop off pair with a count of one, and reduce sums them and keeps the top ten.
The whole day takes about 17 seconds, and the busiest hour is 6 pm.
Now Kaleb will walk you through our experiments.

## Slide 7. E1 and E2 results (Kaleb, 1 minute 20 seconds)

Thanks Nirvaan.
This slide shows our two experiments.
In E1 we asked how much load 2 pods can handle, with the autoscaler off. We sent 200 up to 2,000 trips per second, each for one minute, twice.

*Point at the top left chart.* Every trip was counted, and 99 percent waited under 1.7 seconds. The wait even drops at higher rates, because the processor reads in batches, and batches fill faster.

*Point at the top right chart.* The backlog stays small and goes back to zero as soon as we stop sending.
When we pushed further, 2 pods kept up to about 4,000 per second. The limit is not double one pod, because one pod gets 57 percent of the trips and becomes the bottleneck.

In E2 we sent 9,000 trips per second, more than 2 pods can handle, with 1, 2, 3 and 6 pods.

*Point at the bottom left chart.* With 1 pod the backlog grew to over 700,000 trips and the slowest trips waited about 4 minutes. Each extra pod adds about one pod's worth of speed, and with 6 pods the system kept up, with 99 percent of trips waiting about a second.

Then we turned on the autoscaler and simulated a rush hour. We started at 1 pod, sent 1,500 trips per second, tripled it for 3 minutes, then went back down.

*Point at the bottom right chart.* The blue line is the backlog and the orange line is the number of pods. The autoscaler added a second pod at the base rate, and about 45 seconds into the burst it jumped to 4 pods. The backlog stayed small, and 99 percent of trips still waited under 1.4 seconds in both runs. After the burst it waited about 5 minutes before removing pods.

## Slide 8. Explanation (Kaleb, 25 seconds)

These results connect to four ideas from the course.
Partitions limit parallelism, so with 6 partitions we can never use more than 6 busy pods.
The Tail at Scale, the busiest pod sets the speed of the whole system.
Idempotency, counting each trip id once makes repeated deliveries harmless.
And the HPA reacts within about a minute, but CPU is a weak signal for a pod that mostly waits on the network.

## Slide 9. What went wrong and what we learned (Kaleb, 20 seconds)

Our biggest problem was that after pausing the cluster, Kafka would not let our consumers rejoin their group for hours, and only a new group name fixed it.
Our planned 60 percent CPU target never triggered, so we lowered it to 30.
And one replayer was too slow, so we split the load across four.
Nirvaan will wrap up.

## Slide 10. Cost and wrap up (Nirvaan, 30 seconds)

Thanks Kaleb.
Our total cost was only 44 cents, mostly storage, because the Arm nodes fall under Oracle's Always Free tier, and we paused the cluster whenever we were not using it.
For our stretch goal, we crashed a processor pod in the middle of a batch. Kafka sent those 500 trips again, our processor skipped every one, no trip was lost, and the live counts matched the MapReduce report exactly.
[AI tool disclosure: fill in what you say here]
Now we will show you the system running live.

---

## Live demo, after slide 10 (about 1 minute 45 seconds)

Use two Cloud Shell tabs. Tab 1 is for commands, tab 2 is for logs.

**Step 1. Kaleb, tab 1.** Run `scripts/demo.sh status`

Say: Here are our pods on Kubernetes, the processor, the API and Redis. The last line is the autoscaler, at 1 pod right now.

**Step 2. Kaleb, tab 1.** Run `scripts/demo.sh replay 2500`

Say: Now I'm starting the replayer, which sends the whole day of trips into Kafka at 2,500 trips per second.

**Step 3. Kaleb, tab 2.** Run `scripts/demo.sh logs`

Say: These are the processor logs. Each line is a trip coming out of Kafka, with its zone and how long it waited. Nirvaan will show the results.

**Step 4. Nirvaan, tab 1.** Run `scripts/demo.sh api` then `scripts/demo.sh live`

Say: This is the streaming result, the busiest zones in the latest minute. If I run it again, the minute moves forward.

Run `scripts/demo.sh live` again.

**Step 5. Nirvaan, tab 1.** Run `scripts/demo.sh report`

Say: And this is the MapReduce result, the top routes of the day, read from the results bucket. Back to Kaleb.

**Step 6. Kaleb, tab 1.** Run `scripts/demo.sh status`

Say: And now the autoscaler has added processor pods because of the load. That is our project. Thank you, and we are happy to take any questions.

If the HPA has not added a pod yet, say: The autoscaler takes about a minute to react, so it may not have scaled yet, but you saw it scale in our experiment results. Thank you, and we are happy to take any questions.

If anything fails during the demo, switch to the backup video right away and narrate the same steps.

---

## Before class (Kaleb, about 30 minutes before, in Cloud Shell from the repository root)

```bash
kubectl get nodes                                          # 3 nodes, all Ready
kubectl -n cityflow get jobs                               # no experiment still running
kubectl apply -f k8s/50-hpa.yaml
kubectl -n cityflow scale deploy/processor --replicas=1    # so the HPA has room to add pods
scripts/demo.sh status                                     # processor, api and redis Running
scripts/demo.sh api && scripts/demo.sh report              # MapReduce result answers
```

Open two Cloud Shell tabs, zoom the browser so the text is readable from the back of the room, and do one full timed rehearsal.

## Backup video (group5-demo.mp4, about 2 minutes, Kaleb)

Record it when no experiment is running, because the replay empties the live counts.
Do the before class setup first, then record the six demo steps above in Cloud Shell, saying the same lines out loud.
Wait at step 6 until the HPA shows 2 or more pods, and cut the waiting time when editing.
