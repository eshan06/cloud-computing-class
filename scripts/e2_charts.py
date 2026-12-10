import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

folder = "results/e2-kaleb"
if len(sys.argv) > 1:
    folder = sys.argv[1]
out = folder
if len(sys.argv) > 2:
    out = sys.argv[2]


def read_lag(run):
    samples = []
    with open(os.path.join(folder, run + ".lag.jsonl")) as f:
        for line in f:
            if line.strip():
                samples.append(json.loads(line))
    return samples


def start_time(samples):
    # start the clock when trips start arriving
    for s in samples:
        if s["lag"] > 0:
            return s["t"]
    return samples[0]["t"]


pod_counts = []
for name in os.listdir(folder):
    if name.startswith("e2-") and name.endswith("p-r1.lag.jsonl"):
        pod_counts.append(int(name[3:name.index("p-r1")]))
pod_counts.sort()

plt.figure(figsize=(6, 4))
for pods in pod_counts:
    samples = read_lag("e2-%dp-r1" % pods)
    t0 = start_time(samples)
    times = [(s["t"] - t0) / 1000 for s in samples]
    lags = [s["lag"] for s in samples]
    label = "%d pods" % pods
    if pods == 1:
        label = "1 pod"
    plt.plot(times, lags, label=label)
plt.xlabel("time since trips started arriving (s)")
plt.ylabel("messages waiting (all partitions)")
plt.title("E2 lag with fixed processor pods, round 1")
plt.legend()
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig(os.path.join(out, "e2_fixed_lag.png"), dpi=150)

# peak lag of each pod count, averaged over the rounds
peaks = []
for pods in pod_counts:
    values = []
    for name in os.listdir(folder):
        if name.startswith("e2-%dp-r" % pods) and name.endswith(".lag.jsonl"):
            samples = read_lag(name[:-len(".lag.jsonl")])
            values.append(max(s["lag"] for s in samples))
    peaks.append(sum(values) / len(values))

plt.figure(figsize=(6, 4))
plt.bar([str(p) for p in pod_counts], peaks)
plt.xlabel("processor pods")
plt.ylabel("peak lag (messages)")
plt.title("E2 peak lag by number of pods")
plt.grid(True, axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig(os.path.join(out, "e2_fixed_peak.png"), dpi=150)

# wait time by number of pods, averaged over the rounds
results = []
with open(os.path.join(folder, "summary.jsonl")) as f:
    for line in f:
        if line.strip():
            results.append(json.loads(line))
fixed = [r for r in results if "hpa" not in r["run"]]

plt.figure(figsize=(6, 4))
for field, label in [("wait_p50_ms", "median"), ("wait_p95_ms", "95th percentile"), ("wait_p99_ms", "99th percentile")]:
    values = []
    for pods in pod_counts:
        runs = [r for r in fixed if r["run"].startswith("e2-%dp-" % pods)]
        values.append(sum(r[field] for r in runs) / len(runs) / 1000)
    plt.plot([str(p) for p in pod_counts], values, marker="o", label=label)
plt.yscale("log")
plt.xlabel("processor pods")
plt.ylabel("wait from send to count (s, log scale)")
plt.title("E2 wait time by number of pods")
plt.legend()
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig(os.path.join(out, "e2_fixed_wait.png"), dpi=150)

for run in ["e2-hpa-r1", "e2-hpa-r2"]:
    if not os.path.exists(os.path.join(folder, run + ".lag.jsonl")):
        continue
    samples = read_lag(run)
    t0 = samples[0]["t"]

    pod_times = []
    pods = []
    with open(os.path.join(folder, run + ".pods.txt")) as f:
        for line in f:
            parts = line.split()
            if len(parts) >= 2:
                pod_times.append((int(parts[0]) - t0) / 1000)
                pods.append(int(parts[1]))

    fig, ax1 = plt.subplots(figsize=(7, 4))
    ax1.plot([(s["t"] - t0) / 1000 for s in samples], [s["lag"] for s in samples], color="tab:blue")
    ax1.set_xlabel("time since start of run (s)")
    ax1.set_ylabel("messages waiting", color="tab:blue")
    ax2 = ax1.twinx()
    ax2.step(pod_times, pods, where="post", color="tab:orange")
    ax2.set_ylabel("processor pods", color="tab:orange")
    ax2.set_ylim(0, 7)
    plt.title("E2 HPA with a rush hour burst, round %s" % run[-1])
    fig.tight_layout()
    plt.savefig(os.path.join(out, run.replace("-", "_") + ".png"), dpi=150)

print("saved charts in", out)
