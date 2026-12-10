import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

folder = "results/e1-low"
if len(sys.argv) > 1:
    folder = sys.argv[1]
out = folder
if len(sys.argv) > 2:
    out = sys.argv[2]

results = []
with open(os.path.join(folder, "summary.jsonl")) as f:
    for line in f:
        if line.strip():
            results.append(json.loads(line))

rates = sorted(set(r["rate"] for r in results))

# average the rounds of each rate
p50 = []
p95 = []
p99 = []
for rate in rates:
    runs = [r for r in results if r["rate"] == rate]
    p50.append(sum(r["wait_p50_ms"] for r in runs) / len(runs) / 1000)
    p95.append(sum(r["wait_p95_ms"] for r in runs) / len(runs) / 1000)
    p99.append(sum(r["wait_p99_ms"] for r in runs) / len(runs) / 1000)

plt.figure(figsize=(6, 4))
plt.plot(rates, p50, marker="o", label="median")
plt.plot(rates, p95, marker="o", label="95th percentile")
plt.plot(rates, p99, marker="o", label="99th percentile")
plt.xlabel("send rate (trips per second)")
plt.ylabel("wait from send to count (s)")
plt.title("E1 low range wait time with 2 processor pods")
plt.legend()
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig(os.path.join(out, "e1_low_wait.png"), dpi=150)

plt.figure(figsize=(6, 4))
for rate in rates:
    lag_file = os.path.join(folder, "e1-%d-r1.lag.jsonl" % rate)
    if not os.path.exists(lag_file):
        continue
    samples = []
    with open(lag_file) as f:
        for line in f:
            if line.strip():
                samples.append(json.loads(line))
    # start the clock when trips start arriving so every rate lines up
    t0 = samples[0]["t"]
    for s in samples:
        if s["lag"] > 0:
            t0 = s["t"]
            break
    times = [(s["t"] - t0) / 1000 for s in samples]
    lags = [s["lag"] for s in samples]
    plt.plot(times, lags, label="%d per s" % rate)
plt.xlabel("time since trips started arriving (s)")
plt.ylabel("messages waiting (all partitions)")
plt.title("E1 low range lag over time, round 1")
plt.legend()
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig(os.path.join(out, "e1_low_lag.png"), dpi=150)

print("saved charts in", out)
