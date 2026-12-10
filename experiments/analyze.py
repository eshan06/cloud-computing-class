"""Turn the runner's output (results/*.jsonl) into the E1/E2/HPA tables and graphs of the final report.

  python3 experiments/analyze.py results/ docs/final/fig/

Per run it uses the RESULT line (wait percentiles over every event, run status), the SEGMENT lines
(when the replayers really sent, and how much) and the SAMPLE lines (offsets every 5 s):

  offered rate   events the replayers sent / sending time
  throughput     growth of the group's committed offsets per second, from 15 s after the start of
                 sending to its end (the first 15 s are left out: the group warms up)
  lag            topic end offsets minus committed offsets, summed over the 6 partitions

Writes summary.csv and summary.md next to the input, and one PNG per graph into the figure folder.
"""
import csv
import json
import os
import re
import statistics
import sys
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import expcore  # noqa: E402

WARMUP_MS = 15000

# Colors: categorical slots and an ordinal blue ramp (validated palette, see the report's appendix).
BLUE_RAMP = ["#84b9f3", "#338ced", "#1b64be", "#0e3d7e"]
HPA_TARGET_PCT = 30  # k8s/50-hpa.yaml and HPA_CPU in expcore.DEFAULTS
SERIES = {"p50": "#84b9f3", "p95": "#257de0", "p99": "#0e3d7e"}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
ORANGE, AQUA = "#f47230", "#00b894"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "axes.titlesize": 10, "axes.titleweight": "bold",
    "axes.labelcolor": INK2, "axes.edgecolor": "#bdbdbd", "xtick.color": INK2, "ytick.color": INK2,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False,
    "lines.linewidth": 2, "lines.markersize": 6, "savefig.dpi": 200,
})
thousands = FuncFormatter(lambda v, _p: "{:,.0f}".format(v))


def load(folder):
    runs = defaultdict(lambda: {"samples": [], "segments": [], "stats": [], "result": None})
    seen = set()  # a resumed runner prints the saved lines of finished runs again, maybe into another file
    for name in sorted(os.listdir(folder)):
        if not name.endswith(".jsonl"):
            continue
        with open(os.path.join(folder, name)) as f:
            for line in f:
                line = line.strip()
                kind, _, body = line.partition(" ")
                if kind not in ("SAMPLE", "SEGMENT", "STAT", "RESULT") or line in seen:
                    continue
                seen.add(line)
                obj = json.loads(body)
                run = obj["run"]
                if kind == "SEGMENT":
                    run = re.sub(r"-p\d+$", "", run)  # replayer pod k of the run sends as <run>-p<k>
                    runs[run]["segments"].append(obj)
                elif kind == "SAMPLE":
                    runs[run]["samples"].append(obj)
                elif kind == "STAT":
                    runs[run]["stats"].append(obj)
                else:
                    runs[run]["result"] = obj
    out = {}
    for run, d in runs.items():
        if d["result"] is None or d["result"].get("status") != "ok":
            continue
        # A run printed again on resume appears twice: keep each sample once.
        seen, samples = set(), []
        for s in sorted(d["samples"], key=lambda s: s["t"]):
            if s["t"] not in seen and s["phase"] == "run":
                seen.add(s["t"])
                samples.append(s)
        d["samples"] = samples
        out[run] = d
    return out


def summarize(run, d):
    r = d["result"]
    t0, t1 = r["send_start"], r["send_end"]
    secs = (t1 - t0) / 1000.0
    samples = d["samples"]
    at_end = [s for s in samples if s["t"] <= t1]
    drained = [s for s in samples if s["t"] >= t1 and s["lag"] == 0]
    cpu = [sum(s["cpu_m"].values()) for s in samples if t0 + WARMUP_MS <= s["t"] <= t1 and s["cpu_m"]]
    return {
        "run": run, "experiment": r["experiment"], "round": r["round"], "pods": r["pods"],
        "target_rate": r["rate"], "replayer_pods": r["replayer_pods"],
        "offered_per_s": round(r["sent"] / secs, 1),
        "throughput_per_s": round(expcore.rate_between(samples, "committed", t0 + WARMUP_MS, t1) or 0, 1),
        "lag_at_send_end": at_end[-1]["lag"] if at_end else None,
        "max_lag": r["max_lag"],
        "drain_s": round((drained[0]["t"] - t1) / 1000.0, 1) if drained else None,
        "p50_ms": r["wait_p50_ms"], "p95_ms": r["wait_p95_ms"], "p99_ms": r["wait_p99_ms"],
        "max_wait_ms": r["wait_max_ms"],
        "events": r["events_recorded"], "sent": r["sent"], "duplicates": r["duplicates"],
        "cpu_m_total": round(statistics.mean(cpu), 0) if cpu else None,
        "max_ready": r["max_ready"],
    }


def by_setting(rows, key):
    groups = defaultdict(list)
    for row in rows:
        groups[row[key]].append(row)
    return dict(sorted(groups.items()))


def mean(rows, field):
    vals = [r[field] for r in rows if r[field] is not None]
    return statistics.mean(vals) if vals else None


def secs_label(ax, xlabel="seconds since the replayers started sending"):
    ax.set_xlabel(xlabel)


def save(fig, folder, name):
    path = os.path.join(folder, name)
    fig.savefig(path, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote", path)


# -- E1 ------------------------------------------------------------------------------------------
def plot_rate_vs(rows, folder, name, x_field, x_label, title, ideal=None):
    groups = by_setting(rows, x_field)
    xs = list(groups)
    fig, ax = plt.subplots(figsize=(4.6, 3.1))
    for x, g in groups.items():
        ax.scatter([x] * len(g), [r["throughput_per_s"] for r in g], s=22, color=BLUE_RAMP[1], zorder=3,
                   edgecolor="white", linewidth=1)
    ax.plot(xs, [mean(groups[x], "throughput_per_s") for x in xs], color=BLUE_RAMP[2], label="processed (mean of 2 runs)")
    ax.plot(xs, [mean(groups[x], "offered_per_s") for x in xs], color=INK2, linestyle=(0, (4, 3)), linewidth=1.5,
            label="sent by the replayers")
    if ideal:
        ax.plot(xs, [ideal(x) for x in xs], color=ORANGE, linestyle=(0, (1, 2)), linewidth=1.5, label=ideal.__doc__)
    ax.set_title(title, loc="left")
    ax.set_xlabel(x_label)
    ax.set_ylabel("events per second")
    ax.yaxis.set_major_formatter(thousands)
    ax.xaxis.set_major_formatter(thousands)
    ax.set_xticks(xs)
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper left", fontsize=8)
    save(fig, folder, name)


def plot_latency_vs(rows, folder, name, x_field, x_label, title):
    groups = by_setting(rows, x_field)
    xs = list(groups)
    fig, ax = plt.subplots(figsize=(4.6, 3.1))
    for pct, color in SERIES.items():
        field = pct + "_ms"
        for x, g in groups.items():
            ax.scatter([x] * len(g), [r[field] / 1000.0 for r in g], s=22, color=color, zorder=3,
                       edgecolor="white", linewidth=1)
        ax.plot(xs, [mean(groups[x], field) / 1000.0 for x in xs], color=color, label=pct)
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _p: ("%g" % v)))
    ax.set_title(title, loc="left")
    ax.set_xlabel(x_label)
    ax.set_ylabel("wait from send to count (s, log scale)")
    ax.xaxis.set_major_formatter(thousands)
    ax.set_xticks(xs)
    ax.legend(loc="upper left", fontsize=8, ncol=3)
    save(fig, folder, name)


def plot_lag(runs, rows, folder, name, x_field, label_fmt, title):
    groups = by_setting(rows, x_field)
    fig, ax = plt.subplots(figsize=(4.6, 3.1))
    for i, (x, g) in enumerate(groups.items()):
        color = BLUE_RAMP[min(i, len(BLUE_RAMP) - 1)] if len(groups) <= 4 else None
        for row in sorted(g, key=lambda r: r["round"]):
            d = runs[row["run"]]
            t0 = d["result"]["send_start"]
            ts = [(s["t"] - t0) / 1000.0 for s in d["samples"]]
            ax.plot(ts, [s["lag"] for s in d["samples"]], color=color,
                    linestyle="-" if row["round"] == 1 else (0, (4, 2)), linewidth=1.6,
                    label=label_fmt.format(x) if row["round"] == 1 else None)
    send_s = (rows[0] and runs[rows[0]["run"]]["result"]["profile"][0][0])
    ax.axvline(send_s, color=INK2, linewidth=1, linestyle=(0, (1, 2)))
    ax.text(send_s, ax.get_ylim()[1] * 0.97, " replayers stop", color=INK2, fontsize=7.5, va="top")
    ax.set_title(title, loc="left")
    secs_label(ax)
    ax.set_ylabel("lag (events not yet committed)")
    ax.yaxis.set_major_formatter(thousands)
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper left", fontsize=8, title="solid run 1, dashed run 2", title_fontsize=7.5)
    save(fig, folder, name)


# -- HPA -----------------------------------------------------------------------------------------
def plot_hpa(runs, run, folder, name):
    d = runs[run]
    r = d["result"]
    t0 = r["send_start"]
    s = d["samples"]
    ts = [(x["t"] - t0) / 1000.0 for x in s]
    rate_in, rate_out = [None], [None]
    for a, b in zip(s, s[1:]):
        dt = (b["t"] - a["t"]) / 1000.0
        rate_in.append((b["high"] - a["high"]) / dt)
        rate_out.append((b["committed"] - a["committed"]) / dt)
    fig, axes = plt.subplots(4, 1, figsize=(6.4, 7.0), sharex=True, gridspec_kw={"height_ratios": [1.2, 0.9, 0.9, 1.1]})
    ax = axes[0]
    ax.plot(ts, smooth(rate_in), color=INK2, linestyle=(0, (4, 3)), linewidth=1.5, label="sent")
    ax.plot(ts, smooth(rate_out), color=BLUE_RAMP[2], label="processed")
    ax.set_ylabel("events per second")
    ax.yaxis.set_major_formatter(thousands)
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper right", fontsize=8, ncol=2)
    ax.set_title("HPA run %d: a 3x burst, then back to the base rate" % r["round"], loc="left")
    ax = axes[1]
    ax.step(ts, [x["ready"] for x in s], where="post", color=BLUE_RAMP[2], label="ready pods")
    ax.step(ts, [x.get("hpa_desired") or 0 for x in s], where="post", color=ORANGE, linestyle=(0, (4, 2)),
            linewidth=1.5, label="HPA wants")
    ax.set_ylabel("processor pods")
    ax.set_yticks(range(0, 7))
    ax.set_ylim(0, 6.6)
    ax.legend(loc="upper right", fontsize=8, ncol=2)
    ax = axes[2]
    cpu = [x.get("hpa_cpu_pct") for x in s]
    ax.plot(ts, cpu, color=BLUE_RAMP[2])
    ax.axhline(HPA_TARGET_PCT, color=ORANGE, linestyle=(0, (4, 2)), linewidth=1.5)
    ax.text(ts[-1], HPA_TARGET_PCT + 2, "HPA target", ha="right", va="bottom",
            fontsize=8, color=INK2)
    ax.set_ylabel("CPU (% of request)")
    ax.set_ylim(0, max([c for c in cpu if c is not None] + [HPA_TARGET_PCT]) * 1.25)
    ax = axes[3]
    ax.plot(ts, [x["lag"] for x in s], color=BLUE_RAMP[3])
    ax.set_ylabel("lag (events)")
    ax.yaxis.set_major_formatter(thousands)
    ax.set_ylim(bottom=0)
    secs_label(ax)
    edges = [0]
    for secs, _rate in r["profile"]:
        edges.append(edges[-1] + secs)
    for a in axes:
        a.axvspan(edges[1], edges[2], color="#fdeadf", zorder=0, linewidth=0)
    axes[0].text((edges[1] + edges[2]) / 2, axes[0].get_ylim()[1] * 0.04, "burst", ha="center", color=INK2, fontsize=8)
    fig.align_ylabels(axes)
    save(fig, folder, name)


def smooth(values, k=3):
    out = []
    for i in range(len(values)):
        window = [v for v in values[max(0, i - k + 1):i + 1] if v is not None]
        out.append(sum(window) / len(window) if window else None)
    return out


def plot_partitions(runs, rows, folder, name):
    """Share of the events each partition got in the E1 runs: the partition key is the pickup zone."""
    shares = defaultdict(list)
    for row in rows:
        s = runs[row["run"]]["samples"]
        first, last = s[0]["high_p"], s[-1]["high_p"]
        total = sum(last) - sum(first)
        for p, (a, b) in enumerate(zip(first, last)):
            shares[p].append(100.0 * (b - a) / total)
    ps = sorted(shares)
    fig, ax = plt.subplots(figsize=(4.6, 2.6))
    ax.bar(ps, [statistics.mean(shares[p]) for p in ps], width=0.6, color=BLUE_RAMP[1])
    even = 100.0 / len(ps)
    ax.axhline(even, color=ORANGE, linestyle=(0, (4, 2)), linewidth=1.5)
    ax.set_xlim(ps[0] - 0.6, ps[-1] + 0.6)
    ax.text(ps[-1] + 0.7, even, "even split\n(%.1f%%)" % even, ha="left", va="center", fontsize=8, color=INK2, clip_on=False)
    for p in ps:
        ax.text(p, statistics.mean(shares[p]) + 0.5, "%.1f%%" % statistics.mean(shares[p]), ha="center", va="bottom",
                fontsize=8, color=INK, bbox=dict(facecolor="white", edgecolor="none", pad=0.6))
    ax.set_ylim(0, max(statistics.mean(shares[p]) for p in ps) * 1.15)
    ax.set_title("Events per partition (key = pickup zone, all E1 runs)", loc="left")
    ax.set_xlabel("partition")
    ax.set_ylabel("share of events (%)")
    ax.set_xticks(ps)
    save(fig, folder, name)


def table_md(rows, key, key_label):
    lines = ["| %s | run | sent/s | processed/s | max lag | lag drained in | p50 | p95 | p99 | dups |" % key_label,
             "|---|---|---|---|---|---|---|---|---|---|"]
    for row in sorted(rows, key=lambda r: (r[key], r["round"])):
        lines.append("| {k:,} | {round} | {o:,.0f} | {t:,.0f} | {ml:,} | {dr} | {p50} | {p95} | {p99} | {dup} |".format(
            k=row[key], round=row["round"], o=row["offered_per_s"], t=row["throughput_per_s"], ml=row["max_lag"],
            dr="-" if row["drain_s"] is None else "%.0f s" % row["drain_s"],
            p50=fmt_s(row["p50_ms"]), p95=fmt_s(row["p95_ms"]), p99=fmt_s(row["p99_ms"]), dup=row["duplicates"]))
    return "\n".join(lines)


def fmt_s(ms):
    return "-" if ms is None else ("%.2f s" % (ms / 1000.0) if ms < 10000 else "%.0f s" % (ms / 1000.0))


def main():
    src = sys.argv[1] if len(sys.argv) > 1 else "results"
    figs = sys.argv[2] if len(sys.argv) > 2 else "docs/final/fig"
    os.makedirs(figs, exist_ok=True)
    runs = load(src)
    rows = [summarize(run, d) for run, d in sorted(runs.items())]
    with open(os.path.join(src, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    md = []
    e1 = [r for r in rows if r["experiment"] == "e1"]
    e2 = [r for r in rows if r["experiment"] == "e2"]
    hpa = [r for r in rows if r["experiment"] == "hpa"]
    if e1:
        plot_rate_vs(e1, figs, "e1_throughput.png", "target_rate", "target rate (events per second)",
                     "E1: events processed per second, 2 pods")
        plot_latency_vs(e1, figs, "e1_latency.png", "target_rate", "target rate (events per second)",
                        "E1: wait time per event, 2 pods")
        plot_lag(runs, e1, figs, "e1_lag.png", "target_rate", "{:,}/s", "E1: lag during each run, 2 pods")
        plot_partitions(runs, e1, figs, "partitions.png")
        md += ["## E1", table_md(e1, "target_rate", "target rate/s")]
    if e2:
        one = mean([r for r in e2 if r["pods"] == 1], "throughput_per_s")

        def ideal(pods):
            """1 pod's rate x pods"""
            return min(one * pods, mean(e2, "offered_per_s"))
        plot_rate_vs(e2, figs, "e2_throughput.png", "pods", "processor pods",
                     "E2: events processed per second at %s/s" % "{:,}".format(e2[0]["target_rate"]),
                     ideal=ideal if one is not None else None)
        plot_latency_vs(e2, figs, "e2_latency.png", "pods", "processor pods", "E2: wait time per event")
        plot_lag(runs, e2, figs, "e2_lag.png", "pods", "{} pods", "E2: lag during each run")
        md += ["## E2", table_md(e2, "pods", "pods")]
    for row in hpa:
        plot_hpa(runs, row["run"], figs, "hpa_r%d.png" % row["round"])
    if hpa:
        md += ["## HPA", table_md(hpa, "target_rate", "base rate/s")]
    with open(os.path.join(src, "summary.md"), "w") as f:
        f.write("\n\n".join(md) + "\n")
    print("\n\n".join(md))


if __name__ == "__main__":
    main()
