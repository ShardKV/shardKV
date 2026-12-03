#!/usr/bin/env python3
import csv
import os
import statistics
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "docs", "results", "experiments")
BEFORE = os.path.join(ROOT, "docs", "results", "experiments-before-fix")
OUT = os.path.join(ROOT, "docs", "results", "plots")


def load(path):
    runs = defaultdict(lambda: {"tput": 0.0, "p50": [], "p99": 0.0})
    with open(path) as f:
        for row in csv.DictReader(f):
            r = runs[(row["setting"], row["rep"])]
            r["tput"] += float(row["throughput"])
            r["p50"].append(float(row["p50_us"]))
            r["p99"] = max(r["p99"], float(row["p99_us"]))
    agg = defaultdict(lambda: {"tput": [], "p50": [], "p99": []})
    for (setting, _), r in runs.items():
        agg[setting]["tput"].append(r["tput"])
        agg[setting]["p50"].append(statistics.mean(r["p50"]))
        agg[setting]["p99"].append(r["p99"])
    out = {}
    for setting, a in agg.items():
        params = dict(kv.split("=") for kv in setting.split(";"))
        out[setting] = {"params": params}
        for k, v in a.items():
            out[setting][k] = (statistics.mean(v), statistics.pstdev(v))
    return out


def select(data, **want):
    return [d for d in data.values() if all(d["params"].get(k) == str(v) for k, v in want.items())]


def save(fig, name):
    fig.tight_layout()
    path = os.path.join(OUT, name)
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print("wrote", path)


def log2_axis(ax):
    ax.set_xscale("log", base=2)
    ax.set_xticks([1, 2, 4, 8, 16, 32])
    ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())


def e1_lines(data, metric, scale, ylabel, title, name, show_err=True):
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for mix, mixname in (("50", "50/50"), ("5", "95/5")):
        for dist in ("uniform", "zipf"):
            rows = sorted(select(data, mix=mix, dist=dist), key=lambda d: int(d["params"]["threads"]))
            if not rows:
                continue
            x = [int(d["params"]["threads"]) for d in rows]
            y = [d[metric][0] / scale for d in rows]
            e = [d[metric][1] / scale for d in rows] if show_err else None
            ax.errorbar(x, y, yerr=e, marker="o", capsize=3,
                        linestyle="-" if dist == "uniform" else "--", label=f"{mixname} reads/writes, {dist}")
    log2_axis(ax)
    ax.set_xlabel("client threads")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(True, alpha=0.3)
    ax.legend()
    save(fig, name)


def e2_plot(data):
    rows = sorted(data.values(), key=lambda d: int(d["params"]["shards"]))
    x = [int(d["params"]["shards"]) for d in rows]
    y = [d["tput"][0] for d in rows]
    e = [d["tput"][1] for d in rows]
    fig, ax = plt.subplots(figsize=(6, 4.5))
    ax.errorbar(x, y, yerr=e, marker="o", capsize=3, label="measured")
    ax.plot(x, [y[0] * s / x[0] for s in x], linestyle="--", color="gray", label="ideal linear scaling")
    for xi, yi in zip(x, y):
        ax.annotate(f"{yi / y[0]:.2f}x", (xi, yi), textcoords="offset points", xytext=(6, -16))
    ax.set_xticks(x)
    ax.set_xlim(0.7, 4.4)
    ax.margins(y=0.15)
    ax.set_xlabel("shards (3-node chain each, 16 client threads per shard)")
    ax.set_ylabel("total throughput (ops/s)")
    ax.set_title("E2: throughput vs number of shards")
    ax.grid(True, alpha=0.3)
    ax.legend()
    save(fig, "e2_scaling.png")


def e3_bars(data, threads, metric, scale, ylabel, title, name):
    chains = [1, 2, 3]
    width = 0.38
    fig, ax = plt.subplots(figsize=(6, 4.5))
    for i, (fs, label) in enumerate((("0", "fsync off"), ("1", "fsync on"))):
        ys, es = [], []
        for c in chains:
            rows = select(data, chain=c, fsync=fs, threads=threads)
            ys.append(rows[0][metric][0] / scale if rows else 0)
            es.append(rows[0][metric][1] / scale if rows else 0)
        pos = [c + (i - 0.5) * width for c in chains]
        ax.bar(pos, ys, width, yerr=es, capsize=3, label=label)
        for p, yv, ev in zip(pos, ys, es):
            ax.text(p, yv + ev, f"{yv:.0f}", ha="center", va="bottom", fontsize=8)
    ax.set_xticks(chains)
    ax.set_xticklabels([f"{c} node{'s' if c > 1 else ''}" for c in chains])
    ax.set_xlabel("chain length")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(True, axis="y", alpha=0.3)
    ax.legend()
    save(fig, name)


def before_after(after):
    path = os.path.join(BEFORE, "e1.csv")
    if not os.path.exists(path):
        print("no before-fix results, skipping before_after.png")
        return
    before = load(path)
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for data, label, style in ((before, "before the fixes", "--"), (after, "after the fixes", "-")):
        for mix, mixname in (("50", "50/50"), ("5", "95/5")):
            rows = sorted(select(data, mix=mix, dist="uniform"), key=lambda d: int(d["params"]["threads"]))
            x = [int(d["params"]["threads"]) for d in rows]
            y = [d["tput"][0] for d in rows]
            ax.plot(x, y, marker="o", linestyle=style, label=f"{mixname}, {label}")
    log2_axis(ax)
    ax.set_xlabel("client threads")
    ax.set_ylabel("total throughput (ops/s)")
    ax.set_title("E1 throughput before and after the server wake-up fixes (uniform keys)")
    ax.grid(True, alpha=0.3)
    ax.legend()
    save(fig, "before_after.png")


def main():
    os.makedirs(OUT, exist_ok=True)
    e1 = load(os.path.join(RES, "e1.csv"))
    e2 = load(os.path.join(RES, "e2.csv"))
    e3 = load(os.path.join(RES, "e3.csv"))
    e1_lines(e1, "tput", 1, "total throughput (ops/s)", "E1: throughput vs client threads (3-node chain)",
             "e1_throughput.png")
    e1_lines(e1, "p99", 1000, "p99 latency (ms)", "E1: p99 latency vs client threads (3-node chain)",
             "e1_p99.png", show_err=False)
    e2_plot(e2)
    e3_bars(e3, 8, "tput", 1, "write throughput (ops/s)", "E3: write throughput, 8 client threads",
            "e3_throughput.png")
    e3_bars(e3, 1, "p50", 1, "median write latency (µs)", "E3: write latency, 1 client thread",
            "e3_latency.png")
    before_after(e1)


if __name__ == "__main__":
    main()
