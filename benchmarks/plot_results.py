#!/usr/bin/env python3
"""Summarize raw benchmark measurements and render submission-ready figures."""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
import math
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

GROUP = ("backend", "experiment", "size_mb", "clients", "delay_ms", "loss_pct", "rate_mbit", "phase")
BACKEND_LABEL = {"sqlite": "SQLite", "raft": "Raft"}
COLOR = {"sqlite": "#225F9D", "raft": "#AE4B1A"}


def read_csv(path):
    if not path.exists():
        return []
    with path.open(newline="") as file:
        return list(csv.DictReader(file))


def percentile(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(p * len(values)) - 1)] if values else math.nan


def median(values):
    return statistics.median(values) if values else math.nan


def summary(requests, batches):
    latency, trials = defaultdict(list), defaultdict(list)
    for row in requests:
        if row["success"] == "1":
            latency[tuple(row[name] for name in GROUP)].append(float(row["latency_ms"]))
    for row in batches:
        trials[tuple(row[name] for name in GROUP)].append(row)
    for key, rows in trials.items():
        goodput = [float(row["goodput_mbps"]) for row in rows]
        durations = latency[key]
        total = sum(int(row["requests"]) for row in rows)
        successful = sum(int(row["successful"]) for row in rows)
        payload = sum(int(row["payload_bytes"]) for row in rows)
        replica = sum(int(row["replica_payload_bytes"]) for row in rows)
        yield {**dict(zip(GROUP, key, strict=True)), "trials": len(rows), "requests": total,
               "success_rate": successful / total, "failures": total - successful,
               "median_latency_ms": median(durations), "p95_latency_ms": percentile(durations, 0.95),
               "median_goodput_mbps": median(goodput), "min_goodput_mbps": min(goodput),
               "max_goodput_mbps": max(goodput), "replica_payload_factor": replica / payload if payload else "",
               "median_data_tx_bytes": median([int(row["data_tx_bytes"]) for row in rows]),
               "median_raft_tx_bytes": median([int(row["raft_tx_bytes"]) for row in rows]),
               "tcp_retrans_segments": sum(int(row["tcp_retrans_segments"]) for row in rows)}


def draw_line(ax, x, mid, low, high, label, backend, marker, linestyle):
    color = COLOR[backend]
    ax.plot(x, mid, color=color, marker=marker, linestyle=linestyle, label=label, linewidth=1.7)
    if low is not None and high is not None:
        ax.fill_between(x, low, high, color=color, alpha=0.12, linewidth=0)


def save_chart(out, filename, title, xlabel, ylabel, lines, *, logx=False):
    if not lines:
        return
    fig, ax = plt.subplots(figsize=(7.25, 4.25), layout="constrained")
    for line in lines:
        draw_line(ax, *line)
    ax.set(title=title, xlabel=xlabel, ylabel=ylabel, ylim=(0, None))
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.25, linewidth=0.8)
    if logx:
        ax.set_xscale("log")
    ticks = sorted({item for line in lines for item in line[0]})
    ax.set_xticks(ticks, labels=[f"{value:g}" for value in ticks])
    ax.legend(frameon=False, fontsize=9)
    fig.savefig(out / f"{filename}.png", dpi=170)
    plt.close(fig)


def performance_lines(rows, experiment, x_axis, phases, metric, restrict=lambda _: True):
    lines = []
    for backend, label in BACKEND_LABEL.items():
        for index, phase in enumerate(phases):
            chosen = [row for row in rows if row["backend"] == backend and row["experiment"] == experiment
                      and row["phase"] == phase and restrict(row)]
            chosen.sort(key=lambda row: float(row[x_axis]))
            if not chosen:
                continue
            xs = [float(row[x_axis]) for row in chosen]
            ys = [row[metric] for row in chosen]
            low = high = None
            if metric == "median_goodput_mbps":
                low = [row["min_goodput_mbps"] for row in chosen]
                high = [row["max_goodput_mbps"] for row in chosen]
            elif metric == "median_latency_ms":
                high = [row["p95_latency_ms"] for row in chosen]
                low = ys
            lines.append((xs, ys, low, high, f"{label} {phase}", backend, ("o", "s")[index], ("-", "--")[index]))
    return lines


def times_lines(rows):
    lines = []
    for backend, label in BACKEND_LABEL.items():
        grouped = defaultdict(list)
        for row in rows:
            if row["backend"] == backend:
                grouped[int(row["delay_ms"])].append(row)
        xs = sorted(grouped)
        for stage, marker, style in (("election", "s", "--"), ("service", "o", "-"), ("workers", "^", ":")):
            key = f"{stage}_ms"
            values = [(x, [float(row[key]) for row in grouped[x] if row[key]]) for x in xs]
            values = [(x, times) for x, times in values if times]
            if values:
                lines.append(([x for x, _ in values], [median(times) for _, times in values],
                              [min(times) for _, times in values], [max(times) for _, times in values],
                              f"{label} {stage}", backend, marker, style))
    return lines


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    requests = read_csv(args.results / "requests.csv")
    batches = read_csv(args.results / "batches.csv")
    failover = read_csv(args.results / "failover.csv")
    if not batches and not failover:
        parser.error("results directory has no benchmark data")
    rows = list(summary(requests, batches))
    if rows:
        with (args.results / "summary.csv").open("w", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    charts = args.results / "charts"
    charts.mkdir(exist_ok=True)

    for phase in ("upload", "download"):
        save_chart(charts, f"{phase}-by-file-size", f"{phase.title()} goodput by file size",
                   "File size (MB), one client", "Median goodput (Mbit/s)",
                   performance_lines(rows, "baseline", "size_mb", [phase], "median_goodput_mbps",
                                     lambda row: row["clients"] == "1"), logx=True)
    save_chart(charts, "upload-latency-by-delay", "Upload latency under worker-link delay",
               "Added one-way delay (ms)", "Upload latency (ms), median to p95",
               performance_lines(rows, "latency", "delay_ms", ["upload"], "median_latency_ms"))
    for experiment, axis, title, xlabel in (
        ("loss", "loss_pct", "Goodput under packet loss", "Packet loss per direction (%)"),
        ("bandwidth", "rate_mbit", "Goodput under bandwidth limits", "Egress rate limit (Mbit/s)"),
    ):
        save_chart(charts, f"goodput-by-{experiment}", title, xlabel, "Median goodput (Mbit/s)",
                   performance_lines(rows, experiment, axis, ["upload", "download"], "median_goodput_mbps"))
    save_chart(charts, "goodput-by-clients", "Aggregate goodput with concurrent clients",
               "Concurrent clients, 10 MB per client", "Median aggregate goodput (Mbit/s)",
               performance_lines(rows, "baseline", "clients", ["upload", "download"], "median_goodput_mbps",
                                 lambda row: row["size_mb"] == "10"))
    save_chart(charts, "metadata-by-raft-delay", "Metadata acknowledgments under Raft link delay",
               "Added one-way Raft delay (ms)", "Client latency (ms), median to p95",
               performance_lines(rows, "consensus", "delay_ms", ["create", "patch"], "median_latency_ms"))
    save_chart(charts, "recovery-by-raft-delay", "Controller failure and recovery",
               "Added one-way Raft delay (ms)", "Time since kill command (ms)",
               times_lines(failover))


if __name__ == "__main__":
    main()
