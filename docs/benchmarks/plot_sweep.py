#!/usr/bin/env python3
"""Plots dfbench sweep CSVs: throughput and end-to-end latency vs offered load.

    python3 docs/benchmarks/plot_sweep.py docs/benchmarks/<date> docs/img/bench.png
"""
import csv
import glob
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

src, out = sys.argv[1], sys.argv[2]
series = {}
for path in sorted(glob.glob(os.path.join(src, "*.csv"))):
    name = os.path.basename(path)[:-4]
    if name.startswith("workers-") or name.startswith("replay"):
        continue
    rows = list(csv.DictReader(open(path)))
    if rows:
        series[name] = rows

colors = {"baseline": "#5e6b7e", "pollers-8-16": "#2747d8", "async-commit": "#a65f00"}
fig, (a, b) = plt.subplots(1, 2, figsize=(11, 4.2))
for name, rows in series.items():
    x = [float(r["rate_wf_s"]) for r in rows]
    c = colors.get(name, None)
    a.plot(x, [float(r["throughput_wf_s"]) for r in rows], "o-", color=c, label=name)
    b.plot(x, [float(r["e2e_p99_ms"]) for r in rows], "o-", color=c, label=f"{name} p99")
    b.plot(x, [float(r["e2e_p50_ms"]) for r in rows], "o--", color=c, alpha=0.6, label=f"{name} p50")
lim = max(float(r["rate_wf_s"]) for rows in series.values() for r in rows)
a.plot([0, lim], [0, lim], ":", color="#bbb", label="offered = completed")
a.set_xlabel("offered load (workflow starts/s, open loop)")
a.set_ylabel("completed workflows/s")
a.set_title("Throughput")
a.grid(True, alpha=0.3)
a.legend(fontsize=8)
b.set_xlabel("offered load (workflow starts/s)")
b.set_ylabel("start → close latency (ms)")
b.set_yscale("log")
b.set_title("End-to-end latency (payment: 3 activities + 100-ms timer)")
b.grid(True, which="both", alpha=0.3)
b.legend(fontsize=7)
fig.tight_layout()
fig.savefig(out, dpi=130)
print("wrote", out)
