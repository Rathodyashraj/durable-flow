#!/usr/bin/env python3
"""Plots replay cost with and without the sticky cache.

    DF_REPLAY_COST=1 go test -run TestReplayCostTable -v ./sdk/worker/ | grep -E '^(activities|[0-9]+,)' > docs/benchmarks/replay-cost.csv
    python3 docs/benchmarks/plot_replay_cost.py docs/benchmarks/replay-cost.csv docs/img/replay-cost.png
"""
import csv
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

src, out = sys.argv[1], sys.argv[2]
rows = list(csv.DictReader(open(src)))
n = [int(r["activities"]) for r in rows]
nocache = [float(r["all_tasks_no_cache_ms"]) for r in rows]
cache = [float(r["all_tasks_cache_ms"]) for r in rows]
per_event = [float(r["us_per_event"]) for r in rows]

fig, (a, b) = plt.subplots(1, 2, figsize=(11, 4.2))
a.plot(n, nocache, "o-", color="#c0392b", label="no cache: every task replays all history (O(N²))")
a.plot(n, cache, "o-", color="#2471a3", label="sticky cache: new events only (O(N))")
a.set_xlabel("activities in the run (≈6 events each)")
a.set_ylabel("worker CPU for all workflow tasks of one run (ms)")
a.set_yscale("log")
a.grid(True, which="both", alpha=0.3)
a.legend(fontsize=8)
a.set_title("Replay work per run")
for x, y1, y2 in zip(n, nocache, cache):
    if x in (n[-1],):
        a.annotate(f"{y1 / y2:.0f}× less", (x, y2), textcoords="offset points", xytext=(-60, 12), fontsize=8)

b.plot([int(r["events"]) for r in rows], per_event, "o-", color="#555")
b.set_xlabel("history length (events)")
b.set_ylabel("µs per event (one full replay)")
b.set_ylim(0, max(per_event) * 1.5)
b.grid(True, alpha=0.3)
b.set_title("Full-replay cost is linear in history length")
fig.tight_layout()
fig.savefig(out, dpi=130)
print("wrote", out)
