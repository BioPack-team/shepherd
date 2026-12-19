#!/usr/bin/env python3
"""Summarise a split-vs-fused sweep (run.py's JSON lines) as Markdown.

    python benchmarks/split_vs_fused/report.py results.jsonl > report.md

- **Service time**: each layout's latency for one query at a time (the
  ``--calibrate`` runs), with each stage's own time from the workers' monitor
  durations. Nothing queues, so this is the per-query cost of the layout.
- **Under load**: for each arrival rate, the throughput achieved (queries over
  the span from the first submit to the last completion), and latency
  percentiles per query size. ``wait`` is the median latency less the
  median service time: what a query spent queued behind others.
"""

import gzip
import json
import statistics
import sys
from collections import defaultdict


def pct(values, p):
    values = sorted(values)
    if not values:
        return float("nan")
    k = (len(values) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (k - lo)


def fmt_s(ms):
    return "–" if ms != ms else f"{ms / 1000:.2f} s"


def main(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as f:
        rows = [json.loads(line) for line in f if line.strip()]
    layouts = list(dict.fromkeys(r["layout"] for r in rows if "layout" in r))
    sizes = list(dict.fromkeys(r["size"] for r in rows if "size" in r))

    service = defaultdict(list)
    stages = defaultdict(lambda: defaultdict(list))
    load = defaultdict(list)
    for r in rows:
        if "layout" not in r:
            continue
        key = (r["layout"], r["size"])
        if r["rate"] == 0:
            if "stages_ms" in r:
                for stream, values in r["stages_ms"].items():
                    stages[key][stream].extend(values)
            elif r.get("ok"):
                service[key].append(r["latency_ms"])
        else:
            load[(r["layout"], r["rate"])].append(r)

    out = []
    scorer = next((r["scorer"] for r in rows if "scorer" in r), "?")
    out.append(f"Scorer: `{scorer}`.\n")
    out.append("## Service time (one query at a time)\n")
    out.append("| layout | size | latency (median) | stages (median) |")
    out.append("|---|---|---|---|")
    med_service = {}
    for layout in layouts:
        for size in sizes:
            key = (layout, size)
            if not service[key]:
                continue
            med_service[key] = statistics.median(service[key])
            parts = ", ".join(
                f"{stream} {fmt_s(statistics.median(v))}"
                for stream, v in stages[key].items()
            )
            out.append(f"| {layout} | {size} | {fmt_s(med_service[key])} | {parts} |")
    out.append("")

    rates = sorted({rate for _layout, rate in load})
    out.append("## Under load\n")
    header = "| rate (q/s) | layout | throughput (q/s) | failed |"
    sep = "|---|---|---|---|"
    for size in sizes:
        header += f" {size} p50 | {size} p95 | {size} wait |"
        sep += "---|---|---|"
    out.append(header)
    out.append(sep)
    for rate in rates:
        for layout in layouts:
            rs = load.get((layout, rate))
            if not rs:
                continue
            ok = [r for r in rs if r.get("ok")]
            failed = len(rs) - len(ok)
            span = (
                max(r["done_ms"] for r in ok) - min(r["submitted_ms"] for r in ok)
            ) / 1000
            line = f"| {rate:g} | {layout} | {len(ok) / span:.2f} | {failed} |"
            for size in sizes:
                lat = [r["latency_ms"] for r in ok if r["size"] == size]
                wait = (
                    statistics.median(lat) - med_service.get((layout, size), 0)
                    if lat
                    else float("nan")
                )
                line += f" {fmt_s(pct(lat, 50))} | {fmt_s(pct(lat, 95))} | {fmt_s(max(wait, 0))} |"
            out.append(line)
    print("\n".join(out))


if __name__ == "__main__":
    main(sys.argv[1])
