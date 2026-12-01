#!/usr/bin/env python
"""Summarise aragorn.omnicorp's shadow-mode records.

  python scripts/omnicorp_shadow_report.py logs/omnicorp_shadow.jsonl

With OMNICORP_SHARED_COUNTS_BACKEND=shadow the worker answers every query
from the shared-counts LMDB, reads the CSR file alongside, and appends one
JSON line per query to OMNICORP_SHADOW_LOG_PATH: how long each lookup took
and whether the counts agreed. This prints the totals. Exits 1 if any query
disagreed or its CSR lookup failed, so it can gate a rollout.
"""

import argparse
import json
import sys


def percentile(values, fraction):
    """Nearest-rank percentile of a non-empty list."""
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def load(paths):
    records = []
    for path in paths:
        with open(path, encoding="utf-8") as f:
            for number, line in enumerate(f, 1):
                if not line.strip():
                    continue
                try:
                    records.append(json.loads(line))
                except ValueError:
                    print(f"{path}:{number}: not JSON, skipped", file=sys.stderr)
    return records


def summarise(records, slowest=10):
    """The report as a list of lines, and whether every query agreed."""
    timed = [r for r in records if "csr_ms" in r]
    failed = [r for r in records if r.get("parity") is False]
    errored = [r for r in records if "error" in r]
    lines = [
        f"queries: {len(records)}",
        f"parity:  {len(timed) - len(failed)} ok, {len(failed)} FAILED, "
        f"{len(errored)} CSR errors",
    ]
    if timed:
        lmdb = [r["lmdb_ms"] for r in timed]
        csr = [r["csr_ms"] for r in timed]
        ratios = [r["lmdb_ms"] / r["csr_ms"] for r in timed if r["csr_ms"]]
        lines.append(
            f"pairs:   {sum(r['pairs'] for r in timed):,} looked up, "
            f"{sum(r.get('hits', 0) for r in timed):,} with a count"
        )
        lines.append("")
        lines.append(f"{'':10}{'lmdb ms':>14}{'csr ms':>14}")
        for label, pick in (
            ("total", sum),
            ("median", lambda v: percentile(v, 0.5)),
            ("p95", lambda v: percentile(v, 0.95)),
            ("max", max),
        ):
            lines.append(f"{label:10}{pick(lmdb):>14,.1f}{pick(csr):>14,.1f}")
        lines.append("")
        if sum(csr):
            lines.append(f"speedup, all lookups together: {sum(lmdb) / sum(csr):.1f}x")
        if ratios:
            lines.append(
                f"speedup per query: median {percentile(ratios, 0.5):.1f}x, "
                f"worst {min(ratios):.1f}x, best {max(ratios):.1f}x"
            )
        lines.append("")
        lines.append(f"slowest {min(slowest, len(timed))} queries on the LMDB:")
        lines.append(f"  {'pairs':>12}{'lmdb ms':>12}{'csr ms':>12}  response_id")
        for r in sorted(timed, key=lambda r: -r["lmdb_ms"])[:slowest]:
            lines.append(
                f"  {r['pairs']:>12,}{r['lmdb_ms']:>12,.1f}{r['csr_ms']:>12,.1f}"
                f"  {r.get('response_id')}"
            )
    for r in failed:
        lines.append("")
        lines.append(
            f"PARITY FAILED {r.get('response_id')} at {r.get('timestamp')}: "
            f"{r['mismatches']:,} of {r['pairs']:,} pairs differ"
        )
        for example in r.get("mismatch_examples", []):
            lines.append(
                f"  {example['pair']}: lmdb {example['lmdb']}, csr {example['csr']}"
            )
    for r in errored:
        lines.append("")
        lines.append(
            f"CSR ERROR {r.get('response_id')} at {r.get('timestamp')}: {r['error']}"
        )
    return lines, not failed and not errored


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("paths", nargs="+", help="shadow record file(s)")
    parser.add_argument("--slowest", type=int, default=10)
    args = parser.parse_args()
    lines, agreed = summarise(load(args.paths), args.slowest)
    print("\n".join(lines))
    sys.exit(0 if agreed else 1)


if __name__ == "__main__":
    main()
