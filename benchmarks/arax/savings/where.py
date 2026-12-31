"""Where the time of each benchmark run went, and how fast this machine is.

    python benchmarks/arax/savings/where.py savings_results [mvp2-increased-large ...]

Reads the runs that ``run.py`` saved, switches on or off, and runs no query. The
machine checks tell a slow container (an emulated CPU, a slow mount) from a slow
step. Prints no Retriever address and nothing from ``.env``.
"""

import glob
import gzip
import json
import os
import platform
import random
import sqlite3
import sys
import time

# The same checks on the machine docs/ARAX_EXPERIMENTS.md was measured on
# (the reads: once the file is in memory)
REFERENCE = {"python": 0.17, "json": 0.08, "sqlite": 0.03}


def machine() -> None:
    def line(label, value):
        print(f"  {label:<34}{value}")

    print("Machine")
    line("platform", platform.platform())
    try:
        with open("/proc/cpuinfo") as f:
            models = {x.split(":", 1)[1].strip() for x in f if "model name" in x}
        line("cpu", f"{os.cpu_count()} x {', '.join(models) or 'not named'}")
    except OSError:
        pass

    started = time.perf_counter()
    total = 0
    for i in range(5_000_000):
        total += i & 7
    took = time.perf_counter() - started
    line("Python loop", f"{took:.2f} s   (reference {REFERENCE['python']} s)")

    text = json.dumps([{"id": i, "values": ["a", "b"] * 5} for i in range(100_000)])
    started = time.perf_counter()
    json.loads(text)
    took = time.perf_counter() - started
    line("JSON parse", f"{took:.2f} s   (reference {REFERENCE['json']} s)")

    from shepherd_utils import arax_experiments
    from shepherd_utils.data_download import ARAX_XCRG_TF_EDGES, arax_db_path

    path = arax_experiments.TF_STORE or arax_db_path(ARAX_XCRG_TF_EDGES)
    if not os.path.exists(path):
        line("TF edge file", f"none at {path}")
        return
    line("TF edge file", f"{path}, {os.path.getsize(path) / 1e6:.0f} MB")
    where = os.path.realpath(path)
    with open("/proc/mounts") as f:
        mounts = [x.split()[:3] for x in f]
    mount = max((m for m in mounts if where.startswith(m[1])), key=lambda m: len(m[1]))
    line("its filesystem", mount[2])
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    con.execute("PRAGMA mmap_size=8589934592")
    last = con.execute("SELECT max(id) FROM edges").fetchone()[0]
    ids = random.Random(0).sample(range(last), 5000)
    for label in ("5,000 edges read from it", "the same again"):
        started = time.perf_counter()
        for i in ids:
            con.execute("SELECT json FROM edges WHERE id = ?", (i,)).fetchone()
        took = time.perf_counter() - started
        line(label, f"{took:.2f} s   (reference {REFERENCE['sqlite']} s)")


def show(path: str) -> None:
    with gzip.open(path, "rt") as f:
        run = json.load(f)
    query, variant, repeat = os.path.basename(path)[: -len(".json.gz")].split("__")
    switches = "off" if variant == "baseline" else f"on ({variant.count(',') + 1})"
    usage, tape = run["usage"], run.get("tape") or {}
    print(f"\n{query}, switches {switches}, run {repeat}")
    print(
        f"  wall {usage['wall_ms'] / 1000:.1f} s, CPU {usage['cpu_ms'] / 1000:.1f} s,"
        f" setup before the clock {run['setup_seconds']:.1f} s;"
        f" major faults {usage.get('major_faults')},"
        f" block reads {usage.get('block_reads')}"
    )
    print(
        f"  Retriever: {tape.get('hits')} from the tape"
        f" ({tape.get('hits_seconds') or 0:.1f} s), {tape.get('misses')} new"
        f" ({tape.get('misses_seconds') or 0:.1f} s), {tape.get('errors')} errors"
    )
    if run.get("tf_file_unused"):
        print("  The TF edge file was NOT used")
    if run.get("error"):
        print(f"  error: {run['error']}")
    shortest = usage["wall_ms"] / 100
    for span in run["spans"]:
        if span["ms"] >= shortest:
            cpu = (span.get("cpu_ms") or 0) / 1000
            name = "  " * span["depth"] + span["name"]
            print(f"    {name:<52}{span['ms'] / 1000:8.1f} s {cpu:8.1f} s CPU")
        for key, value in (span.get("attributes") or {}).items():
            if key.endswith(".ms") and value >= shortest:
                print(f"      · {key}: {value / 1000:.1f} s")
    steps = [s for s in run["spans"] if s["depth"] == 1]
    rest = usage["wall_ms"] - sum(s["ms"] for s in steps)
    rest_cpu = usage["cpu_ms"] - sum(s.get("cpu_ms") or 0 for s in steps)
    name = "  (in none of these steps)"
    print(f"    {name:<52}{rest / 1000:8.1f} s {rest_cpu / 1000:8.1f} s CPU")
    for step, seconds in (run.get("compact_timings") or {}).items():
        print(f"      xCRG, {step:<42}{seconds:8.1f} s")


def main() -> None:
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    out, only = sys.argv[1], sys.argv[2:]
    machine()
    for path in sorted(glob.glob(os.path.join(out, "runs", "*.json.gz"))):
        name = os.path.basename(path)
        if name.endswith((".answer.json.gz", "__profile.json.gz")):
            continue
        if not only or name.split("__")[0] in only:
            show(path)


if __name__ == "__main__":
    main()
