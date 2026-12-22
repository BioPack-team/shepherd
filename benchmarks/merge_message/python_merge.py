"""Run merge_message's real merge, pass by pass, on a generated workload and
time each phase.

What a pool child does for one pass (``merge_messages_by_ids``), without
Redis: load the query, the accumulated response and the pass's callbacks
(zstd + orjson), lift each callback's logs, fold them in with ``merge_pass``,
then ``prepare_stored_response``, orjson and zstd to store the result. The
stored bytes of one pass are the accumulator the next pass loads, as in
production.

    python python_merge.py out/default --schedule 1,2,4,4 --repeat 3 \
        --out out/python.json --save-message out/python.final.json.zst

``--schedule`` is the number of callbacks folded by each pass, in callback
order (``all`` = one pass; ``each`` = one callback per pass). The times are
the median over ``--repeat`` runs of the whole schedule. ``--profile`` prints
a cProfile of the merge phase instead.
"""

import argparse
import cProfile
import gc
import json
import logging
import pstats
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path

import orjson

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from shepherd_utils import shared  # noqa: E402
from shepherd_utils.db import compress_blob, decompress_frame  # noqa: E402
from shepherd_utils.trapi import prepare_stored_response  # noqa: E402
from workers.merge_message import worker  # noqa: E402

LOGGER = logging.getLogger("bench")
LOGGER.addHandler(logging.NullHandler())
LOGGER.propagate = False

# merge_pass's steps, timed by wrapping the names worker.py calls them by.
SUB_PHASES = [
    "merge_kgraph",
    "_merge_aux_graphs",
    "filter_repeated_nodes",
    "filter_promiscuous_results",
    "queries_equivalent",
    "merge_results_by_node",
]


class Timer:
    def __init__(self):
        self.t = defaultdict(float)

    def wrap(self, name, fn):
        def timed(*a, **kw):
            t0 = time.perf_counter()
            try:
                return fn(*a, **kw)
            finally:
                self.t[name] += time.perf_counter() - t0

        return timed


def _stdlib_combine_unique_dicts(list1, list2, logger):
    """combine_unique_dicts as it was before: stdlib json.dumps signatures."""
    seen = set()
    result = []
    for d in (*list1, *list2):
        try:
            sig = json.dumps(d, sort_keys=True, default=str)
        except (TypeError, ValueError):
            logger.error(f"Failed to hash this: {d}")
            continue
        if sig not in seen:
            seen.add(sig)
            result.append(d)
    return result


# merge_messages_by_ids runs each pass with the cyclic GC off; --before
# leaves it on, as the worker used to.
GC_OFF_DURING_PASS = True


def as_before():
    """--before: the merge as it was before the two Python fixes (cyclic GC on
    during the pass, stdlib json.dumps signatures), for comparison."""
    global GC_OFF_DURING_PASS
    GC_OFF_DURING_PASS = False
    shared.combine_unique_dicts = _stdlib_combine_unique_dicts


def rss_mb(field: str) -> float:
    """VmRSS (now) or VmHWM (peak) of this process, in MB."""
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(field + ":"):
            return int(line.split()[1]) / 1024
    return float("nan")


def load(blob: bytes, timer: Timer):
    t0 = time.perf_counter()
    raw = decompress_frame(blob)
    t1 = time.perf_counter()
    obj = orjson.loads(raw)
    t2 = time.perf_counter()
    timer.t["decompress"] += t1 - t0
    timer.t["parse"] += t2 - t1
    return obj


def parse_schedule(spec: str, n: int) -> list[int]:
    if spec == "all":
        return [n]
    if spec == "each":
        return [1] * n
    sizes = [int(x) for x in spec.split(",")]
    if sum(sizes) != n:
        raise SystemExit(f"schedule {sizes} folds {sum(sizes)} callbacks, not {n}")
    return sizes


def run_schedule(
    blobs: dict, cb_names: list, schedule: list, timer: Timer, profile=None
):
    accumulator_blob = blobs["response"]
    passes = []
    for size in schedule:
        batch, cb_names = cb_names[:size], cb_names[size:]
        before = dict(timer.t)
        if GC_OFF_DURING_PASS:
            gc.disable()
        t_pass = time.perf_counter()
        query = load(blobs["query"], timer)
        acc = load(accumulator_blob, timer)
        qg = query["message"]["query_graph"]
        responses = []
        for name in batch:
            cb = load(blobs[name], timer)
            # read_callback_response's normalisation, inlined (it reads Redis)
            if not isinstance(cb.get("message"), dict):
                cb["message"] = {}
            m = cb["message"]
            if m.get("results") is None:
                m["results"] = []
            if m.get("knowledge_graph") is None:
                m["knowledge_graph"] = {"nodes": {}, "edges": {}}
            worker.take_callback_logs(cb, name, logging.INFO, LOGGER)
            responses.append(cb)
        t0 = time.perf_counter()
        if profile is not None:
            profile.enable()
        acc = worker.merge_pass("aragorn", qg, acc, responses, LOGGER)
        if profile is not None:
            profile.disable()
        t1 = time.perf_counter()
        del responses
        prepare_stored_response(acc)
        t2 = time.perf_counter()
        raw = orjson.dumps(acc)
        t3 = time.perf_counter()
        # the worker's own encoder (ZSTD_LEVEL / ZSTD_THREADS)
        accumulator_blob = compress_blob(raw)
        t4 = time.perf_counter()
        timer.t["merge"] += t1 - t0
        timer.t["prepare"] += t2 - t1
        timer.t["serialize"] += t3 - t2
        timer.t["compress"] += t4 - t3
        timer.t["total"] += t4 - t_pass
        gc.enable()
        passes.append(
            {
                "callbacks": size,
                "out_bytes": len(raw),
                "results": len(acc["message"].get("results") or []),
                "edges": len(acc["message"]["knowledge_graph"]["edges"]),
                "seconds": {k: timer.t[k] - before.get(k, 0.0) for k in timer.t},
            }
        )
    return accumulator_blob, passes


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("workload", type=Path)
    ap.add_argument("--schedule", default="1,2,4,4")
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--save-message", type=Path)
    ap.add_argument("--profile", action="store_true")
    ap.add_argument(
        "--before",
        action="store_true",
        help="run the merge as it was before the GC and signature fixes",
    )
    args = ap.parse_args()
    if args.before:
        as_before()

    blobs = {
        "query": (args.workload / "query.json.zst").read_bytes(),
        "response": (args.workload / "response.json.zst").read_bytes(),
    }
    cb_names = sorted(p.name for p in args.workload.glob("cb_*.json.zst"))
    for name in cb_names:
        blobs[name] = (args.workload / name).read_bytes()
    schedule = parse_schedule(args.schedule, len(cb_names))
    base_rss = rss_mb("VmRSS")

    if args.profile:
        prof = cProfile.Profile()
        run_schedule(blobs, cb_names, schedule, Timer(), prof)
        pstats.Stats(prof).sort_stats("tottime").print_stats(25)
        return

    runs = []
    final_blob = None
    for _ in range(args.repeat):
        timer = Timer()
        originals = {n: getattr(worker, n) for n in SUB_PHASES}
        for n in SUB_PHASES:
            setattr(worker, n, timer.wrap(n, originals[n]))
        try:
            final_blob, passes = run_schedule(blobs, cb_names, schedule, timer)
        finally:
            for n, fn in originals.items():
                setattr(worker, n, fn)
        runs.append({"phases": dict(timer.t), "passes": passes})

    phases = sorted({k for r in runs for k in r["phases"]})
    median = {
        k: statistics.median(r["phases"].get(k, 0.0) for r in runs) for k in phases
    }
    report = {
        "impl": "python-before" if args.before else "python",
        "workload": str(args.workload),
        "schedule": schedule,
        "repeat": args.repeat,
        "seconds": median,
        "passes": runs[-1]["passes"],
        "base_rss_mb": base_rss,
        "peak_rss_mb": rss_mb("VmHWM"),
    }
    order = [
        "decompress",
        "parse",
        "merge",
        *SUB_PHASES,
        "prepare",
        "serialize",
        "compress",
        "total",
    ]
    for k in order:
        if k in median:
            indent = "    " if k in SUB_PHASES else ""
            print(f"{indent}{k:<28}{median[k] * 1000:9.1f} ms")
    print(
        f"{'peak RSS':<28}{report['peak_rss_mb']:9.0f} MB (before merging: {base_rss:.0f} MB)"
    )
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=1))
    if args.save_message:
        args.save_message.write_bytes(final_blob)


if __name__ == "__main__":
    main()
