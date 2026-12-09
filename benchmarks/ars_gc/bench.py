"""Garbage-collector thresholds vs. the ARS pool children's work.

Relay PR #909 sets ``gc.set_threshold(100000, 50, 100)`` in its web and
Celery processes by default (``ARS_GC_THRESHOLD``), reporting that parsing
and merging large TRAPI responses spends much of its time in the cyclic
collector. This measures that claim on Shepherd's own pool-child code: it runs
the real ``ars_premerge`` intake (decode, null strip, TOM validation, saving
the working copy) and the real ``ars_merge`` fold + post-process (blocklist,
confidence, ranker fusion, stats, finalize, encode) for one query of three
ARA responses, repeatedly, in one long-lived process -- which is what a pool
child is. The data store is an in-memory Redis (fakeredis); annotation is off
(it is network-bound).

Usage (one process per configuration, so heaps don't mix):

    python benchmarks/ars_gc/bench.py --gc default --queries 8
    python benchmarks/ars_gc/bench.py --gc 100000,50,100 --queries 8
    python benchmarks/ars_gc/bench.py --gc off --queries 8
    python benchmarks/ars_gc/bench.py --gc call --queries 8

``call`` disables the collector for the duration of each pool call and
re-enables it after (what the ARS pool children do, via
``shepherd_utils.process_pool.with_gc_paused``, as merge_message's does);
``off`` never runs it at all. Results: README.md.

Prints one JSON line: per-stage timings (median over queries, first query
excluded as warm-up), GC collections and time per generation, and peak RSS.
"""

import argparse
import gc
import json
import pathlib
import resource
import statistics
import sys
import time
import uuid

REPO = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
RESPONSES = [
    REPO / "scripts/responses/arax-dev/MONDO_0007186_response_1.json",
    REPO / "scripts/responses/arax-dev/MONDO_0007186_response_2.json",
]
# three hosted ARAs: two weighted rankers plus BTE
ARAS = [
    ("ara-shepherd-aragorn", "infores:shepherd-aragorn"),
    ("ara-shepherd-arax", "infores:shepherd-arax"),
    ("ara-shepherd-bte", "infores:shepherd-bte"),
]

gc_time = [0.0, 0.0, 0.0]
_gc_start = [0.0]


def _gc_callback(phase, info):
    if phase == "start":
        _gc_start[0] = time.perf_counter()
    else:
        gc_time[info["generation"]] += time.perf_counter() - _gc_start[0]


def current_rss_mb():
    with open("/proc/self/statm") as f:
        pages = int(f.read().split()[1])
    return pages * resource.getpagesize() / 2**20


class call_gc:
    """``--gc call``: the collector is off inside a pool call only."""

    def __init__(self, mode):
        self.active = mode == "call"

    def __enter__(self):
        if self.active:
            gc.disable()

    def __exit__(self, *exc):
        if self.active:
            gc.enable()


def configure_gc(mode):
    if mode in ("default", "call"):
        return
    if mode == "off":
        gc.disable()
        return
    gc.set_threshold(*(int(x) for x in mode.split(",")))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--gc", default="default")
    parser.add_argument("--queries", type=int, default=8)
    args = parser.parse_args()

    import fakeredis

    import shepherd_utils.db as db
    from shepherd_utils.db import encode_message
    from workers.ars_merge import worker as merge_worker
    from workers.ars_premerge import worker as premerge_worker

    db._sync_data_db_client = fakeredis.FakeRedis()
    store = db._sync_data_db_client
    # each ARA's response as stored (the same bytes every query)
    blobs = [encode_message(json.loads(p.read_text())) for p in RESPONSES]
    blobs.append(blobs[0])

    # what imports collected is not the workload's
    gc.collect()
    baseline = [s["collections"] for s in gc.get_stats()]
    configure_gc(args.gc)
    gc.callbacks.append(_gc_callback)
    timings = {"intake": [], "merge": [], "query": []}
    rss = []
    in_call = call_gc(args.gc)
    # the entry points pause the collector themselves (with_gc_paused);
    # call them bare so each mode here is exactly what it says
    intake = premerge_worker.intake_in_child.__wrapped__
    merge = merge_worker.merge_and_postprocess_in_child.__wrapped__

    for _ in range(args.queries):
        q_start = time.perf_counter()
        current = None
        rankers = []
        intake_total = merge_total = 0.0
        for (agent, infores), blob in zip(ARAS, blobs):
            child = str(uuid.uuid4())
            store.set(child, blob)
            t = time.perf_counter()
            with in_call:
                out = intake(
                    child,
                    child,
                    True,
                    True,
                    {
                        "agent_name": agent,
                        "inforesid": infores,
                        "do_validate": True,
                        "annotate": False,
                    },
                )
            intake_total += time.perf_counter() - t
            assert out["valid"], out
            new = str(uuid.uuid4())
            t = time.perf_counter()
            with in_call:
                outcome = merge(
                    current, child, new, agent, None, None, {}, False, rankers
                )
            merge_total += time.perf_counter() - t
            assert outcome["status"] == "D", outcome
            rankers.append(
                {
                    "id": child,
                    "agent": agent,
                    "inforesid": infores,
                    "result_count": out["result_count"],
                }
            )
            current = new
        timings["intake"].append(intake_total)
        timings["merge"].append(merge_total)
        timings["query"].append(time.perf_counter() - q_start)
        store.flushall()
        rss.append(current_rss_mb())

    stats = gc.get_stats()
    gc.callbacks.remove(_gc_callback)
    # what a full collection would still find: garbage only a cycle keeps
    # alive (with the collector off, this is what has accumulated)
    gc.enable()
    unreachable = gc.collect()
    print(
        json.dumps(
            {
                "gc": args.gc,
                "threshold": gc.get_threshold(),
                "queries": args.queries,
                "median_s": {
                    k: round(statistics.median(v[1:] or v), 3)
                    for k, v in timings.items()
                },
                "first_query_s": round(timings["query"][0], 3),
                "gc_collections": [
                    s["collections"] - b for s, b in zip(stats, baseline)
                ],
                "gc_time_s": [round(x, 3) for x in gc_time],
                "rss_mb_after_query": [round(x) for x in rss],
                "cyclic_garbage_objects_at_end": unreachable,
                "peak_rss_mb": round(
                    resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1
                ),
            }
        )
    )


if __name__ == "__main__":
    main()
