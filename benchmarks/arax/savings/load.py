"""How many queries a pool of ARAX processes finishes, as one pod would run them.

    ARAX_EXPERIMENTS=... python load.py --queries DIR/queries --tape DIR/tape \
        --only mvp2-increased-large mvp2-increased-small --copies 4 --workers 4

The queries (``--copies`` of each, in a fixed shuffled order) are all waiting
at the start, and ``--workers`` warm processes take one each, as the arax
worker's pool children do. Retriever's answers come from the tape ``run.py``
recorded. Prints the time to finish them all, each query's own time, the CPU
seconds and the memory of all the processes together at its highest.

``--check DIR`` compares every answer with the ones ``run.py`` got for the same
query and experiments, each in a process of its own: something kept from one
query to the next would show. It costs time, so don't take timings from it.
"""

import argparse
import glob
import gzip
import json
import multiprocessing
import os
import random
import re
import resource
import statistics
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))
sys.path.insert(0, REPO)


def _cpu() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


def _start() -> None:
    from shepherd_utils.arax.NodeSynonymizer.node_synonymizer import NodeSynonymizer
    from workers.arax_lookup import worker

    if os.environ.get("SAVINGS_NODENORM_URL"):
        NodeSynonymizer._resolved_node_normalizer_url = os.environ[
            "SAVINGS_NODENORM_URL"
        ]
    sys.stdout = open(os.devnull, "w")
    worker.prepare_pool_child(prewarmed=True)
    worker.warm_query_checks()


def _ready(_) -> int:
    time.sleep(1)  # so that every process takes one of these
    return os.getpid()


def _query(job) -> dict:
    from shepherd_utils import arax_experiments, arax_normalization
    from shepherd_utils.db import decompress_frame, encode_message
    from shepherd_utils.process_pool import gc_paused
    from shepherd_utils.trapi import prepare_stored_response
    from workers.arax_lookup import worker

    name, query = job
    started, cpu = time.perf_counter(), _cpu()
    with gc_paused(), arax_normalization.query_mode(query):
        response, status = worker.run_arax(query, f"load-{os.getpid()}")
        results = len((response.get("message") or {}).get("results") or [])
        encoded = None
        if arax_experiments.on("fast_save"):
            encoded = worker.encode_fast(response, 200)
        if encoded is not None:
            blob = encoded[0]
        else:
            saved = json.loads(json.dumps(response, allow_nan=False))
            worker.arax_log_entries(saved)
            saved = worker.add_shepherd_arax_to_edge_sources(saved)
            blob = encode_message(prepare_stored_response(saved))
    run = {
        "name": name,
        "status": status,
        "results": results,
        "error": "" if results else _errors(response),
        "wall": time.perf_counter() - started,
        "cpu": _cpu() - cpu,
    }
    if os.environ.get("LOAD_CHECK"):
        from benchmarks.arax.savings.child import answer_summary

        answer = json.loads(decompress_frame(blob))
        run["message_sha"] = answer_summary(answer)["message_sha"]
    return run


def _alone(directory: str, name: str) -> set:
    """The answers ``run.py`` got for a query with these experiments."""
    variant = os.environ.get("ARAX_EXPERIMENTS") or "baseline"
    paths = glob.glob(os.path.join(directory, "runs", f"{name}__{variant}__[0-9]*"))
    found = set()
    for path in paths:
        if "answer" not in os.path.basename(path):
            with gzip.open(path) as f:
                found.add(json.load(f)["answer"]["message_sha"])
    if not found:
        raise SystemExit(f"{directory} has no {name} with {variant}")
    return found


def _errors(response: dict) -> str:
    """What a query that found nothing said went wrong."""
    logs = [
        str(entry.get("message"))
        for entry in response.get("logs") or []
        if entry.get("level") == "ERROR"
    ]
    return " | ".join([str(response.get("description")), *logs])[:2000]


def _memory(pids) -> float:
    total = 0
    for pid in pids:
        try:
            with open(f"/proc/{pid}/status") as f:
                total += int(re.search(r"VmRSS:\s+(\d+)", f.read())[1])
        except (OSError, TypeError):
            pass
    return total / 1024


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queries", required=True)
    parser.add_argument("--tape", required=True)
    parser.add_argument("--only", nargs="+", required=True)
    parser.add_argument("--copies", type=int, default=4)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--latency", default="1")
    parser.add_argument("--upstream", default="http://127.0.0.1:9")
    parser.add_argument("--out")
    parser.add_argument("--check", metavar="DIR", nargs="+")
    args = parser.parse_args()
    alone = {}
    if args.check:
        os.environ["LOAD_CHECK"] = "1"
        for name in args.only:
            directory = next(
                (
                    d
                    for d in args.check
                    if glob.glob(os.path.join(d, "runs", f"{name}__*"))
                ),
                args.check[0],
            )
            alone[name] = _alone(directory, name)

    proxy = subprocess.Popen(
        [sys.executable, os.path.join(HERE, "tape_proxy.py")]
        + ["--upstream", args.upstream, "--tape", args.tape]
        + ["--latency", args.latency],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        port = re.search(r"\d+", proxy.stdout.readline())[0]
        os.environ["SYNC_KG_RETRIEVAL_URL"] = f"http://127.0.0.1:{port}/query"
        os.environ["ARAX_XCRG_RETRIEVER_URL"] = f"http://127.0.0.1:{port}/query"
        jobs = []
        for name in args.only:
            with open(os.path.join(args.queries, name + ".json")) as f:
                query = json.load(f)
            query.setdefault("parameters", {})["bypass_cache"] = True
            jobs += [(name, query)] * args.copies
        random.Random(1).shuffle(jobs)

        pool = multiprocessing.get_context("spawn").Pool(args.workers, _start)
        pids = set(pool.map(_ready, range(args.workers), chunksize=1))
        peak, done = [0.0], threading.Event()

        def watch():
            while not done.wait(0.1):
                peak[0] = max(peak[0], _memory(pids))

        watcher = threading.Thread(target=watch)
        watcher.start()
        started = time.perf_counter()
        runs = list(pool.imap_unordered(_query, jobs, chunksize=1))
        elapsed = time.perf_counter() - started
        done.set()
        watcher.join()
        pool.terminate()
    finally:
        proxy.terminate()
    summary = {
        "experiments": os.environ.get("ARAX_EXPERIMENTS", ""),
        "workers": args.workers,
        "queries": len(runs),
        "failed": sum(r["status"] != 200 or not r["results"] for r in runs),
        "seconds": round(elapsed, 1),
        "queries_per_minute": round(60 * len(runs) / elapsed, 1),
        "median_wall": round(statistics.median(r["wall"] for r in runs), 1),
        "worst_wall": round(max(r["wall"] for r in runs), 1),
        "cpu_seconds_per_query": round(sum(r["cpu"] for r in runs) / len(runs), 2),
        "peak_memory_mb": round(peak[0]),
    }
    if args.check:
        summary["different_answers"] = sum(
            r["message_sha"] not in alone[r["name"]] for r in runs
        )
    print(json.dumps(summary))
    for error in sorted({r["error"] for r in runs if r["error"]}):
        print("FAILED", error)
    if args.out:
        with open(args.out, "a") as f:
            f.write(json.dumps({**summary, "runs": runs}) + "\n")


if __name__ == "__main__":
    main()
