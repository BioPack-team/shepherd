#!/usr/bin/env python3
"""End-to-end benchmark of one aragorn.omnicorp task, broken down by stage.

Runs the worker's real pool entrypoint (``aragorn_omnicorp``) in-process, with
the Redis load/save swapped for an in-memory blob in the same stored format
(zstd over orjson), and times each stage:

  wait_free  the wait for the previous task's message to be freed
  load       get_message_sync: zstd decompress + orjson decode
  idempotent _already_overlaid scan
  curies     curie_query over every kgraph node (curies LMDB)
  pairs      generate_curie_pairs
  lookup     lookup_shared_counts (CSR or LMDB)
  node_attr  add_node_pmid_counts
  edges      add_shared_pmid_counts (co-occurrence edges + support graphs)
  save       save_response_sync: prepare_stored_response + orjson + zstd

The omnicorp stores are synthetic, built for the message's own curies (so
every node can hit) under --data-dir and reused between runs. Give a captured
response, or generate a creative-shaped one:

    python benchmarks/aragorn_omnicorp/bench_worker.py \\
        scripts/responses/arax-dev/MONDO_0007186_response_1.json
    python benchmarks/aragorn_omnicorp/bench_worker.py --synthetic 5000
    python benchmarks/aragorn_omnicorp/bench_worker.py --synthetic 5000 --profile

The stores hold no data from the real omnicorp, so the absolute lookup times
only stand in for warm-page-cache reads; the other stages are the worker's
real code on the real message.
"""

import argparse
import cProfile
import io
import os
import pstats
import random
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import lmdb
import numpy as np
import orjson
import zstandard

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "workers" / "aragorn_omnicorp"))
sys.path.insert(0, str(ROOT / "benchmarks" / "aragorn_score"))

TIMES = {}


@contextmanager
def timed(name):
    t = time.perf_counter()
    try:
        yield
    finally:
        TIMES[name] = TIMES.get(name, 0.0) + time.perf_counter() - t


def wrap(module, name, stage):
    fn = getattr(module, name)

    def wrapper(*args, **kwargs):
        with timed(stage):
            return fn(*args, **kwargs)

    setattr(module, name, wrapper)


def load_message(args) -> dict:
    if args.synthetic:
        from gen_message import make_message

        message = make_message(
            n_results=args.synthetic,
            n_genes=args.genes,
            max_paths=args.max_paths,
            omnicorp=False,
        )
        # gen_message stamps the omnicorp node count, which would make the
        # worker skip the message as already overlaid.
        for node in message["knowledge_graph"]["nodes"].values():
            node["attributes"] = []
        return {"message": message}
    raw = Path(args.message).read_bytes()
    if args.message.endswith(".zst"):
        raw = zstandard.decompress(raw)
    data = orjson.loads(raw)
    if "message" not in data:
        data = {"message": data}
    data.pop("workflow", None)
    data.setdefault("workflow", [{"id": "aragorn.omnicorp"}])
    return data


def build_stores(worker, envelope, data_dir: Path, hit_rate: float, pair_rate: float):
    """A curies LMDB and shared-counts CSR file for this message's curies."""
    from shepherd_utils.omnicorp_csr import build_shared_counts_csr

    data_dir.mkdir(parents=True, exist_ok=True)
    curies_path = data_dir / "curies.lmdb"
    csr_path = data_dir / "shared_counts.csr"
    for p in (curies_path, csr_path):
        for suffix in ("", "-lock"):
            q = Path(f"{p}{suffix}")
            if q.exists():
                q.unlink()

    rnd = random.Random(0)
    nodes = sorted(envelope["message"]["knowledge_graph"]["nodes"])
    index = {}
    env = lmdb.open(str(curies_path), subdir=False, map_size=1 << 34)
    with env.begin(write=True) as txn:
        for i, curie in enumerate(nodes):
            if rnd.random() < hit_rate:
                index[curie] = i * 7 + 1
                txn.put(
                    curie.encode(),
                    orjson.dumps({"pmc": rnd.randint(1, 10**5), "index": index[curie]}),
                )
    env.close()

    # The pairs the overlay will ask for: a share of them get a count.
    curies = sorted(index)
    local = {c: i for i, c in enumerate(curies)}
    omni = np.array([index[c] for c in curies], dtype=np.int64)
    message = envelope["message"]
    setnodes = {
        n
        for n, q in message["query_graph"]["nodes"].items()
        if (q.get("set_interpretation") or "BATCH") != "BATCH"
    }
    pairs = worker.generate_curie_pairs(
        message.get("results") or [], setnodes, local, message
    )
    a, b = omni[pairs.first], omni[pairs.second]
    keep = np.random.default_rng(0).random(len(a)) < pair_rate
    a, b = a[keep], b[keep]
    counts = np.random.default_rng(1).integers(1, 5000, len(a))
    build_shared_counts_csr(str(csr_path), lambda: [(a, b, counts)])
    print(
        f"stores: {len(index):,}/{len(nodes):,} curies indexed, "
        f"{len(a):,}/{len(pairs):,} pairs with a count"
    )
    return curies_path, csr_path


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("message", nargs="?", help="captured response (.json / .zst)")
    ap.add_argument("--synthetic", type=int, help="generate one with N results")
    ap.add_argument("--genes", type=int, default=400)
    ap.add_argument("--max-paths", type=int, default=12)
    ap.add_argument("--hit-rate", type=float, default=0.9, help="curies indexed")
    ap.add_argument("--pair-rate", type=float, default=0.4, help="pairs with a count")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument(
        "--data-dir",
        default=str(Path(os.environ.get("TMPDIR", "/tmp")) / "omnicorp_bench"),
    )
    ap.add_argument("--profile", action="store_true", help="cProfile the last run")
    ap.add_argument("--profile-lines", type=int, default=35)
    args = ap.parse_args()
    if not args.message and not args.synthetic:
        ap.error("give a message file or --synthetic N")

    from shepherd_utils.config import settings

    import worker
    import shepherd_utils.db as db

    envelope = load_message(args)
    blob = zstandard.compress(orjson.dumps(envelope))
    m = envelope["message"]
    print(
        f"message: {len(blob) / 2**20:.1f} MiB stored, "
        f"{len(m['knowledge_graph']['nodes']):,} nodes, "
        f"{len(m['knowledge_graph']['edges']):,} edges, "
        f"{len(m.get('results') or []):,} results"
    )

    curies_path, csr_path = build_stores(
        worker, envelope, Path(args.data_dir), args.hit_rate, args.pair_rate
    )
    settings.omnicorp_curies_lmdb_path = str(curies_path)
    settings.omnicorp_shared_counts_csr_path = str(csr_path)
    settings.omnicorp_shared_counts_backend = "csr"

    from shepherd_utils.trapi import prepare_stored_response

    # The Redis round trip swapped for the blob, in the same stored format.
    saved = {}

    def get(_id):
        with timed("load"):
            return db.decode_message(blob)

    def save(_id, response):
        with timed("save.prepare"):
            response = prepare_stored_response(response)
        with timed("save.encode"):
            saved["blob"] = db.encode_message(response)

    worker.get_message_sync = get
    worker.save_response_sync = save
    if hasattr(worker, "_wait_for_release"):
        wrap(worker, "_wait_for_release", "wait_free")
    wrap(worker, "_already_overlaid", "idempotent")
    wrap(worker, "curie_query", "curies")
    wrap(worker, "generate_curie_pairs", "pairs")
    wrap(worker, "lookup_shared_counts", "lookup")
    wrap(worker, "add_node_pmid_counts", "node_attr")
    wrap(worker, "add_shared_pmid_counts", "edges")

    import logging

    logging.getLogger().setLevel(logging.WARNING)

    results = []
    for run in range(args.runs):
        TIMES.clear()
        profiler = cProfile.Profile() if args.profile and run == args.runs - 1 else None
        t = time.perf_counter()
        if profiler:
            profiler.enable()
        worker.aragorn_omnicorp("bench", logging.WARNING)
        if profiler:
            profiler.disable()
        total = time.perf_counter() - t
        results.append((total, dict(TIMES)))

    out = orjson.loads(zstandard.decompress(saved["blob"]))["message"]
    print(
        f"output: {len(saved['blob']) / 2**20:.1f} MiB stored, "
        f"{len(out['knowledge_graph']['edges']):,} edges"
    )

    stages = [
        "wait_free",
        "load",
        "idempotent",
        "curies",
        "pairs",
        "lookup",
        "node_attr",
        "edges",
        "save.prepare",
        "save.encode",
    ]
    print(
        f"\n{'stage':<14}"
        + "".join(f"{f'run {i + 1}':>10}" for i in range(len(results)))
    )
    for s in stages:
        print(f"{s:<14}" + "".join(f"{r[1].get(s, 0) * 1000:>8.0f}ms" for r in results))
    print(
        f"{'(other)':<14}"
        + "".join(f"{(r[0] - sum(r[1].values())) * 1000:>8.0f}ms" for r in results)
    )
    print(f"{'total':<14}" + "".join(f"{r[0] * 1000:>8.0f}ms" for r in results))

    if args.profile:
        s = io.StringIO()
        pstats.Stats(profiler, stream=s).sort_stats("tottime").print_stats(
            args.profile_lines
        )
        print("\n" + s.getvalue())


if __name__ == "__main__":
    main()
