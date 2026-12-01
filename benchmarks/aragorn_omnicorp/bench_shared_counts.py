#!/usr/bin/env python
"""Time the aragorn.omnicorp shared-count lookups: LMDB vs the CSR file.

  python benchmarks/aragorn_omnicorp/bench_shared_counts.py \\
      --lmdb omnicorp_lmdb/shared_counts.lmdb --csr omnicorp_lmdb/shared_counts.csr

The workload is what one query asks: every pair among a set of nodes (2,000
nodes is 2M pairs). The nodes are drawn from random entries of the store, so
well-connected nodes are picked more often, as in real answers. Both stores
answer the same pairs and the counts are checked to be identical.

--cold drops both files from the page cache before each timed run (it needs
no privileges, but pages another process has mapped stay cached -- stop the
worker first). Without it the first run of each store is reported separately
from the warm ones.
"""

import argparse
import os
import sys
import time

import lmdb
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))

from shepherd_utils.omnicorp_csr import SharedCountsCSR  # noqa: E402


def evict(path):
    if not hasattr(os, "posix_fadvise"):
        sys.exit("--cold needs posix_fadvise (Linux); run it where the worker runs")
    fd = os.open(path, os.O_RDONLY)
    try:
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(fd)


def sample_pairs(csr_path, num_nodes, seed):
    """Every pair among ``num_nodes`` indices taken from random entries."""
    rng = np.random.default_rng(seed)
    store = SharedCountsCSR(csr_path)
    at = np.sort(rng.integers(0, store.num_pairs, num_nodes))
    rows = np.searchsorted(store._offsets, at, side="right") - 1
    neighbours = (store._records[at] >> np.uint64(32)).astype(np.int64)
    nodes = np.unique(np.where(rng.random(num_nodes) < 0.5, rows, neighbours))
    store.close()
    i, j = np.triu_indices(len(nodes), k=1)
    return nodes[i], nodes[j]


def lmdb_lookup(path, a, b):
    """The worker's LMDB path (lookup_shared_counts in worker.py)."""
    env = lmdb.open(
        path, subdir=os.path.isdir(path), readonly=True, lock=False, readahead=False
    )
    started = time.perf_counter()
    low, high = np.minimum(a, b).tolist(), np.maximum(a, b).tolist()
    keys = [f"{i}_{j}".encode() for i, j in zip(low, high)]
    order = sorted(range(len(keys)), key=keys.__getitem__)
    with env.begin(buffers=False) as txn:
        get = txn.get
        raws = [get(keys[i]) for i in order]
    counts = np.zeros(len(keys), dtype=np.int64)
    for i, raw in zip(order, raws):
        if raw is not None:
            counts[i] = int(raw)
    elapsed = time.perf_counter() - started
    env.close()
    return counts, elapsed


def csr_lookup(path, a, b):
    store = SharedCountsCSR(path)
    started = time.perf_counter()
    counts = store.lookup(a, b)
    elapsed = time.perf_counter() - started
    store.close()
    return counts, elapsed


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--lmdb", help="shared_counts.lmdb (omit to time the CSR only)")
    parser.add_argument("--csr", required=True, help="shared_counts.csr")
    parser.add_argument("--nodes", type=int, default=2000)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--cold", action="store_true")
    args = parser.parse_args()

    stores = [("csr", args.csr, csr_lookup)]
    if args.lmdb:
        stores.insert(0, ("lmdb", args.lmdb, lmdb_lookup))
    for name, path, _fn in stores:
        print(f"{name}: {path} ({os.path.getsize(path) / 2**30:.2f} GiB)")

    results = {}
    for run in range(args.repeat):
        # A different node set each run: a repeat of the same one would find
        # its own pages cached and say nothing about the next query.
        a, b = sample_pairs(args.csr, args.nodes, args.seed + run)
        line = [f"run {run + 1}: {len(a):,} pairs"]
        for name, path, fn in stores:
            if args.cold:
                evict(path)
            counts, elapsed = fn(path, a, b)
            results[name] = counts
            line.append(f"{name} {elapsed * 1000:,.0f} ms")
        if len(stores) == 2 and not np.array_equal(results["lmdb"], results["csr"]):
            sys.exit("FAILED: the two stores returned different counts")
        line.append(f"{int((counts > 0).sum()):,} hits")
        print(", ".join(line), flush=True)
    if len(stores) == 2:
        print("counts identical in every run")


if __name__ == "__main__":
    main()
