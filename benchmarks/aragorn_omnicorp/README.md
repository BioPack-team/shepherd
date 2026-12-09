# aragorn.omnicorp: shared-count lookups, LMDB vs CSR

The overlay's disk-bound step is looking up the shared publication count of
every pair of nodes in an answer set. `bench_shared_counts.py` times that step
alone against the two stores the worker can read: the shared-counts LMDB, and
the flat CSR file built from it (`shepherd_utils/omnicorp_csr.py`).

## Running it on the real data

```sh
# once: build the CSR file (reads the LMDB three times; the last is a full check)
python scripts/convert_omnicorp_shared_counts.py \
    omnicorp_lmdb/shared_counts.lmdb omnicorp_lmdb/shared_counts.csr

# warm page cache
python benchmarks/aragorn_omnicorp/bench_shared_counts.py \
    --lmdb omnicorp_lmdb/shared_counts.lmdb --csr omnicorp_lmdb/shared_counts.csr

# cold: both files are dropped from the page cache before every timed run
python benchmarks/aragorn_omnicorp/bench_shared_counts.py \
    --lmdb omnicorp_lmdb/shared_counts.lmdb --csr omnicorp_lmdb/shared_counts.csr --cold
```

Each run draws a fresh set of `--nodes` indices (default 2,000, weighted
towards well-connected ones) and looks up every pair among them in both
stores, checking that the counts agree. Run the cold case on the storage the
worker really uses: that is where the two differ most, and a laptop SSD will
understate it.

## On real queries: shadow mode

Set `OMNICORP_SHARED_COUNTS_BACKEND=shadow` on the worker and send it queries
(live, or captured responses replayed with `scripts/seed_omnicorp.py`). Each
is answered from the LMDB while the CSR file is read alongside; timings and
parity go to `logs/omnicorp_shadow.jsonl`:

```sh
python scripts/omnicorp_shadow_report.py logs/omnicorp_shadow.jsonl
```

See "Shadow mode" in the top-level README.

## Synthetic numbers

Only a sanity check: 20M random pairs over 3M indices (0.50 GiB as LMDB,
0.17 GiB as CSR), ~560k pairs per run, on a 4-core VM with local disk.

| | LMDB | CSR |
|---|---|---|
| warm | ~350 ms | ~50 ms |
| cold | ~1,130 ms | ~120-190 ms |

## The whole task: `bench_worker.py`

Times one task end to end, stage by stage: the worker's real pool entrypoint
(`aragorn_omnicorp`), with the Redis load/save swapped for an in-memory blob
in the stored format, against synthetic curies/CSR stores built for the
message's own curies (under `$TMPDIR/omnicorp_bench`).

```sh
# a captured response
python benchmarks/aragorn_omnicorp/bench_worker.py \
    scripts/responses/arax-dev/MONDO_0007186_response_1.json
# a large creative-shaped one (5,000 results, ~1M candidate pairs), profiled
python benchmarks/aragorn_omnicorp/bench_worker.py \
    --synthetic 5000 --max-paths 40 --genes 3000 --profile
```

On the large synthetic query (4-core VM, warm page cache), the shared-count
lookup is ~120 ms of a ~2.6 s task: the disk is not what bounds it. Where
the time goes:

| stage | before | after |
|---|---|---|
| load (zstd + orjson decode) | ~0.28 s | ~0.28 s |
| generate_curie_pairs | ~0.37 s | ~0.37 s |
| shared-count lookup (CSR) | ~0.13 s | ~0.13 s |
| co-occurrence edges (406k) | ~1.6 s | ~0.8 s |
| save (prune + orjson + zstd) | ~0.85 s | ~0.85 s |
| other (mostly freeing the message) | ~0.6 s | ~0.15 s |
| **total** | **~3.9 s** | **~2.6 s** |

The edges got faster by generating their UUIDs in one numpy batch and working
out which support graph each goes in with numpy instead of per pair; a pool
child now frees the finished message on a background thread after returning
its result, and the next task waits for that before loading its own.
