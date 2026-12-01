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
