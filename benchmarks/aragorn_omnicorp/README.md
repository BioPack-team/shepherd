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

On the large synthetic query (4-core VM, warm page cache), the time follows
the size of the message, not the lookups. It goes from 110k edges to 516k
(47 to 250 MiB of JSON), and as Python objects, decoding, building, encoding
and freeing those edges was most of the task. The worker now leaves the
existing edges as JSON text, reading only the fields it needs, and writes the
new ones as text:

| stage | as Python objects | as JSON text |
|---|---|---|
| load: decompress + decode | ~0.26 s | ~0.19 s |
| generate_curie_pairs | ~0.38 s | ~0.20 s |
| shared-count lookup (CSR) | ~0.13 s | ~0.13 s |
| co-occurrence edges (406k) | ~0.70 s | ~0.50 s |
| save: prune + encode + compress | ~0.42 s | ~0.23 s |
| other (mostly freeing the message) | ~0.16 s | ~0.05 s |
| **total** | **~2.1 s** | **~1.3 s** |

The message used to be freed on a background thread so that the result could
go back first. That did not work: clearing it is one call that never releases
the GIL, so the result waited for it anyway.

These runs have a warm page cache. Cold, the curies LMDB costs about one page
fault per node in the message; on a 3M-curie synthetic LMDB on a local disk,
5,000 nodes took ~230 ms cold and ~10 ms warm, and a slower disk multiplies
the first number. The worker reads `curies.lmdb` through at startup for that
reason (`OMNICORP_SHARED_COUNTS_WARM`).
