# merge_message: Python vs Rust benchmark

What would rewriting the merge_message worker's merge in a faster language
buy? This benchmark runs the worker's real Python merge and two Rust ports
on the same workload, pass by pass, timing each phase. It checks that every
implementation produces the same merged response. The tools follow the
aragorn.score benchmark (`benchmarks/aragorn_score` on the branch that adds
it).

**Short answer: about 3.3x end to end for the best Rust variant, but 2-2.3x of
that is available in Python from two small changes.** On top of tuned Python,
a typed Rust port adds 1.3-1.5x. Peak memory comes out about the same. Details
and the recommendation are at the end.

**The two Python changes are now in the worker** (see "Recommendation"). In
the tables below, written before that, `python` is the merge as it was then
(now `python_merge.py --before`, variant `python-before`) and `python-tuned`
is what the worker does now (now plain `python_merge.py`, variant
`python`).

## What is measured

The CPU-heavy part of merge_message is `merge_messages_by_ids`, which a pool
child runs once per merge pass:

1. load the query, the accumulated response and the pass's callbacks from
   Redis (zstd, then orjson);
2. `merge_pass`: `merge_kgraph` for the accumulated graph and each callback,
   the per-callback filters (`filter_repeated_nodes`,
   `filter_promiscuous_results`), and `merge_results_by_node`;
3. `prepare_stored_response`, orjson, zstd, and save.

The runners do exactly this without Redis. The stored bytes of one pass are
the accumulator the next pass loads, as in production. A *schedule* says how
many callbacks each pass folds:

- `all`: one pass for the whole query;
- `1,2,4,4`: four passes;
- `each`: one pass per callback, the worst case.

Every callback has to be parsed, merged and written whatever the language.
Every pass also reloads, re-merges and rewrites the whole accumulated
response, so more passes cost more in every implementation.

### The workload

`gen_messages.py` builds an ARAGORN creative "what treats T2D" query the way
aragorn.lookup expands it:

- one direct-lookup callback;
- one callback per AMIE rule, from the real rule templates
  (`rules_with_types_cleaned_finalized.json`).

Edge ids are hashes of the statement, as the Retriever's are, so the same edges
and nodes come back in several callbacks. Answers are drawn with a skew, so
popular chemicals appear under many rules.

| workload | callbacks | uncompressed | merged result |
|---|---|---|---|
| `default` (treats, 10 rules) | 11 | 49 MB | 5,186 results, 40,571 edges, 17,784 aux graphs |
| `contra` (contraindicated_for, 33 rules) | 34 | 175 MB | 5,985 results, 150,315 edges, 65,095 aux graphs |

Real callbacks were not available here. Their payloads are deleted once
merged (`_clear_batch`), so capturing a real workload means saving callbacks
before the merge. The synthetic one is the best available stand-in, but the
overlap between callbacks and the attribute sizes are guesses.

### The variants

- **python** (now `python-before`): the worker's code as it was.
- **python-tuned** (now `python`): two Python-only changes, now in the
  worker:
  - the cyclic GC is off during the pass, as `aragorn_omnicorp` already does
    for its pool task;
  - `combine_unique_dicts` builds its signatures with orjson
    (`OPT_SORT_KEYS`) instead of the stdlib `json.dumps`.
- **rust-value** (`rust/src/merge.rs`): a straight port onto
  `serde_json::Value` with insertion order preserved. Same algorithm, same
  output order.
- **rust-typed** (`rust/src/typed.rs`): the same merge, with every logic
  function shared with rust-value through a small `Kg` trait. The difference is
  the data model: a lazy JSON tree whose leaves stay slices of the
  decompressed input.
  - Nodes and edges are expanded one level only where the merge looks inside
    them: overlapping entries, the support-graph check, the aggregator-source
    check.
  - List de-duplication uses a streaming canonical hash (`rust/src/canon.rs`):
    key order and formatting are ignored, and ints and floats are kept apart as
    `json.dumps` keeps them. Every hash match is confirmed by comparing the
    values.
  - The response is written by copying the raw slices back out.
  - Results are ordinary Values: the merge reads all of them and rebuilds the
    creative ones.
  - Only the creative path with one answer node is covered. Anything else
    falls back to rust-value for that pass, and the run says so.
- **rust-typed-zstd4t**: rust-typed, with zstd compressing on 4 threads.

The tables below were taken with every variant compressing at zstd level 3.
`python_merge.py` now compresses with the worker's own encoder
(`shepherd_utils.db.compress_blob`: `ZSTD_LEVEL`, default 1, on
`ZSTD_THREADS`), so its compress times are lower than those shown. The Rust
build uses mimalloc. With the system allocator, rust-typed is about 1.35x
slower.

## Results

4-core container, median of 5 runs (3 for `contra`), times in ms.
`compare.py messages` found every variant's merged response the same as
Python's on every run. That compare renames the uuids of new aux graphs and
inferred edges after their content, and compares as sets the lists Python
builds from a `set`.

### default (11 callbacks, 49 MB)

| schedule | python | python-tuned | rust-value | rust-typed | rust-typed-zstd4t |
|---|---|---|---|---|---|
| `all` | 2851 | 1241 (2.30x) | 1157 (2.47x) | 813 (3.51x) | 776 (3.67x) |
| `1,2,4,4` | 3616 | 1889 (1.91x) | 1688 (2.14x) | 1345 (2.69x) | 1248 (2.90x) |
| `each` | 8927 | 4518 (1.98x) | 4160 (2.15x) | 3248 (2.75x) | 3015 (2.96x) |

Where the time goes, `all` schedule:

| phase | python | python-tuned | rust-value | rust-typed |
|---|---|---|---|---|
| decompress | 33 | 31 | 29 | 36 |
| parse | 611 | 279 | 317 | 114 |
| merge | 1980 | 641 | 515 | 419 |
| &nbsp;&nbsp;merge_kgraph | 805 | 294 | 295 | 216 |
| &nbsp;&nbsp;filter_repeated_nodes | 98 | 87 | 63 | 57 |
| &nbsp;&nbsp;merge_results_by_node | 1005 | 224 | 145 | 138 |
| prepare | 76 | 75 | 62 | 47 |
| serialize | 89 | 91 | 121 | 65 |
| compress | 94 | 105 | 92 | 98 |

### contra (34 callbacks, 175 MB)

| schedule | python | python-tuned | rust-value | rust-typed |
|---|---|---|---|---|
| `all` | 11,008 | 4,719 (2.33x) | 4,675 (2.35x) | 3,317 (3.32x) |
| 7 passes | 27,115 | 12,548 (2.16x) | 10,986 (2.47x) | 8,265 (3.28x) |

### Peak memory (MB, whole process)

| | python | python-tuned | rust-value | rust-typed |
|---|---|---|---|---|
| default, `all` | 395 | 396 | 606 | 383 |
| default, `each` | 628 | 682 | 517 | 368 |
| contra, `all` | 1144 | 1145 | 1715 | 1236 |
| contra, 7 passes | 1540 | 1539 | 1447 | 1087 |

A Python process takes about 94 MB before it merges anything, and the worker
pays that once per pool child. Rust starts at about 13 MB. mimalloc keeps
memory it has freed. With the system allocator, rust-typed peaks at 295 MB
(default, `all`) against Python's 391 MB.

## With realistic payloads (2026-12-28)

The generated edges are about 0.6 KB each. Edges in the ARAX responses under
`scripts/responses` average 2-3 KB. `gen_messages.py --attributes-from` gives
each generated edge and node a real one's attributes (same 11 callbacks and
results, 152 MB instead of 49 MB). `worker_pass.py` then times the pool
entrypoint itself against a Redis, on the images' Python (3.12), in ms:

| payloads | schedule | load | merge | save | free | total |
|---|---|---|---|---|---|---|
| real | `all` | 998 | 996 | 307 | 301 | 2,592 |
| real | `each` | 4,144 | 1,682 | 1,662 | 1,054 | 8,532 |
| light | `all` | 402 | 705 | 166 | 139 | 1,409 |
| light | `each` | 1,631 | 1,314 | 763 | 454 | 4,161 |

- **Repeated passes cost more than anything else.** One callback per pass takes
  about 3.3x the CPU of one pass for the whole query. By pass 11, folding in a
  14 MB callback takes 1.27 s; it took 0.15 s in pass 2 (`python_merge.py`). The difference is
  loading, re-merging and rewriting what was already merged.
- **Bytes come next.** The same results with light payloads take about half the
  time, because loading and saving are most of a pass.
- **Little is left in the merge's own Python.** Skipping
  `combine_unique_dicts` for identical lists saves about 4% of a one-pass
  query. Making glibc keep freed memory saves about 6%, for a third more
  memory.
- Redis itself is about 2-4% of the time.

## What this says

**Most of today's time is Python overhead that Python can remove.**

- The cyclic GC is about 40% of the run. A pass holds millions of parsed
  objects, and every collection rescans them all.
  - Under GC, `merge_results_by_node` takes 1,005 ms; with GC off, 224 ms.
  - The merge makes no reference cycles worth collecting, so turning GC off
    for the pass is safe. This is what `aragorn_omnicorp` already does.
- The stdlib `json.dumps` signatures in `combine_unique_dicts` are most of
  what is left in `merge_kgraph`: 805 → 294 ms with orjson.
- Together these give 1.9-2.3x on every workload and schedule. The merged
  output stays identical.

**Rust gains less here than it did for aragorn.score.**

- The aragorn.score ranker was numeric Python code, and Rust ran it 13-20x
  faster.
- Here, decompressing, parsing, serialising and compressing are already native
  code in Python (zstd and orjson). orjson is about as fast as serde_json at
  building a document tree: compare python-tuned and rust-value.
- What remains is moving and hashing millions of small strings and maps.
  Rust is faster at this, but not by an order of magnitude.

**The gain left for Rust is the data model, not the language.**

- rust-typed is 1.3-1.5x faster than tuned Python, mainly because it never
  builds the attribute and publication payloads it only moves:
  - parse takes about 2.5x less time (279 → 114 ms) and serialize 1.4x less;
  - de-duplicating overlapping attribute lists is cheaper.
- Python can't do this: orjson only parses whole documents.
- It is also roughly where serde_json stops. Per callgrind, rust-typed spends
  most of its time in serde_json's byte scanner, which re-scans the same raw
  text as it expands it (node, then attribute list, then hash). Going further
  needs a SIMD scanner that indexes a document once and expands from that
  index.

**Batching matters as much as the language.**

- Folding a query in one pass instead of eleven is 2.8-4x faster in every
  implementation.
- Each pass reloads, re-merges and rewrites the whole accumulated response.
  Fewer, larger passes therefore save more than any rewrite measured here:
  `merge_max_fold`, and how long callbacks are left to pile up while a pass
  runs.

## Recommendation

1. **Make the two Python changes now. (Done.)** `merge_messages_by_ids` turns
   the cyclic GC off for the pass, the same way `aragorn_omnicorp/worker.py`
   does. `combine_unique_dicts` (`shepherd_utils/shared.py`) builds its
   signatures with orjson, so every worker using `merge_kgraph` gains.
   Measured with the worker's own code against `--before`: 2.19x (`all`),
   1.99x (`1,2,4,4`) and 1.94x (`each`), with the same merged output.
2. **Don't port the merge to Rust yet.**
   - On top of step 1 it would add 1.3-1.5x.
   - It costs a PyO3 module, a maturin build stage and a parity CI job, as
     aragorn.score's port does.
   - It would also need a second implementation of a merge that changes often:
     `workers/merge_message/worker.py` has had 20 commits since June. The
     aragorn ranker is stable by comparison.
3. **If merge latency is still a problem after that, look at the number of
   passes.** Each pass re-merges the whole accumulated response. Fewer passes
   per query, or keeping the accumulator from being rebuilt each pass, saves
   more than a rewrite would. That is a design change, in either language.
4. **Validate on real callbacks before deciding anything that depends on the
   last 1.5x.** The synthetic workload's overlap and attribute sizes set how
   much the typed variant saves.

## Running it

```sh
cd benchmarks/merge_message
./run.sh                                   # 11 callbacks, every variant, 3 schedules
REPEAT=5 VARIANTS="python-before python rust-value rust-typed rust-typed-zstd4t" ./run.sh
python gen_messages.py --out out/contra --rule-key contraindicated_for
SCHEDULES="all 4,5,5,5,5,5,5" ./run.sh out/contra
```

With realistic payloads, through the real entrypoint (it empties the Redis it
is given):

```sh
python gen_messages.py --out out/real --attributes-from \
    ../../scripts/responses/arax-dev/MONDO_0007186_response_1.json
redis-server --port 6399 --save '' --requirepass supersecretpassword &
REDIS_HOST=127.0.0.1 REDIS_PORT=6399 python worker_pass.py out/real
```

It needs Python with Shepherd's dependencies (`python_merge.py` imports the
worker) and a Rust toolchain. Outputs go to `<workload>/runs/`.

Each runner also runs on its own:

```sh
python python_merge.py out/default --schedule all --repeat 3 [--before] \
    --out out/py.json --save-message out/py.final.json.zst
python python_merge.py out/default --schedule all --profile    # cProfile of the merge
R=rust/target/release/merge_message_rs
$R out/default --schedule all --repeat 3 --variant typed|value [--threads 4] \
    --out out/rs.json --save-message out/rs.final.json.zst
python compare.py times out/py.json out/rs.json
python compare.py messages out/py.final.json.zst out/rs.final.json.zst
cd rust && cargo test --release                               # canon.rs tests
```

Files:

- `gen_messages.py`: the synthetic workload.
- `python_merge.py`: the worker's merge, pass by pass.
- `worker_pass.py`: the worker's pool entrypoint against a throwaway Redis.
- `rust/`: the Rust runner, with `merge.rs` (value), `typed.rs` (typed) and
  `canon.rs` (canonical hash).
- `compare.py`: timing tables and the merged-response check.
- `run.sh`: all of the above.
