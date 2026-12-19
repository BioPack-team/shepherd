# Split vs fused: aragorn.omnicorp + aragorn.score

Does splitting a query's pipeline into one worker per operation buy
throughput, or does it cost throughput? This benchmark runs the same two
operations both ways on the same CPUs and measures what a stream of queries
sees.

- **split**: `workers/aragorn_omnicorp` and `workers/aragorn_score`, as
  deployed. Each has its own pinned cores and process pool. The response is
  saved by omnicorp, handed over the broker, and loaded again by score.
- **fused**: `workers/aragorn_overlay_score`, one pool over all the cores.
  Each task loads the response once, runs the overlay and then the scorer on
  the same decoded message, and saves once. Its GC handling matches the split
  pair's (off for the overlay, as omnicorp has it; on for scoring, as
  aragorn.score has it), so the only difference is the save, hop and load in
  between.

Both run the real workers as separate processes, against a real Redis and
Postgres, through the broker exactly as in production. The harness enqueues
each query on the first stream and reads it off `finish_query` (it plays
finish_query). Latency is measured on Redis' clock, from the stream ids.

## Running it

```sh
# the workload: 3 templates each of a small and a large answer, plus omnicorp
# stores (curies LMDB, shared-counts CSR) covering them
python benchmarks/split_vs_fused/run.py prepare --data $TMPDIR/svf

python benchmarks/split_vs_fused/run.py sweep --data $TMPDIR/svf \
    --layout fused:3 --layout split:1+2 --calibrate 5 \
    --rates 0.4,0.8,1.1,1.3,1.6,2.0 --duration 150 --out results.jsonl

python benchmarks/split_vs_fused/report.py results.jsonl
```

- **Layouts.** `split:A+B` pins omnicorp to A cores and score to B;
  `fused:N` pins the fused worker to N cores.
  - Cores are assigned from `--first-core` (default 1) up. Redis, Postgres and
    the harness get the cores below it.
  - Each pool is sized to its cores with `POOL_MAX_WORKERS`, which is what
    `resolve_pool_workers` does from a cgroup limit.
- **Arrivals** are open-loop Poisson at each `--rate`. The mix is 80% small
  and 20% large by default (`--mix`).
  - Every layout at a given rate gets the same seeded schedule: the same
    queries, in the same order, at the same times.
  - `--calibrate N` first runs N of each size one at a time. That gives the
    service time with no queueing, plus each stage's own time.
- **Requirements:** `redis-server` and Postgres binaries (`PG_BIN`, default
  `/usr/lib/postgresql/16/bin`). If the harness runs as root, Postgres runs
  as the `postgres` user. Install Shepherd with omnicorp's and score's
  dependencies, and build the Rust scorer for `--scorer rust`.

### The workload

The answers are `benchmarks/aragorn_score/gen_message.py` messages: one
pinned disease, gene/chemical support paths, and support graphs. Every edge
and node is padded with real attributes from the captured ARAX response in
`scripts/responses/arax-dev/`, minus the ones the scorer reads. A synthetic
edge alone is ~0.2 KB, where a real one is several KB, so without the padding
the save and load being measured would be unrealistically cheap.

| | results | edges | stored (zstd) | JSON |
|---|---|---|---|---|
| small | 300 | ~1,800 | 0.5 MiB | 4 MiB |
| large | 3,000 | ~42,000 | 7.8 MiB | 88 MiB |

For scale, `benchmarks/merge_message` cites 11 real callbacks merging into
49 MB / 40,571 edges, so the large case is a realistic creative answer, not
an extreme one.

## Results (2026-12-19)

Setup:
- 4-vCPU VM (Xeon @ 2.10 GHz), with 3 cores for the workers and 1 for
  Redis, Postgres and the harness.
- Python scorer (`ARAGORN_SCORER` default).
- 150 s of arrivals per rate.
- Raw records: `results/2026-12-19_python.jsonl.gz`.

### Service time, one query at a time

| layout | small | large | large, by stage |
|---|---|---|---|
| fused:3 | 0.23 s | 6.56 s | overlay_score 6.56 s |
| split:1+2 | 0.25 s | 8.62 s | omnicorp 1.61 s + score 7.07 s |
| split:2+1 | 0.25 s | 8.66 s | omnicorp 1.60 s + score 7.05 s |

- Fusing saves **~2.1 s (24%) of a large query's own time**. That's the save
  between the operations, the hand-off, and score's load of the overlaid
  message.
- The broker hop itself is cheap: end-to-end latency is within ~50-70 ms of
  the stages' sum.

### Under load

Throughput is queries completed over the span from the first submit to the
last completion. `wait` is the median latency less the median service time.

| rate (q/s) | layout | throughput (q/s) | small p50 | small p95 | large p50 | large p95 |
|---|---|---|---|---|---|---|
| 0.4 | fused:3 | 0.49 | 0.21 s | 0.29 s | 7.1 s | 7.4 s |
| 0.4 | split:1+2 | 0.48 | 0.29 s | 1.55 s | 9.1 s | 10.2 s |
| 0.4 | split:2+1 | 0.48 | 0.66 s | 16.4 s | 10.7 s | 23.3 s |
| 0.6 | split:2+1 | 0.64 | 9.3 s | 24.3 s | 17.7 s | 26.3 s |
| 0.8 | fused:3 | 0.90 | 0.22 s | 2.27 s | 7.1 s | 7.8 s |
| 0.8 | split:1+2 | 0.84 | 2.53 s | 11.6 s | 9.5 s | 18.1 s |
| 1.1 | fused:3 | 1.20 | 0.23 s | 10.7 s | 6.8 s | 14.0 s |
| 1.1 | split:1+2 | 1.02 | 8.14 s | 37.4 s | 14.0 s | 37.0 s |
| 1.3 | fused:3 | 1.40 | 0.92 s | 14.1 s | 7.2 s | 18.4 s |
| 1.3 | split:1+2 | 1.07 | 17.2 s | 58.9 s | 25.4 s | 62.5 s |
| 1.6 | fused:3 | 1.61 | 5.06 s | 20.7 s | 10.2 s | 25.5 s |
| 1.6 | split:1+2 | 1.05 | 38.8 s | 105 s | 51.0 s | 110 s |
| 2.0 | fused:3 | 1.70 | 14.5 s | 39.0 s | 24.8 s | 44.3 s |
| 2.0 | split:1+2 | 1.04 | 78.6 s | 154 s | 91.8 s | 159 s |

(No query failed in any run.)

### What it shows

- **The fused worker has ~60% more capacity on the same cores.** The best
  split layout tops out at ~1.05 q/s, while fused keeps up with 1.6 q/s and
  reaches ~1.7 q/s. This is far more than the 24% per-query saving, for
  two reasons:
  - The serialization tax comes out of the shared CPU budget.
  - Each split stage can only use its own cores. In `split:1+2` omnicorp's
    core sits mostly idle while queries queue at score. Fused lets any free
    core take any query.
- **The split layout has to be sized to the workload, and the wrong split is
  very expensive.** `split:2+1` is the same code on the same 3 cores, with
  one core moved from score to omnicorp. It saturates at ~0.64 q/s, and its
  small-query p95 is already 16 s at 0.4 q/s.
  - The right ratio depends on the size mix and on which scorer runs (the
    Rust scorer shrinks score's share). In production it would also drift as
    traffic does.
  - Fused has no ratio to get wrong.
- **Small queries wait behind large ones in both designs.** This is a
  property of any shared queue, not of fusion.
  - In split, small queries queue at score behind large ones. At 0.8 q/s the
    small-query median is already 2.5 s.
  - Fused delays it: small p50 stays near service time up to 1.1 q/s, but
    small p95 grows when several large queries arrive together.
  - The fix for that is separate lanes by size (a pool or stream for large
    answers), not more stages.
- **Per-stage isolation didn't protect anything here.** At every rate, both
  sizes have lower p50 and p95 fused than split.

### Caveats

- **One machine, one run per point.** Treat differences under ~10% as noise.
  Everything above that is far outside it.
- **3 cores.** A deployment has more cores per worker and more replicas,
  which smooths queueing in both designs. The service-time saving and the
  stranded-capacity effect don't depend on scale. How much each design's
  tail improves with more cores does, so the capacity gap is the number to
  carry over, not the p95s.
- **Python scorer** in the results above. For `ARAGORN_SCORER=rust`, see
  "With the Rust scorer" below.
- **Synthetic answers.** They are padded to realistic weight, but real
  answers have a messier size distribution with a longer tail. That makes
  the head-of-line effect worse in both designs.
- **Memory per child:** a fused pool child holds one message through both
  operations, about what the score child holds today, so peak memory per
  core is unchanged.

## With the Rust scorer

`--scorer rust`, same machine and workload, 120 s of arrivals per rate. Raw
records: `results/2026-12-19_rust.jsonl.gz` (the sweep) and
`results/2026-12-19_rust_service.jsonl.gz` (an earlier service-time run).

The fused worker hands the overlaid message to the Rust scorer as an encoded
blob, the same input the split score worker reads from Redis. So it does the
same CPU work as the split pair, and skips only the Redis SET/GET and the hop.

### Service time: no measurable difference

Large answer, one query at a time, median of 5:

| run | fused:3 | split:1+2 | split:2+1 |
|---|---|---|---|
| first | 2.79 s | 3.51 s | – |
| second (with the sweep) | 3.35 s | 3.01 s | 3.08 s |

- The two runs disagree in direction, by about as much as their own spread
  (~±0.5 s between repeats).
- So with Rust, fusing doesn't make a single query measurably faster. That's
  what the work implies: the encode the split pair does in omnicorp's save,
  the fused worker does for Rust.
- (An earlier version of this README read the first run as "~20% faster";
  the second run doesn't support that.)

### Under load: fused still has more capacity

| rate (q/s) | layout | throughput (q/s) | small p50 | small p95 | large p50 | large p95 |
|---|---|---|---|---|---|---|
| 1.0 | fused:3 | 1.14 | 0.13 s | 0.62 s | 3.4 s | 3.9 s |
| 1.0 | split:2+1 | 1.14 | 0.15 s | 1.80 s | 3.2 s | 4.0 s |
| 1.0 | split:1+2 | 1.14 | 0.12 s | 1.60 s | 2.8 s | 4.0 s |
| 1.8 | fused:3 | 2.11 | 0.15 s | 2.79 s | 3.4 s | 5.3 s |
| 1.8 | split:2+1 | 2.11 | 1.12 s | 4.19 s | 3.6 s | 6.1 s |
| 1.8 | split:1+2 | 2.00 | 2.46 s | 10.3 s | 4.4 s | 11.4 s |
| 2.4 | fused:3 | 2.63 | 0.18 s | 3.96 s | 3.5 s | 6.4 s |
| 2.4 | split:2+1 | 2.63 | 2.60 s | 10.8 s | 4.9 s | 12.7 s |
| 2.4 | split:1+2 | 2.31 | 7.92 s | 22.6 s | 11.2 s | 23.4 s |
| 3.0 | fused:3 | 3.12 | 0.88 s | 8.04 s | 4.0 s | 10.4 s |
| 3.0 | split:2+1 | 2.90 | 10.3 s | 20.6 s | 11.9 s | 21.9 s |
| 3.0 | split:1+2 | 2.36 | 30.7 s | 39.9 s | 30.2 s | 41.7 s |
| 3.6 | fused:3 | 3.68 | 0.82 s | 7.49 s | 3.5 s | 9.4 s |
| 3.6 | split:2+1 | 3.09 | 23.2 s | 26.9 s | 23.6 s | 28.8 s |
| 3.6 | split:1+2 | 2.40 | 46.2 s | 65.2 s | 41.0 s | 66.6 s |
| 4.2 | fused:3 | 3.80 | 13.6 s | 17.8 s | 16.0 s | 20.2 s |
| 4.2 | split:2+1 | 2.95 | 43.5 s | 54.5 s | 45.2 s | 56.7 s |
| 4.2 | split:1+2 | 2.30 | 64.7 s | 97.8 s | 64.6 s | 103 s |

(No query failed.)

- **Capacity:**
  - fused ~3.8 q/s;
  - the better split (2+1) ~3.0-3.1 q/s, so fused has ~25% more;
  - today's split (1+2) ~2.35 q/s, so fused has ~60% more.
- **Latency:** at every rate from 1.8 q/s up, fused has the lowest p50 and
  p95 for both sizes, and by a wide margin once a split layout nears its
  ceiling. At 1.0 q/s the three are within noise, except small-query p95,
  where fused is lower.
- **Where the gain comes from:** almost all of it is pooling, not skipped
  serialization, since per-query cost is about the same here. Every core
  can take whichever stage is waiting. With the Python scorer, the gain was
  both.
- **The best split flipped, as predicted.** With Rust, omnicorp is ~60% of a
  large query's CPU, and 2+1 beats today's 1+2 at every rate above 1.0 q/s.
  With the Python scorer it was the reverse: 1+2 saturated at ~1.05 q/s and
  2+1 at ~0.64. A deployment that switches scorers has to re-split its cores
  to keep up. The fused worker doesn't.

### The GC during the encode

The encode for Rust runs with the GC still off, as omnicorp's save does. The
first version re-enabled it before the encode. That fused run measured 3.54 s
against split's 3.26 s, which in light of the run-to-run spread above is not
evidence either way. The change stands on the reasoning: a collection pass
then has millions of live containers to scan, and nothing in the encode
needs it.

## Separately: GC in aragorn.score

While setting this up, I found that `aragorn.score` runs with Python's cyclic
GC on. omnicorp and merge_message turn it off for the task, because the
decoded message is millions of acyclic containers.

The first version of the fused worker had GC off for the whole task. It ran a
large query in ~4.1-4.8 s against ~6.4 s with GC matched. So **turning GC off
in aragorn.score would save roughly 1.5-2 s per large query in either
design**.

It's kept out of the comparison above, so that only fusion is measured. It
deserves its own change, with a check that the Ranker's structures really
are acyclic (or a `gc.collect()` after each task).
