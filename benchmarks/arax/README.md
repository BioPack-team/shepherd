# ARAX benchmarks

Two benchmarks of the in-process ARAX port (the `arax` worker). What they
have measured so far is in `docs/ARAX_PERFORMANCE.md`.

## Real queries: where the time goes

`savings/` runs real queries through the port one at a time, against a
recorded Retriever, and reports each query's wall time, CPU time and memory,
split over its steps. See `savings/README.md`.

## xCRG on synthetic data

`xcrg_bench.py` runs xCRG (the `catrax-xcrg` package, ARAX's
`connect(action=xcrg)`) on a synthetic inferred MVP2 query the size of a real
one, with no services needed:

```sh
PYTHONHASHSEED=0 python benchmarks/arax/xcrg_bench.py              # as the worker runs it
PYTHONHASHSEED=0 python benchmarks/arax/xcrg_bench.py --unpatched  # the package as released
PYTHONHASHSEED=0 python benchmarks/arax/xcrg_bench.py --profile /tmp/xcrg_profile
```

Each run prints its wall and CPU time, peak memory, the time in each function
`shepherd_utils/arax_xcrg_patches.py` replaces, and a digest of the answer
(`sha=`), which is the same with and without the replacements. On a 4-CPU
machine:

| | Wall (s) | CPU (s) | Peak memory (MB) |
|---|---|---|---|
| The package as released (`--unpatched`) | 43.0 | 40.5 | 2,575 |
| As the worker runs it | 11.2 | 8.6 | 1,367 |

`--profile` needs `pyinstrument` and writes the call tree, with the package's
own frames, as text and HTML.

## Shared pieces

`harness.py`, `cases.py`, `universe.py` and `mock_retriever_server.py` are
the synthetic knowledge graph, mock Retriever and mock Node Normalizer that
`savings/run.py --offline` uses to try the real-query benchmark without any
service.
