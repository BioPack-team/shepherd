# ARAX port library

A module-for-module port of the ARAX reasoner (`RTXteam/RTX`, pinned to commit
`9485431`), run in-process by Shepherd's ARAX worker (DEC-14 in
`docs/ARAX_PORT_BASELINE.md`).

It is in sync with `RTXteam/RTX` `master` @ `419df9aaa` (2026-12-15). The changes taken
since `9485431` are listed in `docs/ARAX_TRAPI2_UPSTREAM_SYNC.md`, and each file's
header names the ones it has.

Rules for this directory:

- **Upstream layout and names.** Each ported file keeps its ARAX filename
  (`ARAX_resultify.py`, `Expand/trapi_querier.py`, ...) and its code, so it can
  be diffed against the pinned upstream commit.
- **Header on every ported file.** It names the upstream path and lists every
  change from upstream. "Import paths only" means the code is otherwise
  identical.
- **Parity first (DEC-1).** Upstream bugs and quirks are kept. Changes are only
  the ones a recorded decision requires (for example, DEC-4 Retriever-only,
  DEC-18 the KP cache in Shepherd's data store), and each is listed in the file
  header.
- **Not reformatted.** The directory is excluded from Black (`pyproject.toml`)
  to keep the upstream diff small. Shepherd-specific glue lives in
  `workers/arax/`, which is formatted as usual.
- **TRAPI 2.0 (DEC-20).** The port speaks TRAPI 2.0 throughout: its TRAPI
  models are ARAX's own generated classes, vendored in `openapi_server/` and
  regenerated in the 2.0 shape (see its README), and every module reads and
  writes 2.0 shapes. Files changed for 2.0 say so in their headers.
- **Stand-ins, not ports.** Where ARAX talks to infrastructure Shepherd
  replaces (config files, MySQL, S3), a small file keeps the upstream name and
  interface but is backed by Shepherd: `RTXConfiguration.py`,
  `ARAX_query_tracker.py`, `ResponseCache/response_cache.py` and
  `Path_Finder/utility.py`. Their headers say so.
- **xCRG is upstream's package.** `connect(action=xcrg)` runs the PyPI
  package `catrax-xcrg` at the version upstream ARAX `master` pins (DEC-25;
  it replaced the vendored copy of DEC-21). Its known bugs are tracked in
  Shepherd's issues and pinned as strict xfails in `tests/unit/arax/test_xcrg.py`.

Parity tests are in `tests/unit/arax/`: `test_expand_parity.py` (Expand) and
`test_query_parity.py` (whole queries through `ARAXQuery`), each against goldens
recorded from upstream ARAX (TRAPI 1.6) and translated to 2.0 offline by
`tests/unit/arax/trapi2_goldens.py`.
