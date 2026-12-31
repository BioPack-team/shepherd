# ARS Parity Register

The behavior contract for Shepherd's hosted port of the Translator ARS
([NCATSTranslator/Relay](https://github.com/NCATSTranslator/Relay)).

**Pinned upstream commit:** `4d38cd2e9b3e1903b2e651aba0ed611cb8371016`
(master, re-pinned 2026-12-08 from the 2026-11-12 pin at
`84a66c183a8ac97556b7d9030d610b4d107269ac`, itself re-pinned from
`2b2121df740a4c8bc47bb2e6bafa9e52f748f028` (2026-09-23),
`3e65975db287a73afa4388b7dbaf3c64d0d218c4` (2026-09-05) and the original
2026-09-01 pin at `dd1e71b8284de746f9d11e4fc823bf57861e081f`; goldens are
regenerated from a fresh clone of the pinned commit).

Behavioral changes accepted with the 2026-12-08 re-pin. The headline is
**Relay PR #922 (trapi20-integration): upstream now speaks TRAPI 2.0**, as
the port has since 2026-09-23 (deviation 18), so the goldens are now Relay's
own output over the 2.0 corpus rather than a translation of its 1.5 output
(see "Golden regeneration"). Run that way, Relay's merge reproduces the
port's `merge_ab` / `merge_ba` / `merge_pipeline_ab` goldens unchanged.

- **Relay PR #922, result keys**: the merge's result map and the ranker
  fusion both identify a result by `bindings.result_key`: the set of ids
  bound to each query node, per query node. Before, the merge keyed on
  the single-id bindings only (a node bound to several ids dropped out of
  the key) and the fusion on the union of all bound ids. A result with a
  binding that names no usable id has no key: the merge never combines it
  and the fusion never matches it. Two results of ONE message with the
  same key are now combined with `mergeDicts` (before, the later one
  replaced the earlier in the map and was lost). Ported as
  `shepherd_utils/ars/bindings.py` (`merge.getResultMap`,
  `ranker_fusion._result_key`). Goldens: `ranker_fusion` case
  `duplicates_and_set_keys` (a result binding `{Y:1, Y:2}` no longer
  matches a ranker's `{Y:1}`), and the new `ranker_fusion_trapi15` (the
  same cases in 1.5 form, which upstream still reads).
- **Relay PR #922, merge clean-ups**: the end-of-merge averaging of
  list-valued `normalized_score`s is gone (nothing has produced them since
  PR #898), and `mergeDicts`' `analyses` branch ignores a null incoming
  list. Upstream also fixed, itself, three bugs the port had already
  declared divergences for: the `node_bindings` for/else, the early
  `return` out of the `attributes` / `analyses` branches, and the
  blocklist's unbound accumulators / last-path-only `path_bindings` pruning
  / support graphs matched against edge ids. The divergence entries
  `mergedicts/node_bindings` and `merge_ba...e1.qualifiers` are parity now;
  so are `premerged_inputs.arax...analyses.0` and
  `merge_pipeline_ab...analyses.0` (the 2.0 corpus has no null score for
  upstream to coerce).
- **Relay PR #918 (mergeNames)**: `mergeDicts` treats a value that says
  nothing -- None, or a string that is blank, `none` or `null` in any case
  -- as missing (`merge.is_missing`). A missing merged value is filled in
  from the current side (e.g. a node named `"None"` by one ARA takes the
  other's name); a missing current value leaves the merged one alone.
  Golden: `mergedicts/none_merged` (`{"a": null}` merged with `{"a": 5}`
  is now `5`).
- **Relay PR #922, blocklist**: a result bound to a removed node is removed
  without its analyses being pruned or counted, so the "Removed the
  following counts" log's `analyses` no longer includes them. Golden:
  `remove_blocked` (`analyses` 4 -> 3).
- **Relay PR #922, child stats**: an ARA child's `result_stat` is computed
  with `ScoreStatCalc(use_analysis_scores=True)`: the summary statistics of
  each result's mean analysis score. It was `{}` since PR #891 (an ARA's
  answer carries no `ordering_components`). Merged versions are unchanged
  (their results' confidences). Goldens: `scores.*.stat_child`.
- **Relay PR #904 (result-count-aux-graph)**: `last_merged_completed`
  carries `results_count` and `aux_graph_count`, the number of results and
  auxiliary graphs in the final merged version's payload, instead of PR
  #899's `results_stat` (`notify.merged_counts`; both null when that
  payload can't be read, where upstream would raise). The replay to a late
  subscriber of a cached answer carries them too.
- **Relay PR #920 (query-completion-bug)**: a parent whose children
  balance but which has no merged version recorded completes with the
  empty merged message, as a zero-count one does. Upstream's bug was a
  stale parent copy; the port re-reads the parent's `merged_version` after
  reading the children, so a merge that lands between the two reads is
  never mistaken for none.
- **Relay PR #924 (annotator-issue)**: the annotator runs on one event loop
  kept for the life of the process (`annotate.run_on_annotator_loop`, per
  thread). The annotator caches HTTP clients between calls -- the
  Elasticsearch backend's `httpx.AsyncClient` is not keyed by loop -- so
  the port's `asyncio.run` per call (deviation 2b) handed every call after
  a pool child's first a client whose connections belonged to a closed
  loop. Both pool children (`ars_premerge`'s annotation, `ars_merge`'s
  post-process) now use it.
- **Relay PR #914 (db-read-write-performance)**: log entries are stamped
  to the millisecond (`format_log_timestamp`: `2026-12-08T13:53:45.540Z`);
  the port's `log_timestamp` follows (it already wrote RFC 3339 UTC,
  without the milliseconds). The rest of the PR (narrower DB reads,
  `remove_blocked` no longer saving, an E/444 post-process saving the
  blocklist-filtered data) the port already does: its post-process is pure
  and the caller saves the final payload whatever the outcome.
- **Relay PRs #922 / #925, validation skipped upstream**: Relay no longer
  validates an ARA's answer, "until a TRAPI 2.0 validator is available",
  and has dropped `pre_merge_process` from its synchronous path too. The
  port follows by default: it validates (with TOM's 2.0 models, deviation 1,
  the validator upstream is waiting for) only a query that asks, with the
  submit body's top-level `"validate": true`, or every query that sends no
  flag when `ARS_VALIDATE_RESPONSES` is set. A validated query's invalid
  answer ends its child E/422; any other answer is merged as sent, as
  upstream does. Since validation decides what is merged, the response
  cache keys a validated query apart (`shepherd_utils.ars.validation`;
  unvalidated keys are unchanged). The verdict goldens stay pinned to the
  last TRAPI 1.5 record.
- **Relay PR #927 (remove-merge-deepcopy)**: `mergeMessages` merges in
  place, snapshotting the incoming results for the ranker fusion first.
  The port already did both (deviation 23: `copy_inputs=False`, and the
  fusion reads premerge's ranking snapshot).
- **Relay PR #923 (catch-timeout-bugs)**: the watchdog reads each
  message's agent name in its query and tolerates null `params`. The port
  already did both (deviation 3).
- **Relay PR #909 (gc-tuning)**, ported differently: upstream raises the
  cyclic collector's thresholds to `100000,50,100` (`ARS_GC_THRESHOLD`).
  Benchmarked on the port's own pool-child work
  (`benchmarks/ars_gc/README.md`), that recovers only about half of the
  collector's ~20% share of each query, so the ARS pool children instead
  turn the collector off for each call and back on after
  (`process_pool.with_gc_paused` on `intake_in_child` and
  `merge_and_postprocess_in_child`), as `merge_message` and
  `aragorn.omnicorp` already do: about 15-20% faster per query, with no
  growth in memory. No `ARS_GC_THRESHOLD` variable. Nothing to port: PR #915
  (the callback view answers `{"pk"}` instead of the full message; the
  port serves no callback, deviation 16), PRs #907 / #916 (an OTel span,
  then reverted), PRs #905 / #906 / #908 (dependency and test clean-up),
  PRs #910 / #912 / #928 (SmartAPI registrations), and the `latest_pk`
  agent lookup (the port already joins on the agent name).

Behavioral changes accepted with the 2026-11-12 re-pin:

- **Relay PR #891 (orderingByConfidence)**: `appraise_confidence` now
  sorts the merged results by `ordering_components.confidence`, highest
  first (a stable sort). `ScoreStatCalc` computes its median / mean /
  stdev / min / max over the results' `ordering_components.confidence`
  instead of their analyses' scores; a result without that dict or that
  member contributes nothing. So a merged version's `result_stat` is the
  confidence stats, and an ARA child's (computed from its answer as sent,
  which carries no ordering components) is `{}`. Goldens: `scores.*.stat`,
  `appraise_confidence`, and a new `scores/with_confidence` corpus case.
- **Relay PRs #894/#895 (pathfinderHotfix)**: an arriving response whose
  knowledge graph has no nodes counts as having no results (`[]`),
  whatever its results list says -- a Pathfinder answer could come back
  with one "result" and an empty graph. The `ara_response_complete`
  notification reports 0, and the child completes D/200 without being
  merged (`premerge.response_results`).
- **Relay PR #897 (876-add-RRF)**: post-processing fuses the hosted
  rankers' orderings with weighted Reciprocal Rank Fusion after the
  confidence step, so the RRF order replaces the confidence order. Each
  merged result scores `weight / (c + rank)` for every ranker that
  returned the same answer (same set of bound node ids), and gains
  `rrf_score`, `rrf_rank` (tied scores share one), `rrf_ranker_ranks` and
  `rrf_ranker_contributions`. Rankers: Aragorn (0.9) and ARAX (0.1), c =
  40; BTE has no weight. The rankings are the incoming child's answer and
  each finished (D) ARA child's own answer, as upstream queries them.
  Configured by upstream's environment variables, read on each merge, on
  the `ars_merge` container: `ARS_RRF_ENABLED` (default `true`),
  `ARS_RRF_ARAGORN_WEIGHT` (ARAX gets `1 - weight`), `ARS_RRF_C`; an
  invalid value logs a warning and falls back to the default. A failure
  is logged and swallowed. Ported as `shepherd_utils/ars/ranker_fusion.py`
  and `ars_merge`'s `apply_ranker_fusion`; the 2.0 binding read is in
  deviation 18. A ranker child whose response can no longer be read is
  left out with a warning (upstream would have read its row's payload).
  Goldens: `ranker_fusion` (new corpus file `ranker_fusion_cases.json`)
  and `ranker_fusion_default_config`.
- **Relay PR #898 (removePreProcess)**: the callback no longer runs
  `pre_merge_process` (score normalization; the infores stamping the
  port had already replaced with a report) or
  `remove_phantom_support_graphs` before validation. The port follows
  exactly: an ARA's answer is validated and merged as sent, results carry
  no `normalized_score`, dangling `biolink:support_graphs` references are
  neither removed nor reported, and the missing-infores report is gone
  with the stage that made it. This supersedes those parts of deviation
  21. The functions stay in `premerge.py` with their goldens, uncalled.
- **Relay PR #899 (results_stat_to_pub_sub)**: `last_merged_completed`
  carries `results_stat`, the final merged version's `result_stat`
  (`notify.merged_result_stat`; null when that row can't be read). The
  replay to a late subscriber of a cached answer carries it too.
- Nothing to port: PR #896 (an `ARS_DISABLE_OTEL` switch for upstream's
  own tracing; Shepherd's tracing has its own configuration), PR #903
  (`ANNOTATOR_QUERY_BACKEND` passed to upstream's Celery workers as well;
  Shepherd's annotator already runs in-process and reads the container's
  environment, see the PR #888 note below), PR #892 and the conftest
  change (README / test scaffolding).

Behavioral changes accepted with the 2026-09-23 re-pin:

- **Relay PR #885 (removeScrubMethod)**: `scrub_null_attributes` is gone,
  and with it the scrub step at the head of `pre_merge_process` and the
  "second scrubbing" stage (with its E/444) in `post_process`. Ported:
  the port's copy of the function, its golden (`scrub`), its corpus
  fixture, and its divergence row are removed; the pipeline goldens are
  unchanged (the corpus carried nothing the scrub touched).
- **Relay PRs #886 / #890 (RRF scores, then reverted)**: net zero; the
  pinned commit is the revert.
- **Relay PR #880 (inactive-endpoints)**: upstream's `config.yaml` now
  deactivates every ARA and KP except `infores:shepherd-aragorn`,
  `shepherd-arax` and `shepherd-bte`, and `get_or_create_actor` keeps the
  active flag in sync on every startup. Nothing to port: the de-federated
  port has no registry and fans out to exactly those three (deviation 16),
  so upstream has converged on the same roster.
- **Relay PR #888 (annotatorBackend)**: upstream's deployment passes
  `ANNOTATOR_QUERY_BACKEND` through to the `biothings_annotator` package,
  which already reads it at the pinned package commit. The port needs no
  code change -- the package runs in-process and reads the container's
  environment -- and documents the variable (README, config.py).

Behavioral changes accepted with the 2026-09-05 re-pin (everything else in
the range was OpenTelemetry/gunicorn/celery tuning):

- **Relay PR #884 (removeAppraiser)**: `post_process` no longer calls the
  external Appraiser or the Sugeno `compute_from_results` pass. When the
  merged message has results, `appraise_confidence` computes
  `ordering_components` locally (`confidence = 1 - prod(1 - score)` over
  each result's scored analyses; novelty/clinical_evidence 0.0), and its
  failures are logged and swallowed. `result_count`/`ScoreStatCalc` moved
  inside the results-non-empty guard, keeping the E/444 early return. The
  final-save block always runs (202 flips to D/200; save failure E/422).
- **Relay PR #883 (key-error fix)**: `mergeDicts` keys qualifier dicts by
  `qualifier_type_id`, so qualifier lists actually merge instead of the
  old swallowed-KeyError no-op.
- **Relay PR #882**: `Symptom` (NCIT:C4876) added to the blocklist.

**Golden regeneration:** goldens are produced by *running the upstream code*
over the corpus, never hand-written. Relay speaks TRAPI 2.0 since PR #922,
so it runs on the same 2.0 corpus the port's tests use and writes
`goldens.json` directly:

```console
$ python3.11 -m venv .venv-relay && .venv-relay/bin/pip install \
    django==4.2.23 celery==5.5.3 scipy==1.10.1 sympy==1.13.3 "numpy<2" \
    zstandard==0.23.0 objsize requests pyyaml pycryptodome pymysql \
    reasoner-pydantic==5.1.1 pydantic==1.10.22 opentelemetry-api \
    opentelemetry-sdk opentelemetry-instrumentation-celery \
    opentelemetry-instrumentation-django opentelemetry-instrumentation-httpx \
    opentelemetry-instrumentation-requests \
    opentelemetry-exporter-otlp-proto-grpc "redis>=5,<6"
$ PYTHONHASHSEED=0 .venv-relay/bin/python scripts/ars_parity/generate_goldens.py \
    --relay /path/to/relay-checkout                     # -> goldens.json
```

The script prints each declared divergence it has just overwritten with
upstream's output; re-apply them from the previous `goldens.json` (the port's
output) and the golden suite passes again. Re-pinning to a newer Relay
commit means: update the SHA here and in `generate_goldens.py`, regenerate,
review the golden diff, and consciously accept each behavioral change.

### Golden fixtures

| File | What it is |
|---|---|
| `tests/fixtures/ars_corpus/*.json` | the TRAPI 2.0 corpus: what Relay and the ports are run on |
| `tests/fixtures/ars_goldens/goldens.json` | Relay's output over that corpus (`generate_goldens.py`), with the `_divergences` block; `validate` / `_trapi2_verdicts` carried forward (below) |
| `tests/fixtures/ars_corpus/trapi15/*.json` | the corpus in its TRAPI 1.5 form. Relay ran on it until PR #922; only its ranker-fusion cases are still run (`ranker_fusion_trapi15`: upstream still reads 1.5 binding lists, and so does the port) |
| `tests/fixtures/ars_goldens/goldens_trapi15.json` | frozen: the last TRAPI 1.5 record, Relay @ `84a66c1` over the 1.5 corpus |

The 2.0 corpus is derived from the 1.5 one: `build_corpus.py` authors the
cases in 1.5 and writes both forms, translating with
`scripts/ars_parity/trapi2.py` (TOM's `dict_up_version` plus a few hand
rules: `results: []`, an empty `knowledge_graph.edges` and a node's / edge's
`attributes: []` are kept; an empty `query_graph` / `auxiliary_graphs` is
dropped; mergeDicts cases convert only their `node_bindings`; the score and
ordering cases are left as they are). `build_corpus.py` must reproduce the
committed corpus exactly.

From 2026-09-23 until the 2026-12-08 re-pin, `goldens.json` was itself a
translation of Relay's 1.5 output. Running Relay's own 2.0 code on the 2.0
corpus reproduced that translation everywhere except the behavior changes
accepted above and four entries that stopped being divergences, which is
the check that the translation had been faithful. (`trapi2.py` and the
golden translator that used it were git-ignored with the rest of
`scripts/` and never committed; `trapi2.py` was rebuilt on 2026-12-08 and
verified against the committed corpus, and the golden translator is no
longer needed.)

**Validation verdicts** are the one section not re-recorded. Relay's
`validate` is still reasoner-pydantic's 1.5 model and since PR #922 nothing
calls it; the port validates with TOM's 2.0 models (deviation 1). So
`goldens.json`'s `validate` keeps the verdicts of the last 1.5 record,
except those 2.0 itself changes, each declared in `_trapi2_verdicts`:
`kg_missing_edges` is now valid (`KnowledgeGraph.edges` is optional in 2.0)
and `pathfinder_qg_with_edges` is now invalid (`QueryGraph.edges` has
minProperties 1). The verdict cases apply the same mutations as before, in
2.0 spelling (`binding_missing_id` deletes a binding's `ids`).
`test_golden_parity.py` checks that pinning against `goldens_trapi15.json`,
and that the corpus responses and merged goldens are valid TOM 2.0
Responses.

Every golden matches upstream except the entries declared in the
`_divergences` block, where the golden records the **port's** output with a
reason. The TRAPI 2.0 ones:

- `mergedicts/qualifier_lists_conflicting_values`,
  `mergedicts/qualifier_lists_disjoint_types`: a conflict on a
  single-valued member keeps the first value instead of upstream's
  `[merged, current]` list (see deviation 18, KL/AT conflict policy);
- `scores/missing_analyses_key`, `scores/empty_analyses_list`: a result
  without analyses is skipped by the score passes instead of abandoning the
  batch (2.0 makes `Result.analyses` optional).

## Test layers

| Layer | What it pins | Where |
|---|---|---|
| 1. Golden function parity | merge/premerge/scoring/blocklist/ranker-fusion outputs, compared to upstream's own run over the TRAPI 2.0 corpus; validation verdicts, compared to the last TRAPI 1.5 record (see "Golden fixtures") | `tests/unit/ars/test_golden_parity.py` |
| 2. Lifecycle & state machine | status letters/coercion, completion arithmetic, orchestration, worker state machines, the ARA roster + broker handoff | `test_statuses.py`, `test_completion.py`, `test_ars_lifecycle.py`, `test_ars_fanout.py`, `test_ars_premerge.py`, `test_ars_merge_worker.py` (fold + post-process), `test_ars_watchdog.py`, `test_ars_notify.py`, `test_aras.py` |
| 3. API contract | paths, methods, status codes, error bodies, envelope shapes | `test_envelope.py`, `test_ars_api_contract.py` |
| 3b. Deliberate divergences | the upstream bugs the port does NOT reproduce | `test_upstream_bugfixes.py` |
| 3c. TRAPI 2.0 rules | validation strictness, null handling, ids unions, KL/AT conflicts, no emitted nulls / forbidden empties | `test_trapi2.py` (+ the 2.0 cases in the files above) |
| 4. Differential end-to-end | both stacks against the same mocked world | `tests/parity_e2e/` (run on demand; see its README -- since de-federation it compares the post-response pipeline only, as Shepherd's fan-out no longer reaches the mock ARAs) |

## Invariant index (register rows referenced from tests)

- **P-ST-1..4** — the six status letters, terminal set `{D,S,E,U}`,
  long-name mapping, save-time code coercion (R→202, D→200) with the
  `_skip_post_save` escape hatch.
- **P-ENV-1..6** — Django-serializer envelopes: DjangoJSONEncoder datetime
  format, exact model field order, long-form statuses, inline-decompressed
  `data`, FK/pk shapes (with `fields.agent` in place of upstream's
  `fields.actor`, deviation 16).
- **P-LC-1..6** — parent-completion counting verbatim from
  `message_post_save`: `finished` over the terminal set;
  `orig_count`/`merge_count` from result-bearing `ar*` agents; the
  `'E'/444` merge child satisfying its origin while any other merge error
  decrements; the empty-completion branch synthesizing an empty merged
  message (and, faithfully, *not* clearing subscriptions there).
- **P-NT-1..5** — `notify_subscribers` field overrides ('D'→admin,
  'E'→ars_error), stats attachment, the `{pk, timestamp, code}` payload
  base, `last_merged_completed` forcing code 200, per-client HMAC-SHA256
  over compact sorted-key JSON. Recipients are resolved when the event is
  emitted and carried in the `ars.notify` task (`client_pks`): the
  completion path clears the parent's subscriptions immediately after its
  final events, so a worker resolving them later would deliver to nobody.
- **Callback guard order** — applied by the `ars.premerge` intake to every
  response that comes back over the broker (deviation 16): dup-Done,
  repeated results, and errored child are skips (upstream's 200 text /
  409 / 400); validation failure flips the child E/422 (upstream's inline
  422 `Problem with TRAPI Validation`); `results: null` →
  `result_count = 0` while `results: []` leaves it None; a response whose
  knowledge graph has no nodes is read as `results: []` (Relay PRs
  #894/#895).
- **Timeouts** — parents exempt; merge children 8 min; everything else
  **5 min including pathfinder** (upstream's code, not its log message);
  code 598. Upstream's 15-minute ceiling on *creation* time is **not**
  reproduced (see the divergences below); the sweep is bounded by
  `ars_timeout_scan_limit` rows per pass instead.
- **Known-broken endpoints** — **none are reproduced any more.** Every
  upstream route that could only fail is either fixed or dropped; see the
  Endpoints table under the divergences below.
- **Upstream error-behavior parity** — a failed merge fold ends the shell
  merge child at once (E/500) instead of leaving it Running for the
  watchdog; see divergence 6. The crash-and-drop behaviors this
  row used to list (`decorate_edges_with_infores`'s UnboundLocalError --
  the function itself is gone since deviation 21 --
  `normalizeScores`'s IndexError, the `node_bindings` for/else, the
  `attributes`/`analyses` early returns) are **no longer reproduced** — see
  "Deliberate divergences from upstream" below.

## Documented deviations (all consciously accepted)

Infrastructure substitutions (behavior-preserving by definition):

| Upstream | Port |
|---|---|
| Celery on RabbitMQ (+beat) | Redis Streams workers (`ars.fanout`, `ars.premerge`, `ars.merge`, `ars.notify`) + the `ars_watchdog` loop |
| MySQL rows with inline zstd blobs | Postgres `ars_*` rows; blobs in Redis (hot) + a durable copy written at terminal status: a file under `ARS_PAYLOAD_DIR` (or an object in `PAYLOAD_S3_BUCKET`) when set, else `ars_message.data` bytea. With a cold store set, only the query, the newest merged version and each ARA's archived response are kept (deviation 20) |
| `merge_semaphore` + `select_for_update` + celery retry | broker lock per parent, lock-and-drain: `ars_premerge` records each validated child in a merge-ready index and wakes `ars.merge`; the worker that wins the parent's lock folds every ready child in arrival order and a loser simply acks (the semaphore column is still maintained for envelope parity; see deviation 17) |
| `expensive_gate` 12-token redis ZSET | per-worker `TASK_LIMIT` / pool sizing |
| self-proxy views `/ara-*/api/runquery`, SmartAPI discovery, HTTP dispatch to each ARA and the `POST /ars/api/messages/<pk>` result callback | **de-federated**: the ARS fans out only to the ARAs this Shepherd deployment hosts, by enqueueing each ARA's worker task, and receives every response over the broker (see deviation 16) |
| `Agent` / `Channel` / `Actor` tables, seeded from the `tr_ara_*` apps and `config.yaml`, with `/agents` + `/actors` to list and add to them | a static roster (`shepherd_utils/ars/aras.py`); `ars_message.agent` records the agent name a row belongs to instead of an actor FK; `GET /ars/api/aras` lists the roster with each ARA's live worker count |

Behavioral deviations:

1. **reasoner-pydantic replaced with translator_tom's TRAPI 2.0 models**
   (`shepherd_utils/ars/trapi.py`). History: the port first mirrored
   reasoner-pydantic 5.1.1's field requirements in hand-written pydantic-v2
   models (upstream's package is pydantic-1 only), with verdict parity
   golden-tested; with the move to TRAPI 2.0 (deviation 18) the verdict is
   TOM's `Response` model plus the schema's `anyOf` rule the models do
   not express (an Analysis has `edge_bindings` and/or `path_bindings`; a
   2.0 query graph needs only `nodes`). Verdicts are golden-tested over
   the same valid + broken corpora, in 2.0 form.
2. **Annotator**: the in-process `biothings_annotator` package, as
   upstream, with two deltas. (a) *Version pinning*: Relay installs the
   package as an unpinned git dependency off master, so its annotation
   logic shifts per image build; the port pins commit `82d3acc` in
   `workers/ars_merge/requirements.txt` and `test-requirements.txt`
   -- bump deliberately when re-pinning. (b) *Invocation*: the
   post-process runs in `ars_merge`'s process-pool child (and premerge's
   annotation in `ars_premerge`'s) on `run_on_annotator_loop`, one event
   loop per process, as upstream's since PR #924; the port's earlier
   `asyncio.run` per call stranded the annotator's cached HTTP clients on
   a closed loop (see the 2026-12-08 re-pin). Upstream dropped its
   `loop.is_running()` branch with the same PR. The consumption loop
   itself is verbatim (notfound-list skip, empty-dict skip, direct node
   indexing, quirky crash modes -> E/444).
3. **Watchdog intent fixes**: upstream indexed the Agent table with the
   *actor's* pk (outcome depended on row-id coincidence) until PR #923
   fixed it the way the port always had, joining actor→agent; and `ars-workflow-agent` parents are exempted
   alongside `ars-default-agent` (upstream would 598 workflow parents at 5
   minutes).
4. **Watchdog cadence**: 60s sweep vs. 3-minute beat. A timed-out message is
   marked *sooner after* its threshold; the thresholds themselves are
   identical. Each sweep also moves on stalled parents, which upstream has no
   equivalent of (see "Stuck or unbounded state").
5. **Callback micro-paths**: the async-200 self-GET race probe is dropped
   (upstream persists nothing on that path); the dead branch that upstream
   hits when a child already has stored `data` (a `str in bytes` TypeError
   → 500) is not reproduced.
6. **merge failure retries**: upstream celery-retries `merge_and_post_process`
   up to 20× (creating a fresh merge child per attempt), and a final failure
   leaves the shell merge child Running for the watchdog. The port fails
   once and ends the shell merge child right away as E/500, then runs the
   completion check, instead of waiting out the 8-minute merge timeout
   (#214). The terminal shape (an errored merge child decrementing
   `orig_count`) is the same; only the code (500, not 598) and the timing
   differ.
7. **notify stats on a custom-fields-less call**: upstream raises TypeError
   when `result_count` is set and no fields dict exists; the port carries
   the stats in a fresh dict.
8. **Empty-completion robustness**: when the parent's payload is missing
   (Redis TTL + no durable copy), the port synthesizes the empty merged
   message from `{"message": {}}` instead of upstream's KeyError.
9. **404 body for non-UUID pks**: Django returns its HTML 404 page (URL
   resolution fails); the port returns the endpoint's own
   `Unknown message: <pk>` text. Status code identical.
10. **Retention**: upstream never purges (out-of-band cleanup honors
    `retain`); the port drops the durable payload copies of whole
    non-retained finished trees after `ars_data_retention_days`, keeping
    row metadata, and deletes the trees' rows after
    `ars_row_retention_days`. Trees that back a live response-cache entry
    (item 13) are exempt while their cache generation is current. With
    `ars_payload_dir` set it also evicts whole finished trees' payloads,
    oldest first and cache-backed last, when the payload volume passes
    `ars_payload_evict_high_pct`. A message whose payload was dropped reads
    exactly as one past the age window (item 11). Retained trees are never
    touched. A tree's payloads include the archives of its children's ARA
    responses (deviation 22), which are kept and dropped with it.
11. **Payload inclusion in envelopes**: a single message GET loads its
    payload from the blob store, and one evicted from Redis with no durable
    copy renders `fields.data: null` (upstream MySQL always had it inline).
    `GET /ars/api/messages` no longer carries payloads at all — see the
    Endpoints table under the divergences below.
12. **Notification delivery retries** run in-process with upstream's backoff
    envelope (cap 300s, jitter, 8 attempts) instead of celery re-delivery,
    detached from the stream task that emitted them and bounded by
    `ars_notify_max_inflight` / `ars_notify_max_delivery_sec`. Retrying
    inline let one unreachable client callback pin a `TASK_LIMIT` slot for
    the whole ladder and stall every other query's notifications.
13. **Response cache** (Shepherd-native; upstream has none —
    `shepherd_utils/ars/cache.py`, design in
    `docs/ARS_RESPONSE_CACHE_PLAN.md`). With `ars_cache_enabled` there is
    one message tree per distinct query per cache generation. A submit
    whose structurally canonical query graph (node/edge/path ids treated
    as labels, key order and null/missing/empty ignored, lists as sets)
    plus non-empty `workflow` matches a completed prior submit is answered
    with **that tree's pk**: the `201` envelope is the source parent's
    (already `Done/200`, `merged_version` set) with the caller's own
    submit body as `data`, like any fresh parent; the merged response is
    fetched via `merged_version` as usual and keeps the source's
    node/edge/path labels and, once the tree is the cached answer, carries
    a stored `logs` line naming the cache source, key and generation. A
    submit matching an in-flight query is handed the leader's pk while it
    is still Running. No rows or payloads are written on a hit. Message
    GETs splice the stored payload bytes into the envelope without parsing
    them (the recent-messages list likewise). Because a hit's pk is already
    finished when the client subscribes to it, `query_event_subscribe` on a
    terminal pk **replays that message's completion notifications to the
    subscribing client** (`last_merged_completed` then `admin/complete`, or
    `ars_error`) and reports success, where upstream refused with "Query
    already complete"; with the cache disabled the refusal is preserved.
    Opt out per query with TRAPI 2.0 `parameters.bypass_cache` (no read,
    no write; 1.x's top-level `bypass_cache` is rejected at submit, see
    deviation 18);
    refresh one entry with `parameters.overwrite_cache` (no read, forced
    write); flush all by bumping the cache generation
    (`scripts/ars_cache.py invalidate` or the token-gated
    `POST /ars/api/cache/invalidate`). Source parents record their role in
    `params.cache` (`leader` / `overwrite` / `bypass` / `uncached`). Never
    cached: an empty merged result where an ARA child errored. Shared-pk
    consequences (retain/block act for all readers; timestamps and name are
    the first submitter's) are accepted. Tests:
    `tests/unit/ars/test_cache_key.py`, `test_cache_flow.py`, and the cache
    section of `test_ars_api_contract.py`.
13. **normalized_score is a plain float**: upstream stores rankdata's
    numpy.float64 through stdlib json (which accepts it as a float
    subclass); Shepherd's orjson blob codec rejects numpy scalars, so the
    port casts via ``.tolist()`` at the production site. Identical numeric
    values; regression-tested against the blob codec round-trip. (Moot in
    production since Relay PR #898: score normalization no longer runs.)
14. **Pre-merge processing is asynchronous** (post-parity change, accepted
    2026-09-08 after load testing): upstream runs pre_merge_process +
    phantom removal + TRAPI validation inline in its callback view; the
    port runs them in the `ars_premerge` worker because the inline CPU work
    saturated the server at 40 concurrent queries. Consequences for the
    callback response: a result-bearing POST always answers 201 with the
    child still Running (result_count/result_stat are set synchronously so
    the repeated-results 409 guard still holds); upstream's inline HTTP 422
    on validation failure becomes
    an async child E/422 with the same ara_failed_validation notification;
    upstream's inline-crash HTTP 500 becomes an async child E/500 with the
    same "Internal ARS Server Error" log entry. Terminal child states,
    notifications, merge inputs, and completion arithmetic are unchanged
    (`tests/unit/ars/test_ars_premerge.py`); a child stuck in premerge is
    covered by the watchdog's standard 5-minute 598.
15. **Callback responses do not echo the payload** (post-parity change,
    accepted 2026-09-08 with the same load testing): upstream's callback
    view answers with the full stored message inline in `fields.data`; the
    port answers both callback branches (result-bearing and no-results)
    with `fields.data: null`. Serializing the multi-MB payload back at the
    ARA -- which never reads the response body -- was the largest
    per-callback CPU cost on the server's event loop. Envelope shape,
    status codes, and every other field are unchanged; `GET` on the message
    still returns the payload. Alongside this, the remaining synchronous
    CPU on the callback path (request-body `json.loads`, `ScoreStatCalc`,
    the zstd blob encode in `save_message`) moved to threads, and the
    server runs 4 uvicorn worker processes (`WEB_CONCURRENCY` in
    `shepherd_server/Dockerfile`) vs. upstream's 8 gunicorn workers x 4
    threads.
16. **The ARS is de-federated** (post-parity change; the broker handoff
    was accepted 2026-09-10 as an internal short-circuit for the
    Shepherd-hosted actors, and on 2026-09-15 became the only path). The
    ARS fans out solely to the ARAs this Shepherd deployment hosts, a
    static roster in `shepherd_utils/ars/aras.py` (Aragorn, ARAX, BTE;
    `settings.ars_enabled_aras` narrows it). For each, ars_fanout creates
    the child under the ARA's agent name and enqueues the ARA's worker
    task directly -- persisting the same query record
    `POST /{ara}/asyncquery` would have -- with a
    `shepherd-ars://callback/<child_pk>` sentinel callback
    (`shepherd_utils/ars/handoff.py`). finish_query recognizes the
    sentinel and enqueues `{intake_child_pk, response_id}` on
    `ars.premerge`, whose `intake_internal_response` runs the upstream
    callback view's exact state machine (guard order,
    result_count/result_stat, the `ara_response_complete` notification,
    the no-results terminal rules, the generic-failure E/500 with its log
    entry) before premerging in the same task. So: no SmartAPI lookup, no
    channel matching (every hosted ARA takes standard and workflow
    queries alike, so the workflow actor is gone and every parent is
    `ars-default-agent`), no HTTP in either direction, and no
    `ars_public_host`. Differences in kind: the HTTP-level answers nobody
    read (the callback's dup-200 text, 409, 400, 422) become logged skips
    or asynchronous terminal states; a dispatch failure is the same child
    E/500 upstream recorded for a failed POST; an ARA query whose
    operation failed (finish_query passes `ara_status` along) errors the
    child with the code its worker named -- E/501 for BTE refusing a
    Pathfinder query (`shepherd_utils.query_errors`), E/500 otherwise --
    as upstream records an HTTP ARA answering non-200, instead of the
    clean D/200 with no results it used to read as; an intake whose response
    blob is missing leaves the child Running for the watchdog (the shape
    of a callback that never arrived); the child's payload carries no
    query logs (deviation 21); and a submit with no enabled ARA
    completes empty at fan-out time instead of sitting Running forever.
    Schema: `ars_message.actor` (FK) became `ars_message.agent` (the
    agent name), and the `ars_agent`/`ars_channel`/`ars_actor` tables are
    dropped -- `shepherd_utils.db._migrate_ars_registry` backfills and
    migrates a pre-existing volume at startup. The message envelope's
    `fields.actor` (an int pk) is now `fields.agent` (the name), and a
    trace node's `actor` block is `{agent, inforesid, ara}` (the Shepherd
    target, for an ARA's child) instead of the actor row's pk/channels/
    path. `GET /ars/api/latest_pk/<n>` and `/retain/<pk>` treat every
    submitted query as a parent (upstream keyed both on the default
    actor, which excluded workflow parents).
17. **Merge and post-process run together, draining a ready index**
    (post-parity change, accepted 2026-09-16). Upstream ran the fold and
    `post_process` in one Celery task; the port had split them across
    `ars_merge` and an `ars_postprocess` worker, which loaded, decoded,
    and re-saved the merged message a second time and let two versions of
    one parent post-process concurrently. They are one worker again:
    `ars_merge` folds a child and post-processes the new version in the
    same process-pool child that already holds it (blocklist, annotation,
    confidence, stats, with the same 444/422 stage codes). The child emits
    its own spans (`ars.merge.fold`, `ars.postprocess`, the `annotator`
    span with the package's httpx calls beneath) under the parent task's
    span context, which rides the pool call as a W3C carrier; pool
    children set up their own tracer provider for this
    (`shepherd_utils.otel.setup_pool_child_tracer`), and `ars_premerge`'s
    child does the same for `ars.premerge.process`.
    Work arrives through a per-parent merge-ready index (a sorted set in
    the data store) that `ars_premerge` writes before waking the stream;
    the worker that wins the parent's lock (`try_lock`, non-blocking)
    drains the index in arrival order, one merged version per child, and
    a worker that loses the lock acks without waiting or re-enqueueing
    (the previous port waited up to a minute on the lock and then
    re-enqueued itself with no backoff). Every merged version still gets
    its own row, its own `merged_versions_list` entry, its own post-process
    pass, and its own `merged_version_available` notification, so the
    completion arithmetic (one Done merge child per result-bearing ARA
    child) and every subscriber-visible shape are unchanged. Two timing
    differences: `merged_version_begun` is emitted after the fold and
    post-process have both finished (immediately before
    `merged_version_available`) instead of between them, and
    `parent.merged_version` is only ever advanced to a version that is
    already post-processed, so a reader never fetches a 202 merged
    version through it. `ars_premerge` likewise runs its stages in a
    process pool (they ran in threads under the GIL before) and, if a
    validated child cannot be recorded in the index, fails that child
    E/500 rather than leaving its parent waiting on a merge that never
    comes.
18. **The ARS speaks TRAPI 2.0** (accepted 2026-09-23; upstream Relay was
    TRAPI 1.5 until PR #922, merged 2026-12-02 and pinned 2026-12-08). The
    hosted ARAs answer in 2.0, clients submit 2.0, and the ARS validates,
    merges and serves 2.0, on `translator_tom` (TOM) 2.6 models and
    TypedDicts. Upstream's own 2.0 merge, blocklist and ranker fusion now
    match the port's on the corpus; what still differs from upstream is
    below:
    - **Submit** (`/ars/api/submit`) validates the body as a TRAPI 2.0
      query (`shepherd_utils.trapi.validate_query`: TOM's TypedDict
      validation plus rejection of the 1.x spellings 2.0 retired --
      top-level `log_level` / `bypass_cache`, `qualifier_constraints` /
      `attribute_constraints`, a path constraint's
      `intermediate_categories`). A bad query answers `400` with
      upstream's submit error shape (`failing due to None with the message
      <reason>`, text/html) before any row or task exists. Upstream's own
      shape checks (missing query graph, malformed `workflow`) run first
      and keep their bodies. The fan-out's per-query log level is
      `parameters.log_level`.
    - **ARA response validation** (premerge; only when the query asks or
      `ARS_VALIDATE_RESPONSES` is set, see "Relay PRs #922 / #925" above)
      is TOM's 2.0 `Response` model plus the two schema `anyOf` rules
      (deviation 1). Strictness:
      **explicit nulls are read as absent** -- `strip_nulls` removes every
      null member (not descending into free-form `value`s) before
      pre-merge processing, validated or not, so a null on an optional
      member is harmless, a null on a required member fails as a missing
      one, and nothing downstream ever carries a null (each strip is now
      reported, and the step slated for removal: deviation 21). Forbidden
      empty containers (`analyses: []`, `ids: []`, `logs: []`,
      `upstream_resource_ids: []` ...) are **not** repaired: they fail
      validation (E/422), as the 2.0 schema says. The intake adds no
      `logs` to the child's payload at all (deviation 21).
    - **Merge**: node bindings union `ids` per query node, in a stable
      order (upstream appends a set difference); the result map keys on
      `bindings.result_key`, as upstream. **KL/AT conflict policy**: upstream turned any conflicting scalar
      into `[merged, current]`; for `knowledge_level`, `agent_type` and
      every other single-valued TRAPI member (`subject`, `object`,
      `predicate`, `is_set`, `resource_id`, `resource_role`,
      `qualifier_type_id`, `qualifier_value`, the scalar Attribute members,
      `scoring_method`) that is an invalid 2.0 document, so the merge keeps
      the **first** value -- in the ARS fold, the one earlier merged
      versions already served -- except that a provided
      `knowledge_level` / `agent_type` beats `not_provided`. Free-form
      members (`Attribute.value`) and the ARS's extra result members keep
      upstream's list-of-both.
      `to_dict` omits an absent query graph / knowledge graph / auxiliary
      graphs instead of emitting `{}`; `get_msg_stats` reports the same
      keys regardless (0 when absent). A message without a knowledge graph
      or results (both optional in 2.0) merges instead of raising (upstream
      still indexes `knowledge_graph` unconditionally). Upstream merges the
      bare message dicts since PR #922, so message-level members other
      than the four components survive its merge; the port's `to_dict`
      emits only the components, and `finalize_response` rebuilds the rest.
    - **Ranker fusion** (Relay PR #897) keys a result on
      `bindings.result_key`, as upstream since PR #922; both read 2.0
      `{"ids": [...]}` bindings and 1.5 `[{"id": ...}]` lists
      (`test_ranker_fusion_parity`, `test_ranker_fusion_still_reads_trapi15_bindings`).
      The four `rrf_*` members are extra Result members, which TOM's 2.0
      models allow.
    - **Every stored ARS payload is a 2.0 Response**: each merged version
      goes through `finalize_response` (schema / biolink version stamps,
      the query's `parameters` echoed as 2.0 requires, nulls and forbidden
      empties pruned) after the fold and again after post-processing; the
      empty-completion merged message is a fresh Response built from the
      query (query graph, empty knowledge graph, `results: []`, no
      `auxiliary_graphs`, no query-only members like `workflow` /
      `submitter`) instead of the re-saved query with components emptied.
      `add_attribute` (node annotations) and the edge self-source
      (`_self_source`, removed since with the infores stamping, deviation
      21) no longer emit null / empty members; the blocklist
      drops a binding's removed ids and removes the analysis when none
      remain (upstream could leave an empty binding list), and drops an
      emptied `support_graphs` / `auxiliary_graphs`. Log entries the ARS
      writes carry RFC 3339 timestamps (upstream: `%H:%M:%S`, or
      `str(updated_at)` for the E/500 entry) and no null `code`.
    - **Score passes** skip a result without analyses (optional in 2.0)
      instead of abandoning the batch.
    - **Response cache**: `parameters.bypass_cache` opts out (no top-level
      fallback: submit rejects the 1.x spelling); `bypass_cache`,
      `log_level` and `timeout` inside `parameters` do not change the key
      (`timeout` can only lengthen the budget); `CACHE_KEY_VERSION` is `3`,
      orphaning every 1.x-era entry. A hit serves the source tree's merged
      message, whose `parameters` echo is the leader's.
    - **Tooling**: `scripts/run_query.py` builds 2.0 queries
      (`constraints.qualifiers` for MVP2); `scripts/ars_compare.py` /
      `ars_inject.py` need a 2.0 source stack, as nothing converts between
      TRAPI versions at runtime or in the tooling; the layer-4 harness
      serves the 1.5 corpus to Relay (the only consumer of the mock ARAs)
      and its merged-message diff therefore includes the 1.5-vs-2.0 shape
      differences.
19. **Node annotation runs in premerge by default** (post-parity change,
    accepted 2026-09-23; `ars_annotation_mode`). Upstream annotated the
    merged knowledge graph in every merge's post-process, under the
    parent's merge lock, so each ARA's annotation (the slowest post-process
    stage -- ~9s for ARAX's ~300 curies in a traced query) serialized every
    later merge of the query behind it. With the default `"premerge"`, the
    `ars_premerge` pool child annotates each validated `ara-` response
    before handing it to the merge, so responses annotate in parallel and
    off the lock, and the merge's post-process skips the stage. The merged
    output is the same on success: annotation is a per-node lookup, a node
    already carrying `biothings_annotations` is skipped, and the fold
    unions a node's list-valued `biothings_annotations` from two responses.
    Three differences: an annotation failure is logged on that response
    (the same "node annotation internal error" entry) and its nodes merge
    unannotated, instead of marking the merged version E/444; a curie the
    annotator does not find is asked once per response instead of again
    at every later merge; and blocklisted nodes are annotated before the
    merge's blocklist pass removes them. `"merge"` restores upstream's
    placement exactly (the parity e2e overlay pins it); `"off"` skips
    annotation entirely. Separately, `pool_prewarm` spawns the
    `ars_premerge` / `ars_merge` pool children at startup, so the first
    response a fresh worker handles no longer pays the spawn's module
    re-import (~1.2-1.5s each, in both workers).
20. **With a cold store, Redis holds only what is hot** (post-parity
    change, #252; applies only when `ARS_PAYLOAD_DIR` or
    `PAYLOAD_S3_BUCKET` is set). Upstream keeps every message's payload in
    MySQL for good. With a cold store configured the port keeps, durably,
    only the parent's query, the final merged version, and the archive
    `finish_query` writes of each ARA's response. Two things read
    differently once a tree's Redis copies have expired (`REDIS_HOT_TTL`
    after it completes); what a child serves is deviation 22 and does not
    depend on the store:
    - **a superseded merged version has no payload** (`fields.data: null`,
      as item 11): each new merged version that finishes Done drops the
      durable copy of the one it supersedes, so `merged_versions_list`
      entries other than the last resolve only while the tree is hot;
    - **a merge cannot be rebuilt from the cold store**: the premerged
      children it folded are gone.
    Without a cold store every message keeps a durable copy in Postgres,
    and its Redis copy for `REDIS_TTL`.
21. **Premerge leaves an ARA's answer as sent, and reports what is wrong
    with it** (post-parity change, #258). The de-federated ARS only
    premerges the answers of ARAs this deployment hosts, so what upstream
    patched up in every federated ARA's answer is now either unnecessary
    or a bug to fix in the ARA:
    - **no query logs in the child's payload.** Upstream's callback
      received the payload with the query's logs spliced in; the intake
      used to read them from the query's log list and splice them in the
      same way. Nothing used them there: the merge folds only each child's
      `message`, and the logs stay in the query's log list. The premerged
      copy carries none; a child, when read, is served with them
      (deviation 22).
    - **one load, one save.** Intake and premerge were two pool calls,
      each decoding and re-encoding the multi-MB response. They are one:
      the pool child loads the ARA's response once, counts its results and
      computes the score statistics, runs the premerge stages, and saves
      once, as the merge's working copy (deviation 22). The intake state machine is unchanged
      (guards, the `ara_response_complete` notification, the counts
      before the hand-off, the terminal shapes); the notification now
      follows the premerge stages instead of preceding them. A premerge
      stage failure still ends E/500 after the notification and the
      counts. A redelivery premerges again from the ARA's response, and
      every stage is idempotent.
    - **null stripping is reported, and slated for removal.** TRAPI 2.0
      forbids nulls, so a null is an ARA bug; but Shepherd's own response
      pruning is targeted, not recursive, so a deep null can survive it.
      Premerge still strips them all (deviation 18), and when it removes
      any it logs one WARNING on the ARS query naming the ARA, the child
      and the count. Once those stay quiet the step goes.
    - **the ARA's infores is no longer stamped on edge sources.** Upstream
      (`decorate_edges_with_infores`) appended a retrieval source for the
      ARA to every edge whose `sources` did not name it, and made the ARA
      the primary source of an edge with none. The port leaves sources as
      sent. An edge with no sources at all is no longer repaired, so it
      now fails validation (E/422) as the 2.0 schema says. Merged edges no
      longer gain an `aggregator_knowledge_source` for the ARA that
      returned them; goldens `decorate/*`,
      `premerged_inputs.aragorn...e3.sources` and
      `merge_pipeline_ab...e3.sources` are declared divergences. (The port
      also logged a WARNING naming such edges, `edges_missing_infores`,
      until upstream stopped running the stage at all, Relay PR #898; the
      report went with it.)
    - **phantom support graphs** were removed and reported as an ERROR
      until the 2026-11-12 re-pin. Upstream no longer removes them (Relay
      PR #898), and neither does the port: a dangling
      `biolink:support_graphs` reference is validated and merged as sent
      (the merge only unions auxiliary graphs, so nothing there depends on
      it), and nothing is reported.
    The null-strip report is logged in the pool child and folded into the
    task's query logs, so it reaches the ARS query's stored logs. Score
    normalization no longer runs (Relay PR #898); TRAPI validation and node
    annotation are unchanged.
    Tests: `tests/unit/ars/test_ars_premerge.py` (single load/save, no
    logs, redelivery, the null report on and off, reaching the query's
    logs, infores and phantom support graphs left as sent),
    `test_upstream_bugfixes.py`, `test_golden_parity.py`.
22. **An ARA child is its ARA's response** (post-parity change, #252,
    depends on #257). Upstream gave each child its own payload: the ARA's
    answer after the ARS had premerged it. Here a child's pk is the
    response id its ARA's query is dispatched with, so the child and the
    ARA's response are one entry in the data store. The ARA's pipeline
    writes it, `finish_query` seals it before handing it over, and the ARS
    never writes it.
    - **a child's payload is the ARA's answer as the ARA would deliver
      it**: its response with the query's `parameters` and logs, a TRAPI
      2.0 Response, without anything premerge does (no normalized scores,
      no node annotations; nulls and phantom support graphs are as sent).
      It reads the same from Redis while the response is hot and from
      `finish_query`'s archive afterwards.
    - **a child has no payload until it is terminal** (`fields.data: null`
      while Running): until then its entry holds a response the ARA is
      still building. Upstream showed the query it had been sent.
    - **the premerged form is the merge's working copy**, stored beside the
      child (`ars:premerged:<pk>`), saved only when the response validated,
      and deleted once the merge has attempted the child. It is never
      served. A redelivered intake always starts again from the sealed
      response.
    - **the "Internal ARS Server Error" log entry** of a child that ends
      E/500 is written to the ARS query's logs, not into the child's
      payload, which the ARS does not write. The child's status and code
      are unchanged.
    - **a child whose dispatch failed** has whatever its ARA's query got as
      far as storing (its initial, empty response, or nothing), not a copy
      of the query.

23. **The fold does less redundant work per merged version** (post-parity
    change; behavior-preserving). Upstream's merge path copied and stored
    more than it read:
    - `mergeMessages` deep-copies every input. The fold decodes both
      messages fresh just for that merge and drops them after, so it merges
      them in place (`mergeMessages(..., copy_inputs=False)`); deep-copying
      two multi-MB messages cost more than decoding them. The goldens are
      checked both ways (`test_merge_without_copying_inputs_matches_the_goldens`).
    - the bare fold was saved before post-processing and the final version
      saved over it. Nothing reads the bare copy: a post-process that raises
      fails the pool call and the version ends E/500 without the parent
      ever pointing at it. The version is now encoded and written once, and
      that one save is retried (`FINAL_SAVE_ATTEMPTS`) before it is E/422.
    - ranker fusion read each weighted ARA child's whole response, decoded,
      on every fold, to use only its results' node bindings. Premerge now
      saves those (`ranker_fusion.ranking_snapshot`) beside the premerged
      copy (`ars:ranking:<pk>`, deleted when the tree completes); the fusion
      reads them, falling back to the response, and skips a finished child
      with no results without reading anything. The rankings are the same.
    - the query's `parameters` are read once per drain, not once per fold.
    - premerge decodes the response once and skips the null-stripping walk
      when the raw bytes contain no `null` token at all; the walk still runs
      whenever they do.
    - the blocklist removal cascade is skipped when no knowledge-graph node
      is blocked and nothing is left dangling; logs and empty-aux-graph
      handling run as before.
    - a drain holds one pool child for all its folds, and the final version
      is written durable from the blob just saved instead of read back.
    - `mergeDicts` indexes a long merged `attributes` list by type id rather
      than scanning it per incoming attribute, and serializes value keys
      with orjson. One visible change: a list of hashables merged as
      `mv + list(set(cv) - set(mv))`, so the appended values came out in
      hash-seed order and could differ between runs of the same input. They
      are now appended in the current list's order (deduped), so the merge
      is deterministic. Membership is unchanged.
    - `ars_notify` enqueues no event for a parent with no subscribers, and
      reuses one HTTP client per worker.

## Deliberate divergences from upstream (upstream bugs NOT reproduced)

Everything above is parity work. This section is the opposite: places where
the port used to reproduce an upstream defect faithfully and no longer does.
Rows marked as fixed upstream are kept for the record: upstream's own fix
(mostly Relay PR #922) now behaves as the port does.
Each one is pinned by `tests/unit/ars/test_upstream_bugfixes.py`, and the
ones that change a golden are declared in the `_divergences` block of
`tests/fixtures/ars_goldens/goldens.json` (a regeneration re-records them
from upstream and will fail the suite until they are re-applied — that
failure is the prompt to re-decide each one, not a bug). Behaviour that
differs because the port speaks TRAPI 2.0 rather than to fix an upstream
bug is deviation 18.

### Crashes on ordinary input

| Upstream | Port |
|---|---|
| `decorate_edges_with_infores` read `has_primary`, only ever assigned inside its loop → `UnboundLocalError` on any non-empty `sources` with no `primary_knowledge_source`, failing the whole callback | moot: the port no longer stamps the infores at all (deviation 21); `edges_missing_infores` only reports such edges. (It used to initialize `has_primary` and add the agent as primary.) |
| `decorate_edges_with_infores` shared ONE `self_source` dict across the whole graph, so the last edge to need a role rewrote the role of every earlier edge | moot, as above (it used to build a fresh source dict per edge) |
| `normalizeScores` ranked only score-bearing results but popped one rank per RESULT → `IndexError` on any mixed response, after misassigning the ranks it did hand out | each rank goes to the result it was computed from; unscored results get no `normalized_score`. Since Relay PR #898 nothing calls it (in either); the fix is kept with the function |
| `remove_blocked` bound `nodes_to_remove` / `edges_to_remove` / `aux_graphs_to_remove` / `results_to_remove` inside conditional branches and read them unconditionally → `UnboundLocalError` on any response without `auxiliary_graphs` (an ordinary shape), without a knowledge graph, or with a null `edges` map | every accumulator bound up front **Upstream fixed this itself in Relay PR #922**; no longer a divergence. |
| `remove_blocked`'s pathfinder branch raised `UnboundLocalError` on an empty `path_bindings` | the removal loop is inside the per-path loop, so there is nothing to leave unbound **Upstream fixed this itself in Relay PR #922**; no longer a divergence. |
| `QueryGraph` / `KnowledgeGraph` / `Results` returned early on a `None` input, leaving every attribute unset → `AttributeError` from the next getter | they initialize empty |

### Silently wrong results

| Upstream | Port |
|---|---|
| `mergeDicts` `return`ed out of its `attributes` and `analyses` branches, abandoning every key it had not reached yet (e.g. an edge's `qualifiers`) | `continue`; the remaining keys merge **Upstream fixed this itself in Relay PR #922**; no longer a divergence. |
| `mergeDicts`' `node_bindings` branch hung its `else` off the `for` rather than the `if`, so only the LAST current-only binding was carried — into a local map it never wrote back — and bindings past index 0 were ignored entirely | bindings are unioned per query-graph node, merging matching ids and appending new ones (TRAPI 2.0: a union of each node's `ids`) **Upstream fixed this itself in Relay PR #922**; no longer a divergence. |
| `mergeDicts` deduped a merged attribute's value list with `list(set(...))`. A value list of OBJECTS — publications carrying metadata, say — raised `TypeError: unhashable type: 'dict'`; the generic `except` swallowed it, the `break` never ran, and because this is the else-branch of "append the whole attribute", the current agent's values were dropped from the merged message entirely | `_union_values` keys unhashable members by their sorted-key serialization, so objects dedupe like any other value. Order-preserving, so the result no longer depends on the hash seed |
| `mergeDicts` keyed a list of objects on `resource_id` / `qualifier_type_id` and dropped every object carrying neither — from **both** sides, since it replaced the merged list with the keyed map's values — so a list of objects of any other shape merged to `[]` | unkeyed objects are carried through, deduped, after the keyed ones; the keyed path is unchanged |
| `TranslatorMessage.to_dict` emitted `"results": {}` for a message with no results | `[]`, as TRAPI requires (and, in 2.0, an absent query graph / knowledge graph / auxiliary graphs is omitted rather than emitted as `{}`) |
| `remove_blocked` pruned pathfinder `path_bindings` for only the last path id (its removal loop was dedented out of the per-path loop and shadowed the dict with its own values) | every path id is pruned **Upstream fixed this itself in Relay PR #922**; no longer a divergence. |
| `remove_phantom_support_graphs` skipped the whole pass (a debug line only) when the response had no `auxiliary_graphs`, so every `biolink:support_graphs` reference in it -- all dangling -- went on into the merge; where it did remove one, it did so silently | a missing `auxiliary_graphs` is read as empty, so those references are removed too, and the function returns what it removed. Since Relay PR #898 neither upstream nor the port calls it; the fix is kept with the function |
| `remove_blocked` matched analysis-level `support_graphs` (aux graph ids) against removed EDGE ids — never a match — so support graphs that really had gone away stayed on the analysis | matched against removed aux graph ids **Upstream fixed this itself in Relay PR #922**; no longer a divergence. |
| The notification `stats` block keyed off the parent's `result_count`, which nothing ever set, and counted aux graphs from a `data` argument no caller passed — so stats were never attached, and would have read 0 if they had been | `ars_merge` carries the merge's result count up to the parent after post-processing; the aux count comes from the `params.stats` the merge already recorded |

### Stuck or unbounded state

| Upstream | Port |
|---|---|
| The `tr_ars.message.status` request header was written verbatim into the `CHAR(1)` status column. A one-character nonsense value is not terminal (so the parent never completes) and is not `'R'` (so the watchdog never scans it) — the message was stranded for good, from an unauthenticated callback | `coerce_status` clamps at every ingress (callback header, fanout response header, task payload) and `validate_letter` rejects at the db layer |
| The timeout sweep examined only messages created in the last 15 minutes, so a message that outlived the window could never be timed out again: a sweep outage longer than (window − threshold) stranded every message it missed, and their parents with them | no creation-time ceiling by default (`ars_timeout_scan_window_sec = 0`); bounded by `ars_timeout_scan_limit` rows per pass, oldest first |
| `check_parent_completion` guarded the completion branch with a read-then-act status check. It runs from the server and four workers, so two children going terminal at once double-fired every completion notification and synthesized two empty merged messages | the flip to `'D'` is an atomic conditional UPDATE (`claim_terminal_transition`); losers return without re-notifying, and the empty branch discards the merged message it had built |
| — (Shepherd-native) The merge lock's 45s TTL was shorter than a large fold, so a lapsed lock let two `ars_merge` tasks fold the same parent and the later UPDATE dropped the other ARA's merge | the lock is refreshed every 15s for as long as it is held |
| — (Shepherd-native) Ready cache entries never expired, and a live entry exempts its whole tree from the payload purge, so the cache pinned the payloads of every distinct query it had ever seen | `ars_cache_ready_max_age_sec` (7 days) retires them; expired entries stop answering immediately and the watchdog purges them |
| — (Shepherd-native) The cache key covered only the query graph and `workflow`, but the fanout forwards `parameters` verbatim to every ARA, so two submits differing only there shared an entry and one got the other's answer | `parameters` is part of the key (minus `overwrite_cache`, which steers the cache, not the query); `CACHE_KEY_VERSION` bumped to `2`. With TRAPI 2.0 (deviation 18) `bypass_cache`, `log_level` and `timeout` moved into `parameters` and are excluded from the key too; `CACHE_KEY_VERSION` `3` |

| `message_post_save` counted a Done merged version toward `merge_count` only when it had `result_count > 0`. A merge whose results the blocklist removed entirely ends Done with no count, so `merge_count` stayed one short of `orig_count` and the parent never completed (upstream pinned this in its own arithmetic; here parents are also watchdog-exempt, so it was forever) | a Done `ars-ars-agent` child always counts: every merged version folds exactly one result-bearing ARA child (`completion.evaluate_completion`) |
| — (Shepherd-native) `/submit` answered 400 when the query could not be stored or the fanout could not be queued, but left the parent row it had already inserted Running — forever, since parents are watchdog-exempt, and as a cache leader holding every identical submit WAITING on it | the parent is ended E/500 (`lifecycle.fail_parent`: ars_error notification, subscriptions cleared, pending cache entry dropped), as a fanout that dies before creating a child already did |
| — (Shepherd-native) A child the watchdog timed out (E/598) while `ars_premerge` was still processing its response was flipped back to Done and handed to the merge anyway — after its parent could already have completed without it, so a merged version landed under a finished parent, and every other terminal flip in intake overwrote the 598 the response cache reads as "do not cache" | premerge re-reads the child after its pool call and rejects a response for a child that is no longer Running, as the intake rejects one for an errored child; the intake's terminal flips are conditional on Running. Once a child has been handed to the merge it is still flipped Done unconditionally: its merged version only balances against a Done origin |
| — (Shepherd-native) A parent completes when the last change under it runs the completion check and finds the merge counts equal, and nothing looked at it again if that one event was lost (a Postgres pool timeout, a Redis error on the merge lock or index, an evicted index, a merge worker killed or scaled down mid-fold) or the counts were left unequal by a fold that was dropped or done twice: the query stayed Running forever, or until the 8-minute merge timeout | `ars_merge` retries a merge that raises, discards the version an interrupted fold left behind, never folds a child twice, records a merge only while it has the lock and the parent is still at the version it started from, and leaves an interrupted task and its child for a peer. Behind it, each watchdog sweep settles every Running parent that no ARA and no merge is working on and that has been quiet for `ars_parent_stall_sec` (30s): it wakes the merge for responses still waiting, else completes the parent; one older than `ars_timeout_parent_sec` (480s) completes with what was merged. A run completed with unequal counts is not cached (`lifecycle.settle_parent`) |

### Endpoints

| Upstream | Port |
|---|---|
| `GET /ars/api/block/<pk>` ran the blocklist cascade over an arbitrary stored message and saved the result in place — an unauthenticated destructive edit of a shared tree, which also 500s on any response without `auxiliary_graphs` | **not served**, and dropped from the `api/` index. Blocklist removal still runs where it belongs, in `ars_merge`'s post-process stage over each merged message |
| `GET /ars/api/merge/<pk>` called `utils.merge.apply_async`, which does not exist. Before dying it created a Running merge child under the parent — never a terminal status, so that parent could never complete again | **not served** |
| `GET /ars/api/post_process/<pk>` passed a dict where a `Message` was expected → 500; `/ars/api/timeoutTest` returned `None` → 500 | **not served** (neither ever did anything else) |
| `POST /ars/api/messages` looked the actor up in the Agent table and assigned the result to the actor FK → 500 | `405 Only GET is permitted!`. The collection is read-only: nothing can depend on a route that never succeeded, and unauthenticated out-of-band message creation is not a surface worth adding |
| `GET`/`POST /ars/api/agents`, `GET /ars/api/agents/<name>`, `GET`/`POST /ars/api/actors` -- the federation registry, with `POST /actors` 400-ing after creating the actor | **not served** (404). The de-federated ARS talks only to the ARAs this deployment hosts and nothing registers at runtime; `GET /ars/api/aras` (Shepherd-native) lists that roster with each ARA's `enabled` flag and live worker count |
| `POST /ars/api/messages/<pk>` -- the result callback an external ARA delivered its response to | `405 Only GET is permitted!` (so are PUT/DELETE/PATCH, which upstream answered 400). Responses arrive over the broker; see deviation 16 |
| `GET /ars/api/filters` and `GET /ars/api/filter/<pk>` — the filter path read a stored message, rewrote its results, and saved new message rows for the filtered copy | **not served**, and `shepherd_utils/ars/filters.py` is removed with them. Unused in practice, and the endpoint was a write path into stored trees dressed as a query |
| `GET`/`POST /ars/api/channels` exposed channels as a standalone resource | **not served**. Channels went with the registry (above): there is no channel matching in a de-federated fan-out |
| `GET /ars/api/messages` rendered a full envelope per message with its whole stored payload inline, so listing the last ten queries could mean serving hundreds of MB to answer "what has come through recently" | returns `[{"pk", "timestamp"}, ...]`, newest first; fetch a listed pk to get its payload. Timestamps keep the DjangoJSONEncoder spelling |
| `GET /ars/api/messages/<pk>?compress` read only Redis, so it 404'd once the Redis TTL lapsed on a message still readable through every other endpoint | falls back to the durable `ars_message.data` copy and re-warms Redis |
| `GET /ars/api/health` answered a non-GET with `Only POST is permitted!` | `Only GET is permitted!` |
| `GET /ars/api/filter/<pk>` ran `ast.literal_eval` on raw query-string values, so a malformed literal escaped as an unstyled 500 | 400 naming the filter and value |
| `GET /ars/api/latest_pk/<n>` took `n` unbounded as both a day count and a row limit, walking one response entry per day | clamped to 1..365 |
| `GET /ars/api/reports/<inforesid>` interpolated the path segment into a `LIKE` pattern unescaped | metacharacters escaped |

## Not ported (documented drops)

- Django admin, the websocket echo consumer, the HTML status/answers pages
  (`/ars/app/*`, `/ars/answer/<pk>`), and the tr_kp proxy views. The JSON
  APIs those pages consume are all served.
- `ara-explanatory` special-case remains as the callback-injection skip
  only, as upstream.
