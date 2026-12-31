"""ARS merge worker: fold each validated ARA result into the query's merged
message and post-process the new version.

Port of NCATSTranslator/Relay @ 84a66c1 utils.py merge_and_post_process
(lock + bookkeeping), merge_received (the fold), and post_process (the tail
that upstream ran in the same Celery task): one merge at a time per parent,
a fresh merge-child row per fold, parent.merged_version /
merged_versions_list / params.stats advanced, the merged_version_begun and
merged_version_available notifications, and the parent completion check.

Post-processing runs on the merged message right after the fold, in the
same process-pool child that holds it: blocklist removal, node annotation,
local confidence calculation (results ordered by confidence), weighted RRF
ranker fusion over the ARAs' own rankings (Relay PR #897;
shepherd_utils.ars.ranker_fusion), and stats over the confidences, with
upstream's exact stage-failure codes (cleanup stages and the stat calc mark
the merged child 'E'/444, and the 444 sticks; appraise_confidence and ranker
fusion failures are logged and swallowed; a failed final save is E/422). On success the 202 shell flips to
'D'/200. The external Appraiser call and the Sugeno scoring pass were
removed upstream (Relay PRs #884/#883) -- ordering components come from
appraise_confidence -- and so was the null-attribute scrub (Relay PR #885).
Node annotation runs the biothings_annotator package in-process, as
upstream (parity register R2 pins the package to a specific commit where
Relay installs it unpinned) -- here only with ``ars_annotation_mode``
"merge". The default, "premerge", annotates each response in ars_premerge
instead, so annotation stays off this worker's per-parent lock.

The pool child emits its own spans: the parent injects its span context
into a carrier that rides the pool call, and the child (which sets up its
own tracer provider, see shepherd_utils.otel.setup_pool_child_tracer)
starts ars.merge.fold and ars.postprocess under it, with the annotator's
span and its outbound httpx client spans nested beneath -- the same trace
shape the standalone post-process worker used to produce.

Work arrives through the merge-ready index (shepherd_utils.ars.db
add_ready_child): ars_premerge records each validated child there and wakes
this stream. The worker that wins the parent's lock drains the index in
arrival order, one merged version per child; a worker that loses the lock
simply acks, because the holder will fold its child too. This is the
merge_message worker's pattern, replacing upstream's semaphore-and-retry
loop (which here waited on the lock and re-enqueued itself with no backoff).

Infrastructure substitutions (behavior-preserving): the DB merge_semaphore +
Celery-retry loop becomes the lock-and-drain above (per-parent mutual
exclusion either way; the semaphore column is still maintained for envelope
parity), and the fold + post-process run in a process-pool child fetching
blobs with the sync Redis client so no payload crosses IPC. A fold failure
leaves the shell merge-child Running, exactly like upstream's swallowed
merge_received exception -- the 8-minute watchdog 598s it.
"""

import asyncio
import contextlib
import json
import logging
import time
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from opentelemetry.propagate import extract, inject

import shepherd_utils.ars.db as ars_db
import shepherd_utils.ars.lifecycle as lifecycle
from shepherd_utils.ars import aras, payload_store, ranker_fusion
from shepherd_utils.ars.annotate import annotate_nodes, run_on_annotator_loop
from shepherd_utils.ars.blocklist import load_blocklist, remove_blocked
from shepherd_utils.ars.merge import (
    TranslatorMessage,
    get_msg_stats,
    mergeMessages,
)
from shepherd_utils.ars.notify import component_counts, notify_subscribers
from shepherd_utils.ars.premerge import (
    ScoreStatCalc,
    add_log_entry,
    appraise_confidence,
    get_safe,
    log_timestamp,
)
from shepherd_utils.broker import (
    add_task,
    holds_lock,
    mark_task_as_complete,
    refresh_lock,
    remove_lock,
    try_lock,
)
from shepherd_utils.config import settings
from shepherd_utils.cpu import resolve_pool_workers
from shepherd_utils.db import (
    encode_message,
    get_message_sync,
    save_blob_sync,
    save_logs,
    save_message_sync,
)
from shepherd_utils.logger import get_worker_logger, transient_logger
from shepherd_utils.otel import setup_pool_child_tracer, setup_tracer
from shepherd_utils.process_pool import ProcessPoolManager, with_gc_paused
from shepherd_utils.shared import run_poll_loop
from shepherd_utils.trapi import finalize_response, query_parameters

STREAM = "ars.merge"
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 10
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)

_pool = None
_loop = None

# Pool-child side: the merged version this child last saved, kept between the
# folds of one drain (see ``_hold_drain_slot``) as (pk, payload dict), so the
# next fold starts from it instead of decoding the multi-MB version it just
# wrote. Only set when the caller asked to hold it, and taken (cleared) by the
# fold that uses it, which then mutates it in place.
_held_version: Optional[Tuple[str, Dict[str, Any]]] = None


# ---------------------------------------------------------------------------
# pool side: fold
# ---------------------------------------------------------------------------


def _fold(current_pk, child_pk, held=None) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """merge_received's data path: the incoming child blob's ``message``
    part is the newcomer; when a merged version already exists its
    ``message`` part is folded in via mergeMessages, otherwise the newcomer
    becomes the first merged version. Returns (merged dict, stats).

    Both messages are decoded fresh for this fold and dropped after it, so
    they are merged in place rather than deep-copied first (upstream's
    ``mergeMessages`` copies every input, which for two multi-MB messages
    costs more than decoding them). The fold mutates the incoming results;
    the post-process's ranker fusion reads the incoming child's ranking as
    premerge saved it, before any fold (``_load_ranker_results``), as
    upstream hands merge_and_post_process's message_to_merge on to
    post_process.

    ``held`` is a ``(pk, payload)`` this pool child saved last and kept; when
    it is the current merged version it is folded into directly, saving the
    decode of what is byte for byte the same payload."""
    # the child's premerged working copy, not the child's own entry (which
    # is its ARA's response, as sent)
    to_merge = get_message_sync(ars_db.premerged_key(child_pk))["message"]
    t_to_merge = TranslatorMessage(to_merge)
    if current_pk is not None:
        if held is not None and held[0] == str(current_pk):
            current = held[1]["message"]
        else:
            current = get_message_sync(str(current_pk))["message"]
        merged = mergeMessages(
            [TranslatorMessage(current), t_to_merge], "", copy_inputs=False
        )
    else:
        merged = t_to_merge
    merged_dict = merged.to_dict()
    return merged_dict, get_msg_stats(merged_dict)


def _finalize(merged_dict, parameters) -> None:
    """Make the merged payload a TRAPI 2.0 Response, in place.

    Upstream stored a bare ``{"message": ...}`` (plus logs). TRAPI 2.0 asks a
    response to name its schema / biolink versions and to repeat the query's
    ``parameters``, and forbids nulls and empty minItems containers;
    ``finalize_response`` applies all of that. Idempotent, so it runs after
    the fold and again after post-processing has added to the payload.
    """
    finalize_response(merged_dict, {"parameters": parameters} if parameters else None)


def merge_in_child(current_pk, child_pk, new_pk, parameters=None):
    """Pool-side fold only: fetch by id, merge, save once; only stats cross
    IPC. (merge_and_postprocess_in_child is what production runs; this is
    the fold on its own, kept for the golden-backed fold test.)"""
    merged_dict, stats = _fold(current_pk, child_pk)
    _finalize(merged_dict, parameters)
    save_message_sync(str(new_pk), merged_dict)
    return stats


# ---------------------------------------------------------------------------
# pool side: post-process (upstream utils.post_process)
# ---------------------------------------------------------------------------


def _post_processing_error(merged_row, data, text):
    """utils.post_processing_error's visible effect: the extra log entry
    stamped with the row's updated_at (its in-memory E/206 is always
    overwritten by the calling handler before anything is saved)."""
    updated_at = merged_row.get("updated_at")
    # RFC 3339 (TRAPI 2.0 LogEntry.timestamp); upstream wrote %H:%M:%S
    if isinstance(updated_at, datetime):
        stamp = log_timestamp(updated_at)
    elif isinstance(updated_at, str) and updated_at:
        try:
            stamp = log_timestamp(datetime.fromisoformat(updated_at))
        except ValueError:
            stamp = log_timestamp()
    else:
        stamp = log_timestamp()
    add_log_entry(data, [text, stamp, "DEBUG"])


def _load_ranker_results(child_pk) -> Optional[List[Dict[str, Any]]]:
    """A ranker child's own results, in its ARA's order. Premerge saved
    their node bindings -- all the fusion reads -- as the child's ranking
    (``ars_db.ranking_key``); without one (a child premerged before rankings
    were kept), the child's entry: its ARA's whole response as sent, hot in
    Redis while its query runs. Indirection for tests."""
    try:
        return get_safe(get_message_sync(ars_db.ranking_key(child_pk)), "results")
    except KeyError:
        pass
    return get_safe(get_message_sync(str(child_pk)), "message", "results")


def apply_ranker_fusion(
    data, agent_name, logger, incoming_message=None, rankers=None, incoming_pk=None
) -> Dict[str, Any]:
    """utils.apply_ranker_fusion (Relay PR #897): reorder the merged
    message's results by weighted RRF over the rankings of the query's
    weighted ARAs.

    The rankings are the incoming child's results (``incoming_message``,
    the ``message`` the fold just merged, or -- ``incoming_pk`` -- the
    ranking premerge saved for that child, read only when no finished child
    below already supplies it) and, overriding it, each finished
    child's own results: ``rankers`` is the query's ARA children with
    status D, oldest first (``{id, agent, inforesid}``), as upstream
    queries them. Upstream's two other skips (no parent; not an ARS merged
    message) cannot happen to a merged version here. A ranker child whose
    response can no longer be read is left out, with a warning, rather
    than failing the fusion.
    """
    config = ranker_fusion.get_config()
    if not config["enabled"]:
        return {"applied": False, "reason": "disabled"}

    weights = config["weights"]
    ranker_results_by_source = {}

    incoming_source = ranker_fusion.configured_source(None, agent_name, weights)
    if incoming_source is not None and incoming_message is not None:
        incoming_results = get_safe(incoming_message, "results")
        if incoming_results is None:
            incoming_results = get_safe(incoming_message, "message", "results")
        if incoming_results:
            ranker_results_by_source[incoming_source] = incoming_results
    elif (
        incoming_source is not None
        and incoming_pk is not None
        and str(incoming_pk) not in {str(child.get("id")) for child in rankers or []}
    ):
        # The incoming child is not (yet) among the finished ones -- its D
        # flip can land after the merge wakes -- so its ranking stands in.
        try:
            incoming_results = _load_ranker_results(incoming_pk)
        except KeyError:
            logger.warning(
                f"Ranker fusion: the ranking of {incoming_pk} ({incoming_source}) "
                "is gone; ranking without it"
            )
            incoming_results = None
        if incoming_results:
            ranker_results_by_source[incoming_source] = incoming_results

    for child in rankers or []:
        source = ranker_fusion.configured_source(
            child.get("inforesid"), child.get("agent"), weights
        )
        if source is None:
            continue
        if "result_count" in child and not child["result_count"]:
            # finished with no results: nothing to rank, nothing to load
            continue
        try:
            child_results = _load_ranker_results(child["id"])
        except KeyError:
            logger.warning(
                f"Ranker fusion: the response of {child['id']} ({source}) is "
                "gone; ranking without it"
            )
            continue
        if child_results:
            ranker_results_by_source[source] = child_results

    if not ranker_results_by_source:
        return {"applied": False, "reason": "no_configured_ranker_children"}

    return ranker_fusion.apply_weighted_rrf(
        data, ranker_results_by_source, weights, config["c_value"]
    )


async def postprocess_message(
    data,
    merged_row,
    agent_name,
    logger,
    annotate: bool = True,
    incoming_message=None,
    rankers=None,
    incoming_pk=None,
) -> Dict[str, Any]:
    """Run upstream's post_process stages over a merged message in place.

    Pure with respect to the database: the caller persists ``data`` and
    applies the returned outcome ({status, code, result_count,
    result_stat}) to the merged row. Upstream wrote each stage failure to
    the row as it happened and then overwrote it with the final state; the
    final state is the only thing a reader could observe, so it is all
    that is produced here. ``merged_row`` supplies the row's code (202 for
    a fresh shell) and updated_at (for the error log stamps). ``annotate``
    False skips node annotation (``ars_annotation_mode`` "premerge", where
    each response was annotated before it reached the merge, or "off").
    ``incoming_message``, ``rankers`` and ``incoming_pk`` feed the ranker fusion
    (``apply_ranker_fusion``).
    """
    # local code/status mirror upstream's sticky variables
    code = None
    status = None
    row_code = merged_row.get("code", 202)

    # 1. blocklist
    try:
        remove_blocked(data, load_blocklist(), str(merged_row.get("id")))
    except Exception as e:
        status = "E"
        code = 444
        logger.exception(
            f"Problem with block list removal for agent: {agent_name} pk: "
            f"{merged_row.get('id')}: {e}"
        )
        row_code = 444

    # 2. annotate (the null-attribute scrub that sat here was removed
    # upstream, Relay PR #885); skipped when annotation happens in
    # premerge or is switched off
    if annotate:
        try:
            await annotate_nodes(data, agent_name, logger)
            logger.info(
                f"node annotation successful for agent {agent_name} and pk: "
                f"{merged_row.get('id')}"
            )
        except Exception as e:
            status = "E"
            code = 444
            add_log_entry(
                data,
                [
                    f"node annotation internal error: {str(e)}",
                    log_timestamp(),
                    "DEBUG",
                ],
            )
            logger.exception(
                f"problem with node annotation for agent: {agent_name} pk: "
                f"{merged_row.get('id')}"
            )
            row_code = 444

    # 3. confidence + stats (only when there are results)
    result_count = None
    result_stat = None
    stat_calc_failed = False
    results = get_safe(data, "message", "results")
    if results is not None and len(results) > 0:
        logger.info(
            f"calculating Confidence for agent {agent_name} and pk "
            f"{merged_row.get('id')}"
        )
        try:
            appraise_confidence(results)
        except Exception:
            # upstream only logs; the pipeline keeps going
            logger.exception(
                f"confidence calculations failed mesg for agent {agent_name} "
                f"is {row_code}"
            )
        # weighted RRF over the ARAs' own rankings (Relay PR #897); its
        # order replaces the confidence order. Failures are logged and
        # swallowed, as upstream.
        try:
            rrf_summary = apply_ranker_fusion(
                data, agent_name, logger, incoming_message, rankers, incoming_pk
            )
            if rrf_summary.get("applied"):
                logger.info(
                    f"Weighted RRF ranker fusion applied for agent {agent_name} "
                    f"pk {merged_row.get('id')}: {rrf_summary}"
                )
                add_log_entry(
                    data,
                    [
                        f"Weighted RRF ranker fusion applied: {rrf_summary}",
                        log_timestamp(),
                        "DEBUG",
                    ],
                )
                results = get_safe(data, "message", "results")
            else:
                logger.info(
                    f"Weighted RRF ranker fusion skipped for agent {agent_name} "
                    f"pk {merged_row.get('id')}: {rrf_summary}"
                )
        except Exception:
            logger.exception(
                f"Weighted RRF ranker fusion failed for agent {agent_name} "
                f"pk {merged_row.get('id')}"
            )
        try:
            result_count = len(results)
            result_stat = ScoreStatCalc(results)
            logger.info(
                f"scoring stat calculation succeeded for agent {agent_name} "
                f"and pk {merged_row.get('id')}"
            )
        except Exception:
            logger.exception("Error in ScoreStatCalculation or result count")
            _post_processing_error(merged_row, data, "Error in score stat calculation")
            add_log_entry(
                data,
                ["Error in score stat calculation", log_timestamp(), "DEBUG"],
            )
            status = "E"
            code = 444
            stat_calc_failed = True

    # 4. the 202 shell flips to D/200 only when nothing failed and the final
    # save (the caller's) succeeds; a stat-calc failure returned early
    # upstream, before that flip
    if not stat_calc_failed and row_code == 202:
        code = 200
        status = "D"

    return {
        "status": status or "E",
        "code": code or row_code,
        "result_count": result_count,
        "result_stat": result_stat,
    }


class _CaptureHandler(logging.Handler):
    """Collects (level, message) pairs so a pool child can hand its stage
    logs back for the parent's query logger to record."""

    def __init__(self):
        super().__init__()
        self.lines: List[Tuple[int, str]] = []

    def emit(self, record):
        message = record.getMessage()
        if record.exc_info:
            message = f"{message}: {record.exc_info[1]!r}"
        self.lines.append((record.levelno, message))


@with_gc_paused
def merge_and_postprocess_in_child(
    current_pk,
    child_pk,
    new_pk,
    agent_name,
    row_updated_at,
    otel_carrier=None,
    parameters=None,
    annotate=True,
    rankers=None,
    hold=False,
) -> Dict[str, Any]:
    """Pool-side fold + post-process. Fetches the blobs by pk, folds,
    post-processes the dict it already holds, and saves the final version
    once. Only the stats, the outcome, and the stage log lines cross IPC.

    Upstream also saved the bare fold before post-processing. Nothing reads
    that copy: a post-process that raises fails the whole pool call, and
    the merge then ends the version E/500 without ever pointing the parent
    at it. Only a failed FINAL save (E/422, which does become the parent's
    merged_version) would fall back on it -- so that save is retried
    instead, and each fold encodes and writes its multi-MB result once
    rather than twice.

    ``otel_carrier`` is the parent's span context (W3C traceparent); the
    fold and post-process spans start under it so the child's work shows up
    in the query's trace. ``parameters`` is the submitted query's TRAPI 2.0
    ``parameters``, which every saved version echoes (``_finalize``).
    ``annotate`` and ``rankers`` are postprocess_message's.

    ``hold`` keeps the saved version in this child for the drain's next
    fold (``_held_version``). With a cold store configured, the version is
    also written there, from the bytes just encoded, and its size returned
    as ``durable_size``: the worker then only records it, instead of
    reading the whole version back out of Redis to copy it
    (``ars_db.persist_data_copy``).
    """
    global _held_version
    setup_pool_child_tracer(STREAM)
    parent_ctx = extract(otel_carrier) if otel_carrier else None
    # taken whatever happens: the fold mutates it
    held, _held_version = _held_version, None

    with tracer.start_as_current_span("ars.merge.fold", context=parent_ctx) as span:
        span.set_attribute("agent", agent_name)
        span.set_attribute("merge.child_pk", str(child_pk))
        span.set_attribute("merge.new_pk", str(new_pk))
        span.set_attribute("merge.first", current_pk is None)
        merged_dict, stats = _fold(current_pk, child_pk, held)
        span.set_attribute("merge.reused_held_version", held is not None)
        del held
        for key in ("results", "knowledge_graph_nodes", "knowledge_graph_edges"):
            if key in stats:
                span.set_attribute(f"merge.{key}", stats[key])

    capture = _CaptureHandler()
    # Unregistered, so this long-lived pool child doesn't keep one per merge.
    child_logger = transient_logger(
        f"shepherd.ars.merge.child.{new_pk}", logging.getLogger("shepherd")
    )
    child_logger.setLevel(logging.DEBUG)
    child_logger.propagate = False
    child_logger.addHandler(capture)
    try:
        merged_row = {"id": str(new_pk), "code": 202, "updated_at": row_updated_at}
        with tracer.start_as_current_span(
            "ars.postprocess", context=parent_ctx
        ) as span:
            span.set_attribute("agent", agent_name)
            span.set_attribute("merged.pk", str(new_pk))
            # This runs in a spawned pool child (or, in tests, a worker
            # thread), where no loop is running: the post-process runs on
            # the process's long-lived annotator loop, as upstream's
            # annotator call does since Relay PR #924 (a fresh loop per call
            # strands the annotator's cached HTTP clients on a closed one).
            # The loop's tasks inherit this span as their current context.
            outcome = run_on_annotator_loop(
                postprocess_message(
                    merged_dict,
                    merged_row,
                    agent_name,
                    child_logger,
                    annotate,
                    None,
                    rankers,
                    child_pk,
                )
            )
            _finalize(merged_dict, parameters)
            blob = None
            try:
                blob = _save_final(str(new_pk), merged_dict)
            except Exception:
                # upstream's DatabaseError on the final save -> E/422
                child_logger.exception("Final save failed")
                outcome["status"] = "E"
                outcome["code"] = 422
            if blob is not None:
                outcome["counts"] = component_counts(merged_dict)
                outcome["durable_size"] = _write_durable(new_pk, blob, child_logger)
                if hold:
                    _held_version = (str(new_pk), merged_dict)
            span.set_attribute("postprocess.status", outcome["status"])
            span.set_attribute("postprocess.code", outcome["code"])
            if outcome.get("result_count") is not None:
                span.set_attribute("postprocess.result_count", outcome["result_count"])
    finally:
        child_logger.removeHandler(capture)
    outcome["stats"] = stats
    outcome["logs"] = capture.lines
    return outcome


FINAL_SAVE_ATTEMPTS = 3


def _save_final(new_pk, merged_dict) -> bytes:
    """Save a merged version, retrying through transient Redis trouble: it
    is the only copy (see merge_and_postprocess_in_child). Encoded once;
    returns the stored bytes."""
    blob = encode_message(merged_dict)
    for attempt in range(FINAL_SAVE_ATTEMPTS):
        try:
            save_blob_sync(new_pk, blob)
            return blob
        except Exception:
            if attempt == FINAL_SAVE_ATTEMPTS - 1:
                raise
            time.sleep(0.5 * (attempt + 1))


def _write_durable(new_pk, blob, logger) -> Optional[int]:
    """Write a merged version's durable copy to the cold store from the
    bytes the pool child already holds; its size, or None when there is no
    cold store or the write failed (the worker then copies it from Redis,
    as before)."""
    if not ars_db.lean():
        return None
    try:
        return payload_store.write(str(new_pk), blob)
    except Exception as e:
        logger.warning(f"Durable copy of {new_pk} not written in the pool: {e}")
        return None


def _release_held_version() -> None:
    """Drop the version a pool child is holding: its drain is over."""
    global _held_version
    _held_version = None


def _warm_pool_child():
    """Pool prewarm hook: the spawn already imported this module; set up the
    child's tracer too, so a real merge pays for neither."""
    setup_pool_child_tracer(STREAM)


async def _run_merge_in_pool(
    current_pk,
    child_pk,
    new_pk,
    agent_name,
    row_updated_at,
    otel_carrier,
    logger,
    parameters=None,
    rankers=None,
    slot=None,
) -> Dict[str, Any]:
    """Indirection for tests; production runs the fold + post-process in
    the pool. The merge annotates only in ``ars_annotation_mode`` "merge"
    (upstream's placement); "premerge" annotated each response already.
    ``slot`` is the pool slot the drain holds (``_hold_drain_slot``): the
    call runs there and keeps its result for the drain's next fold."""
    annotate = settings.ars_annotation_mode == "merge"
    args = (
        current_pk,
        child_pk,
        new_pk,
        agent_name,
        row_updated_at,
        otel_carrier,
        parameters,
        annotate,
        rankers,
    )
    if slot is not None and _loop is not None:
        return await slot.run(_loop, merge_and_postprocess_in_child, *args, True)
    if _pool is not None and _loop is not None:
        return await _pool.run(_loop, merge_and_postprocess_in_child, *args)
    return await asyncio.to_thread(merge_and_postprocess_in_child, *args)


@contextlib.asynccontextmanager
async def _hold_drain_slot(logger: logging.Logger):
    """Hold one pool slot for a whole drain, so every fold of it runs in the
    same child, and that child keeps each version it saves for the next
    fold (``_held_version``): a drain of k children decodes the merged
    version once instead of k times. Yields the slot, or None without a
    pool (tests). The child lets go of the version when the drain ends.

    ars.merge runs at most as many tasks as the pool has slots, so holding
    one for a drain takes nothing from another parent's merge."""
    if _pool is None or _loop is None:
        yield None
        return
    async with _pool.slot() as slot:
        try:
            yield slot
        finally:
            try:
                await slot.run(_loop, _release_held_version)
            except Exception as e:
                logger.debug(f"Could not release the held merged version: {e}")


# ---------------------------------------------------------------------------
# worker side: lock, drain, bookkeeping
# ---------------------------------------------------------------------------


# ``try_lock`` takes a 45s lease. A fold of two multi-MB messages routinely
# runs longer than that, and a lapsed lock lets a second ars_merge task start
# folding the same parent. Keep the lock alive for as long as we actually hold
# it. Should it be lost all the same, ``merge_one`` records nothing: both folds
# started from the same ``merged_version``, so recording both would drop one's
# ARA or count one response twice.
LOCK_TTL_MS = 45_000
LOCK_REFRESH_SEC = 15.0


async def _keep_lock_alive(
    key: str,
    logger: logging.Logger,
    lost: Optional[asyncio.Event] = None,
    owner: str = CONSUMER,
):
    """Refresh our own lock every LOCK_REFRESH_SEC until cancelled.

    If a refresh finds the lock gone (it lapsed, and someone else may hold it
    now), ``lost`` is set so the drain stops before folding another child:
    folding on without the lock is what lets two workers both write a new
    merged version of the same parent.
    """
    while True:
        await asyncio.sleep(LOCK_REFRESH_SEC)
        try:
            if not await refresh_lock(key, owner, LOCK_TTL_MS, logger):
                logger.warning(f"Lost the merge lock {key} before finishing")
                if lost is not None:
                    lost.set()
                return
        except Exception as e:  # never let the keep-alive kill the merge
            logger.debug(f"Lock refresh for {key} failed: {e}")


def _replay_child_logs(lines, logger: logging.Logger) -> None:
    for level, message in lines or []:
        logger.log(level, message)


async def _query_parameters(parent_pk, logger: logging.Logger) -> Dict[str, Any]:
    """The submitted query's TRAPI 2.0 ``parameters`` (the parent's data is
    the query), for the merged versions to echo. ``{}`` if it can't be read:
    a missing echo is not worth failing a merge over."""
    try:
        query = await ars_db.load_message_data(parent_pk, logger)
    except Exception as e:
        logger.warning(f"Merge: could not read the query of {parent_pk}: {e}")
        return {}
    return dict(query_parameters(query if isinstance(query, dict) else None))


async def _ranker_children(parent_pk, logger: logging.Logger) -> List[Dict[str, Any]]:
    """The parent's finished ARA children, oldest first, for the ranker
    fusion: upstream's ``filter(ref_id=parent, status="D")`` excluding the
    ARS's own merged versions. ``[]`` if they can't be read: the fusion
    then ranks by the incoming child alone."""
    try:
        children = await ars_db.get_children(parent_pk)
    except Exception as e:
        logger.warning(f"Merge: could not list the children of {parent_pk}: {e}")
        return []
    return [
        {
            "id": str(child["id"]),
            "agent": child.get("agent"),
            "inforesid": child.get("inforesid"),
            "result_count": child.get("result_count"),
        }
        for child in children
        if child.get("status") == "D" and child.get("agent") != aras.MERGE_AGENT
    ]


async def _value(value):
    return value


def _merged_version_for(parent, agent_name) -> Optional[str]:
    """The merged version that already folds ``agent_name``'s response, if any
    (``merged_versions_list`` names each version's agent; one child per ARA)."""
    for entry in parent.get("merged_versions_list") or []:
        if len(entry) > 1 and entry[1] == agent_name:
            return str(entry[0])
    return None


async def _finish_recorded_merge(
    parent, merged_pk, agent_name, logger: logging.Logger
) -> None:
    """Complete the bookkeeping of a fold that already happened.

    The parent points at a merged version as soon as it is folded, before the
    version itself goes terminal. A worker that died (or lost Postgres) in
    between, or a child that is handed over twice, brings the child back here;
    folding it again would leave the parent with more merged versions than
    responses, and its completion counts would never agree."""
    logger.warning(
        f"{agent_name} is already merged into {parent['id']} as {merged_pk}; "
        "not folding it again"
    )
    results = ((parent.get("params") or {}).get("stats") or {}).get("results")
    updated = await ars_db.update_message(
        merged_pk, only_if_status="R", status="D", code=200, result_count=results
    )
    if updated is not None:
        await ars_db.persist_data_copy(merged_pk, logger)
        await ars_db.update_message(parent["id"], result_count=results)
    await lifecycle.check_parent_completion(parent["id"], logger)


class MergeSuperseded(Exception):
    """A fold that must not be recorded: another worker has the parent's merge
    lock by now, or has already recorded a merge this fold does not include."""


async def _lock_is_ours(parent_pk, owner, logger: logging.Logger) -> bool:
    """Whether the drain named ``owner`` still has the parent's merge lock.

    A Redis that cannot say is taken for a yes, rather than throw away a fold
    over a blip: the parent's row is only updated if no other merge was
    recorded in the meantime (``only_if_merged_version``)."""
    if owner is None:
        return True
    try:
        return await holds_lock(ars_db.merge_lock_key(parent_pk), owner)
    except Exception as e:
        logger.warning(f"Could not check the merge lock of {parent_pk}: {e}")
        return True


async def merge_one(
    parent_pk,
    child_pk,
    logger: logging.Logger,
    parameters=None,
    slot=None,
    owner=None,
) -> None:
    """Fold one validated child into the parent's merged message and
    post-process the new version: merge_and_post_process for one result.
    ``parameters`` is the query's (``_query_parameters``), read here when
    the caller has not already. ``slot`` is the pool slot the drain holds
    (``_hold_drain_slot``), ``owner`` the name it holds the lock under.
    Raises ``MergeSuperseded``, with nothing recorded, if another worker got
    to this parent during the fold.

    Everything here runs under the parent's merge lock, so reads that do
    not depend on one another are issued together."""
    parent, child = await asyncio.gather(
        ars_db.get_message_row(parent_pk), ars_db.get_message_row(child_pk)
    )
    if parent is None:
        logger.error(f"Merge: parent {parent_pk} does not exist; skipping")
        return
    if child is None:
        logger.error(f"Merge: child {child_pk} does not exist; skipping")
        return
    agent_name = str(child.get("agent"))
    recorded_pk = _merged_version_for(parent, agent_name)
    if recorded_pk is not None:
        await _finish_recorded_merge(parent, recorded_pk, agent_name, logger)
        return

    await ars_db.update_message(parent_pk, merge_semaphore=True)
    merged_shell, rankers, parameters = await asyncio.gather(
        ars_db.create_message(
            agent=aras.MERGE_AGENT, status="Running", code=202, ref=parent_pk
        ),
        _ranker_children(parent_pk, logger),
        (
            _query_parameters(parent_pk, logger)
            if parameters is None
            else _value(parameters)
        ),
    )
    new_pk = merged_shell["id"]
    current_pk = parent.get("merged_version")
    logger.info(f"Beginning merge for agent {agent_name} with current_pk: {current_pk}")
    updated_at = merged_shell.get("updated_at")
    # the pool child continues this trace: its fold / post-process spans
    # (and the annotator's httpx calls) nest under the current task span
    carrier: Dict[str, str] = {}
    inject(carrier)
    try:
        outcome = await _run_merge_in_pool(
            str(current_pk) if current_pk else None,
            str(child_pk),
            str(new_pk),
            agent_name,
            updated_at.isoformat() if isinstance(updated_at, datetime) else None,
            carrier,
            logger,
            parameters,
            rankers,
            slot,
        )
    except Exception as e:
        # Upstream's merge_received swallows this and returns {}, leaving the
        # shell merge child Running for the watchdog: every such query then
        # took at least the 8-minute merge timeout to complete. End the shell
        # now (E/500) and run the completion check the watchdog would have.
        if not await _lock_is_ours(parent_pk, owner, logger):
            # whoever has the lock folds this child; ours is not its failure
            await lifecycle.discard_merged_version(new_pk, logger)
            raise MergeSuperseded("its lock was lost") from e
        logger.error(f"problem with merging for {agent_name}: {e}", exc_info=True)
        await ars_db.update_message(parent_pk, merge_semaphore=False)
        await ars_db.update_message(new_pk, status="E", code=500)
        await ars_db.persist_data_copy(new_pk, logger)
        await lifecycle.check_parent_completion(parent_pk, logger)
        return
    _replay_child_logs(outcome.get("logs"), logger)
    stats = outcome.get("stats") or {}
    if not await _lock_is_ours(parent_pk, owner, logger):
        await lifecycle.discard_merged_version(new_pk, logger)
        raise MergeSuperseded("its lock was lost")

    # merge_and_post_process's bookkeeping on the parent
    params = parent.get("params") or {}
    params["stats"] = stats
    mvl = parent.get("merged_versions_list")
    pk_infores_merge = [str(new_pk), agent_name]
    if mvl is None:
        mvl = [pk_infores_merge]
    else:
        mvl = list(mvl) + [pk_infores_merge]
    updated_parent = await ars_db.update_message(
        parent_pk,
        only_if_merged_version=current_pk,
        merged_version=str(new_pk),
        merged_versions_list=mvl,
        params=params,
        merge_semaphore=False,
    )
    if updated_parent is None:
        await lifecycle.discard_merged_version(new_pk, logger)
        raise MergeSuperseded("another merge was recorded during the fold")
    await notify_subscribers(
        updated_parent,
        {
            "event_type": "merged_version_begun",
            "complete": False,
            "merged_versions_list": mvl if mvl is not None else [],
        },
        logger,
    )

    # post_process's final state on the merged child
    final_updates: Dict[str, Any] = {
        "status": outcome.get("status") or "E",
        "code": outcome.get("code") or 202,
    }
    result_count = outcome.get("result_count")
    if result_count is not None:
        final_updates["result_count"] = result_count
    if outcome.get("result_stat") is not None:
        final_updates["result_stat"] = outcome["result_stat"]
    if outcome.get("counts") is not None:
        # before the version goes terminal: whoever sees that may complete the
        # parent at once
        await ars_db.save_merged_counts(new_pk, outcome["counts"], logger)
    await ars_db.update_message(new_pk, skip_coercion=False, **final_updates)
    durable_size = outcome.get("durable_size")
    if durable_size is None or not await ars_db.record_durable_copy(
        new_pk, durable_size, logger
    ):
        # no copy written in the pool (no cold store, or its write failed):
        # copy the version from Redis
        await ars_db.persist_data_copy(new_pk, logger)
    if ars_db.lean() and current_pk is not None and final_updates["status"] == "D":
        # Only the newest merged version is kept in the cold store. The one
        # this fold superseded stays in Redis for as long as the tree is
        # hot, for a client reading it from merged_versions_list. A version
        # that did not finish cleanly supersedes nothing.
        await ars_db.drop_durable_copy(current_pk, logger)

    if result_count is not None:
        # Carry the merge's result count up to the parent. Nothing used to
        # set it, which left every stats-bearing notification unsent (the
        # stats block in build_notification keys off the parent's
        # result_count) and the parent's own envelope reporting null results
        # for a query that had them.
        # the row it returns is as fresh as a re-read
        parent = await ars_db.update_message(parent_pk, result_count=result_count)
    else:
        parent = await ars_db.get_message_row(parent_pk)
    if parent is not None:
        await notify_subscribers(
            parent,
            {
                "event_type": "merged_version_available",
                "complete": False,
                "merged_version": str(new_pk),
                "merged_versions_list": (
                    parent.get("merged_versions_list")
                    if parent.get("merged_versions_list") is not None
                    else []
                ),
                "stats": stats,
            },
            logger,
        )
    logger.info(f"merged and post-processed {new_pk} for agent {agent_name}")
    await lifecycle.check_parent_completion(parent_pk, logger)


# How often one child's merge is attempted when it raises, and the pause before
# the second attempt (doubled for each one after). What raises out of
# ``merge_one`` is Postgres or Redis trouble around the fold -- a pool timeout
# under load, typically -- not the fold itself, whose failure merge_one records.
MERGE_ATTEMPTS = 3
MERGE_RETRY_SEC = 0.5


async def _merge_child(
    parent_pk, child_pk, logger, lost, slot, parameters, owner=None
) -> bool:
    """``merge_one``, retried. True once merged; False when every attempt
    failed or the lock was lost (``lost`` tells which)."""
    for attempt in range(1, MERGE_ATTEMPTS + 1):
        try:
            with tracer.start_as_current_span("ars.merge.one") as span:
                span.set_attribute("merge.parent_pk", str(parent_pk))
                span.set_attribute("merge.child_pk", str(child_pk))
                span.set_attribute("merge.attempt", attempt)
                if attempt > 1:
                    # what the failed attempt left behind
                    await lifecycle.discard_orphaned_versions(parent_pk, logger)
                await merge_one(parent_pk, child_pk, logger, parameters, slot, owner)
            return True
        except MergeSuperseded as e:
            logger.warning(
                f"Discarded a merge of {child_pk} into {parent_pk}: {e} "
                f"(attempt {attempt}/{MERGE_ATTEMPTS})"
            )
        except Exception as e:
            logger.error(
                f"Merge of {child_pk} into {parent_pk} failed "
                f"(attempt {attempt}/{MERGE_ATTEMPTS}): {e}",
                exc_info=True,
            )
        if attempt < MERGE_ATTEMPTS:
            await asyncio.sleep(MERGE_RETRY_SEC * 2 ** (attempt - 1))
        if not await _lock_is_ours(parent_pk, owner, logger):
            lost.set()
        if lost.is_set():
            break
    return False


async def _drain(parent_pk, logger, lost, slot, stats, owner=None) -> None:
    """Drain the parent to empty, one merged version per child, oldest
    first. Re-reading the index each pass sweeps up children that validated
    while we were folding. Stops early if the lock is lost: whoever holds it
    now drains the rest. Counts the folds in ``stats["folded"]``.

    A child leaves the index only once its merge was attempted to the end. One
    whose merge is cut short -- this worker is shutting down, or its lock is
    gone -- stays there for whoever drains the parent next."""
    try:
        await lifecycle.discard_orphaned_versions(parent_pk, logger)
    except Exception as e:
        logger.warning(f"Could not check {parent_pk} for orphaned merges: {e}")
    # the query, and so its parameters, is the same for every fold
    parameters = None
    while not lost.is_set():
        ready = await ars_db.get_ready_children(parent_pk, logger)
        if not ready:
            break
        for child_pk in ready:
            if lost.is_set():
                logger.warning(f"Stopping the merge of {parent_pk}: its lock was lost")
                break
            if parameters is None:
                parameters = await _query_parameters(parent_pk, logger)
            if await _merge_child(
                parent_pk, child_pk, logger, lost, slot, parameters, owner
            ):
                stats["folded"] += 1
            elif lost.is_set():
                break
            # a child the merge cannot take must not wedge the drain
            await ars_db.clear_ready_child(parent_pk, child_pk, logger)
            # and its premerged working copy has no reader left
            await ars_db.discard_premerged(child_pk, logger)


async def ars_merge(task, logger: logging.Logger):
    parent_pk = task[1]["parent_pk"]
    key = ars_db.merge_lock_key(parent_pk)
    # The lock names this drain, not just this process: were it to lapse and a
    # second task here take it, a shared name would let both believe they hold
    # it, and the first to finish release the other's.
    owner = f"{CONSUMER}:{uuid.uuid4().hex[:8]}"
    # Non-blocking: the worker that holds the lock drains the whole parent,
    # so a loser has nothing useful to add -- its child is in the ready index
    # and the holder will fold it.
    if not await try_lock(key, owner, logger, ttl_sec=LOCK_TTL_MS // 1000):
        logger.debug(f"Merge lock busy for {parent_pk}; the holder will drain it")
        return

    lost = asyncio.Event()
    keepalive = asyncio.create_task(_keep_lock_alive(key, logger, lost, owner))
    stats = {"folded": 0}
    try:
        async with _hold_drain_slot(logger) as slot:
            await _drain(parent_pk, logger, lost, slot, stats, owner)
    finally:
        keepalive.cancel()
        try:
            await keepalive
        except asyncio.CancelledError:
            pass
        await remove_lock(key, owner, logger)

    logger.info(f"Merged {stats['folded']} result(s) into {parent_pk}")
    # Close the race where a child landed in the index after our final read
    # but before the lock was released: its own wake task found the lock held
    # and acked. Now that the lock is free, kick exactly one wake if anything
    # remains so the late arrival still gets merged.
    leftover = await ars_db.get_ready_children(parent_pk, logger)
    if leftover:
        logger.debug(
            f"{len(leftover)} child(ren) of {parent_pk} arrived post-drain; "
            "kicking one wake task"
        )
        await add_task(
            STREAM,
            {k: v for k, v in task[1].items() if k != "_started_at"},
            logger,
        )


async def process_task(task, parent_ctx, logger: logging.Logger, limiter):
    with tracer.start_as_current_span(STREAM, context=parent_ctx):
        abandoned = False
        try:
            await ars_merge(task, logger)
        except asyncio.CancelledError:
            # The worker is going down mid-task. Leave the message pending: a
            # peer reclaims and reruns it once this consumer's heartbeat stops.
            abandoned = True
            logger.warning(f"Task {task[0]} was cancelled; leaving it for a peer")
            raise
        except Exception as e:
            logger.error(f"Task {task[0]} failed: {e}", exc_info=True)
        finally:
            try:
                if not abandoned:
                    await mark_task_as_complete(
                        STREAM,
                        GROUP,
                        task[0],
                        logger,
                        started_at=task[1].get("_started_at", ""),
                    )
            except Exception as e:
                logger.error(f"Task {task[0]}: failed to ack: {e}")
            await save_logs(task[1].get("parent_pk", "ars"), logger)
            limiter.release()


async def poll_for_tasks():
    global _pool, _loop
    _loop = asyncio.get_running_loop()
    max_workers = resolve_pool_workers(TASK_LIMIT, LOGGER)
    LOGGER.info(f"{STREAM}: process pool sized to {max_workers} worker(s).")
    # One pool call folds AND post-processes (annotation included), so it
    # gets the watchdog's merge budget rather than the generic pool timeout:
    # a merged version still Running past ars_timeout_merge_sec is 598'd
    # anyway, and a shorter cutoff would kill legitimate long annotations.
    _pool = ProcessPoolManager(
        max_workers,
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name="ars_merge process pool",
        task_timeout=max(
            settings.pool_task_timeout_sec, settings.ars_timeout_merge_sec
        ),
        warmup=_warm_pool_child if settings.pool_prewarm else None,
    )
    await run_poll_loop(
        STREAM, GROUP, CONSUMER, max_workers, process_task, on_stop=_pool.shutdown
    )


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
