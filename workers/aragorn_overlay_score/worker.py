"""aragorn.overlay_score: the omnicorp overlay and the scorer in one task.

The default ARAGORN and BTE workflows run ``aragorn.omnicorp`` and then
``aragorn.score``. As two workers that is two broker hops, and the response
is loaded (decompress + parse) and saved (prune + serialize + compress) twice:
by omnicorp's benchmark the load and save alone are ~1.1 s of a ~2.6 s overlay
on a 5,000-result answer. Here one pool child loads the response once, runs
the overlay and then the scorer on the same decoded message, and saves once.

It is an experiment in fusing stages (benchmarks/split_vs_fused): the two
operations are unchanged and imported from their own workers, so this worker
is only the orchestration. Entry workers route to it when
``ARAGORN_FUSE_OVERLAY_SCORE`` is on (``shepherd_utils.workflows``); off, the
split workers run as before.

The scorer is ``ARAGORN_SCORER`` as in ``aragorn.score``: ``python`` scores
the decoded message in place; ``rust`` encodes the overlaid message once and
hands the blob to the Rust scorer (which never decodes it in Python), falling
back to the Python Ranker for a message it can't score. ``shadow`` is a
comparison mode of the split worker and is run here as ``python``.
"""

import asyncio
import gc
import logging
import uuid

from shepherd_utils.config import settings
from shepherd_utils.cpu import resolve_pool_workers
from shepherd_utils.data_download import ensure_omnicorp_lmdb
from shepherd_utils.db import (
    encode_message,
    get_message_sync,
    save_blob_sync,
    save_response_sync,
)
from shepherd_utils.logger import (
    get_worker_logger,
    ingest_query_logs,
    pool_task_logger,
)
from shepherd_utils.otel import setup_tracer
from shepherd_utils.process_pool import ProcessPoolManager, prewarm
from shepherd_utils.shared import run_task_lifecycle, run_poll_loop
from shepherd_utils.trapi import prepare_stored_response
from shepherd_utils.workflows import FUSED_OVERLAY_SCORE

from workers.aragorn_omnicorp import worker as omnicorp
from workers.aragorn_score import worker as score

# Queue name
STREAM = FUSED_OVERLAY_SCORE
# Consumer group, most likely you don't need to change this.
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 10
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)

STEP = "The literature co-occurrence overlay and scoring (omnicorp + score)"


def _score(
    response: dict, response_id: str, logger: logging.Logger, gc_was_enabled: bool
) -> None:
    """Score ``response`` and save it.

    Called with the cyclic GC off. The Rust scorer's input is encoded with it
    still off, as aragorn.omnicorp's save is in the split pair: the Rust
    scorer then never touches a Python object, so the GC is irrelevant to it.
    The Python Ranker runs with the GC as aragorn.score has it (on).
    """
    if score.scorer_mode() == "rust":
        stored = prepare_stored_response(response)
        blob = encode_message(stored)
        if score.score_with_rust(response_id, blob, logger):
            return
        response = stored
    if gc_was_enabled:
        gc.enable()
    ranked = score.rank_message(response, logger)
    if ranked is None:
        logger.info("No results to score. Saving unscored.")
    else:
        logger.info("Score complete. Saving.")
    save_response_sync(response_id, response)


def aragorn_overlay_score(
    response_id: str, log_level: int = logging.INFO
) -> list[dict]:
    """Process-pool entrypoint: load once, overlay, score, save once.

    As in the split workers only ``response_id`` crosses the pool boundary,
    and the child returns its log records for the parent to fold into the
    query's logs. The overlay is idempotent (a redelivered task finds it
    applied and skips it) and scoring recomputes the same scores, so a
    reclaimed task is safe to run again.
    """
    with pool_task_logger(STREAM, log_level) as (logger, query_log_handler):
        # The cyclic GC is as in the split workers: off for the load, the
        # overlay and (with the Rust scorer) the encode (aragorn.omnicorp
        # turns it off; the decoded message is millions of acyclic containers
        # every collection pass would rescan), and on for the Python Ranker
        # and its save (aragorn.score leaves it on). So the only difference
        # from the split pair is what happens between the two operations.
        gc_was_enabled = gc.isenabled()
        gc.disable()
        try:
            omnicorp._wait_for_release()
            message = get_message_sync(response_id)

            workflow = message.pop("workflow", None)
            response = omnicorp.omnicorp_overlay(message, logger, response_id)
            if workflow is not None:
                response["workflow"] = workflow

            _score(response, response_id, logger, gc_was_enabled)

            held = [response]
            del message, response
            omnicorp._release_in_background(held)
        finally:
            if gc_was_enabled:
                gc.enable()
        return query_log_handler.drain()


async def process_task(
    task, parent_ctx, logger: logging.Logger, limiter, loop, pool: ProcessPoolManager
):
    """Process a given task and ACK in redis (see the split workers'
    ``process_task``: the same dispatch, one entrypoint)."""

    async def _run(task, logger):
        response_id = task[1]["response_id"]
        entries = await pool.run_within_budget(
            loop,
            task[1],
            STEP,
            aragorn_overlay_score,
            response_id,
            logger.getEffectiveLevel(),
        )
        ingest_query_logs(logger, entries)

    await run_task_lifecycle(STREAM, GROUP, task, parent_ctx, logger, limiter, _run)


async def poll_for_tasks():
    """On initialization, poll indefinitely for available tasks."""
    ensure_omnicorp_lmdb(LOGGER)
    omnicorp.warm_shared_counts()

    loop = asyncio.get_running_loop()
    # One pool for both operations, sized by the pod's CPU allocation (see
    # aragorn_omnicorp.poll_for_tasks): any free child takes any query, so
    # neither operation's share of the CPUs is fixed in advance.
    max_workers = resolve_pool_workers(TASK_LIMIT, LOGGER)
    LOGGER.info(f"{STREAM}: process pool sized to {max_workers} worker(s).")
    mode = score.scorer_mode()
    LOGGER.info(
        f"{STREAM}: scoring with the "
        f"{'python' if mode == 'shadow' else mode} scorer; set by ARAGORN_SCORER."
    )
    pool = ProcessPoolManager(
        max_workers,
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name=f"{STREAM} process pool",
        task_timeout=settings.pool_task_timeout_sec,
        warmup=prewarm(),
    )
    await run_poll_loop(
        STREAM,
        GROUP,
        CONSUMER,
        max_workers,
        lambda *task_args: process_task(*task_args, loop, pool),
        on_stop=pool.shutdown,
    )


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
