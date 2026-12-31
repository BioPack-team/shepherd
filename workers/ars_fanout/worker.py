"""ARS fan-out worker.

Broadcasts a submitted query to every ARA the ARS is configured to use,
creating one child message per ARA and dispatching the query. Port of
NCATSTranslator/Relay @ 3e65975 signals.py message_post_save +
pubsub.py send_messages + tasks.py send_message, reduced to what a
de-federated ARS needs: the roster is the static set of Shepherd-hosted ARAs
(shepherd_utils/ars/aras.py) rather than actors matched on channels, and
there is no HTTP. Dispatch does what POSTing to /{ara}/asyncquery would have
done -- persist the query record and enqueue the ARA's worker task -- with
the callback set to the broker-handoff sentinel, so finish_query hands the
response straight to ars.premerge. The child stays R/202 exactly like an
async accept; a dispatch failure is the same E/500 shape upstream recorded
for a failed POST.
"""

import asyncio
import copy
import json
import logging
import uuid

from opentelemetry.propagate import inject

import shepherd_utils.ars.db as ars_db
import shepherd_utils.ars.lifecycle as lifecycle
import shepherd_utils.db as shepherd_db
from shepherd_utils.ars import aras
from shepherd_utils.ars.handoff import handoff_callback_url
from shepherd_utils.broker import add_task, mark_task_as_complete
from shepherd_utils.config import settings
from shepherd_utils.db import save_logs
from shepherd_utils.logger import get_worker_logger, resolve_log_level
from shepherd_utils.task_deadline import deadline_field, query_deadline
from shepherd_utils.trapi import query_log_level
from shepherd_utils.otel import setup_tracer
from shepherd_utils.shared import run_poll_loop

STREAM = "ars.fanout"
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 100
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)


async def _finalize_child(child_pk, parent_pk, updates, logger):
    """Persist a child transition; run the completion check when terminal.

    Nothing is saved under the child: its entry in the data store is its
    ARA's response, which only the ARA's pipeline writes."""
    updated = await ars_db.update_message(child_pk, **updates)
    if updated and updated["status"] in ("D", "S", "E", "U"):
        await ars_db.persist_data_copy(child_pk, logger)
        await lifecycle.check_parent_completion(parent_pk, logger)


async def dispatch(ara: aras.ARA, child_pk, parent, data, logger):
    """Enqueue the query on the ARA's worker stream.

    Persists the same query record ``POST /{ara}/asyncquery`` would have,
    with the handoff sentinel as its callback so the finished response comes
    back over the broker. The child stays R/202 like an async accept; a
    failure here is the child's E/500.
    """
    callback = handoff_callback_url(child_pk)
    data["callback"] = callback
    query_id = shepherd_db.new_id()
    # The child IS the ARA's response: one id, one entry in the data store.
    # The ARA's pipeline writes it, finish_query seals and archives it, and
    # the ARS serves it as the child's payload without ever writing it.
    response_id = str(child_pk)
    # TRAPI 2.0: the client's log level is parameters.log_level
    level_number = resolve_log_level(
        query_log_level(data), resolve_log_level(settings.log_level)
    )
    carrier = {}
    inject(carrier)
    try:
        await shepherd_db.add_query(
            query_id, response_id, data, callback, logger, target=ara.name
        )
        deadline = query_deadline(data)
        await add_task(
            ara.name,
            {
                "query_id": query_id,
                "response_id": response_id,
                "workflow": json.dumps(data.get("workflow")),
                "log_level": level_number,
                "otel": json.dumps(carrier),
                "metadata": json.dumps({}),
                **deadline_field(deadline),
            },
            logger,
            raise_on_failure=True,
        )
        logger.info(f"[{child_pk}] dispatched to {ara.name} as {query_id}")
    except Exception as e:
        logger.error(
            f"Dispatch to {ara.name} failed for pk: {child_pk}: {e}",
            exc_info=True,
        )
        await _finalize_child(
            child_pk, parent["id"], {"status": "E", "code": 500}, logger
        )


async def send_to_ara(ara: aras.ARA, parent, parent_data, logger):
    """tasks.send_message, one ARA: create the child, dispatch the query."""
    child = await ars_db.create_message(
        agent=ara.agent,
        status="Running",
        code=202,
        name=parent.get("name", ""),
        ref=parent["id"],
        params=parent.get("params"),
    )
    data = copy.deepcopy(parent_data) if parent_data else {}
    await dispatch(ara, child["id"], parent, data, logger)


async def ars_fanout(task, logger: logging.Logger):
    parent_pk = task[1]["parent_pk"]
    parent = await ars_db.get_message_row(parent_pk)
    if parent is None:
        logger.error(f"Fanout: parent {parent_pk} not found")
        return
    if parent["status"] != "R":
        # the watchdog gave up on a fanout this late (lifecycle.settle_parent)
        logger.warning(f"Fanout: {parent_pk} is already {parent['status']}; skipping")
        return
    targets = aras.enabled_aras()
    logger.info(
        f"Fanning out {parent_pk} to {len(targets)} ARA(s): "
        f"{[a.name for a in targets]}"
    )
    if not targets:
        # Nothing will ever answer, and parents are watchdog-exempt: run the
        # completion check now so the query finishes as an empty result
        # instead of sitting Running forever.
        logger.warning(f"No ARAs enabled; completing {parent_pk} empty")
        await lifecycle.check_parent_completion(parent["id"], logger)
        return
    # A redelivered fanout task (this worker died mid-fanout and the task was
    # reclaimed) must not create a second child per ARA and send the query
    # out again: fan out only to the ARAs that have no child yet.
    fanned = {child["agent"] for child in await ars_db.get_children(parent_pk)}
    missing = [ara for ara in targets if ara.agent not in fanned]
    if len(missing) < len(targets):
        logger.warning(
            f"{parent_pk} already has children for "
            f"{[a.name for a in targets if a not in missing]}; fanning out "
            f"only to {[a.name for a in missing]}"
        )
    if not missing:
        return
    parent_data = await ars_db.load_message_data(parent_pk, logger)
    await asyncio.gather(
        *(send_to_ara(ara, parent, parent_data, logger) for ara in missing)
    )


async def fail_unfanned_parent(parent_pk, logger: logging.Logger) -> None:
    """End a parent whose fanout failed before it created any children.

    Parents are exempt from the watchdog, so a parent with no children has
    nothing that will ever move it: it would stay Running forever (and, as a
    cache leader, hold identical submits WAITING on it). It goes to E/500 like
    any failed query, with the ars_error notification and the cache cleanup
    the completion path gives an errored parent. A fanout that got as far as
    creating children is left alone: those children reach a terminal status
    (the watchdog times them out if nothing else) and complete the parent.
    """
    try:
        if await ars_db.get_children(parent_pk):
            return
        if await lifecycle.fail_parent(parent_pk, logger):
            logger.error(
                f"Fanout for {parent_pk} failed with no children; parent E/500"
            )
    except Exception as e:
        logger.error(f"Could not fail parent {parent_pk} after its fanout: {e}")


async def process_task(task, parent_ctx, logger: logging.Logger, limiter):
    """Hand-rolled lifecycle: this stream is not a TRAPI workflow hop."""
    with tracer.start_as_current_span(STREAM, context=parent_ctx):
        abandoned = False
        try:
            await ars_fanout(task, logger)
        except asyncio.CancelledError:
            # The worker is going down mid-task. Leave the message pending: a
            # peer reclaims and reruns it once this consumer's heartbeat stops.
            abandoned = True
            logger.warning(f"Task {task[0]} was cancelled; leaving it for a peer")
            raise
        except Exception as e:
            logger.error(f"Task {task[0]} failed: {e}", exc_info=True)
            if task[1].get("parent_pk"):
                await fail_unfanned_parent(task[1]["parent_pk"], logger)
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
    await run_poll_loop(STREAM, GROUP, CONSUMER, TASK_LIMIT, process_task)


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
