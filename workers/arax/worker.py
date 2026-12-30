"""ARAX entry module.

Sends each query to the worker that answers it: a TRAPI pathfinder query
(``query_graph.paths``) to ``arax.pathfinder`` (DEC-7), anything else to
``arax.lookup``, which runs ARAX itself. It only reads the query and hands it
on, so queries that take minutes in one of those never hold up the other's.
"""

import asyncio
import json
import logging
import uuid

from opentelemetry.trace import get_current_span

from shepherd_utils.db import get_message
from shepherd_utils.logger import get_worker_logger
from shepherd_utils.otel import setup_tracer
from shepherd_utils.shared import run_poll_loop, run_task_lifecycle

# Queue name
STREAM = "arax"
# Consumer group, most likely you don't need to change this.
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 100
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)


def is_pathfinder_query(message):
    try:
        # this can still fail if the input looks like e.g.:
        #  "query_graph": None
        qedges = message.get("message", {}).get("query_graph", {}).get("edges", {})
    except:
        qedges = {}
    try:
        # this can still fail if the input looks like e.g.:
        #  "query_graph": None
        qpaths = message.get("message", {}).get("query_graph", {}).get("paths", {})
    except:
        qpaths = {}
    if len(qpaths) > 1:
        raise Exception("Only a single path is supported", 400)
    if (len(qpaths) > 0) and (len(qedges) > 0):
        raise Exception("Mixed mode pathfinder queries are not supported", 400)
    return len(qpaths) == 1


async def arax(task, logger: logging.Logger):
    """Pick the worker that answers the query."""
    message = await get_message(task[1]["query_id"], logger)
    worker = "arax.pathfinder" if is_pathfinder_query(message) else "arax.lookup"
    get_current_span().set_attribute("arax.routed_to", worker)
    task[1]["workflow"] = json.dumps([{"id": worker}])


async def process_task(task, parent_ctx, logger, limiter):
    """Process a given task and ACK in redis."""
    await run_task_lifecycle(STREAM, GROUP, task, parent_ctx, logger, limiter, arax)


async def poll_for_tasks():
    """On initialization, poll indefinitely for available tasks."""
    await run_poll_loop(STREAM, GROUP, CONSUMER, TASK_LIMIT, process_task)


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
