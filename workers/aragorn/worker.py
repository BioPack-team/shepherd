"""Aragorn ARA module."""

import asyncio
import json
import logging
import uuid

from shepherd_utils.config import settings
from shepherd_utils.db import get_message
from shepherd_utils.logger import get_worker_logger
from shepherd_utils.otel import setup_tracer
from shepherd_utils.workflows import fuse_overlay_score
from shepherd_utils.shared import (
    run_poll_loop,
    examine_query,
    is_set_input_query,
    run_task_lifecycle,
)

# Queue name
STREAM = "aragorn"
# Consumer group, most likely you don't need to change this.
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 100
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)


async def aragorn(task, logger: logging.Logger):
    """Examine and define the Aragorn workflow."""
    # given a task, get the message from the db
    query_id = task[1]["query_id"]
    workflow = json.loads(task[1]["workflow"])
    message = await get_message(query_id, logger)

    if workflow is None and is_set_input_query(message["message"].get("query_graph")):
        # Set-input (MCQ) queries are answered by enrichment, which scores its
        # own results (from the enrichment p-values).
        workflow = [
            {"id": "aragorn.graphenrich"},
            {"id": "sort_results_score"},
            {"id": "filter_results_top_n", "parameters": {"max_results": 500}},
            {"id": "filter_kgraph_orphans"},
        ]
    if workflow is None:
        infer, question_qnode, answer_qnode, pathfinder = examine_query(message)
        if infer:
            workflow = [
                {"id": "aragorn.lookup"},
                {"id": "aragorn.omnicorp"},
                {"id": "aragorn.score"},
                {"id": "sort_results_score"},
                {"id": "filter_results_top_n", "parameters": {"max_results": 500}},
                {"id": "filter_kgraph_orphans"},
            ]
        elif pathfinder:
            workflow = [
                {"id": "aragorn.pathfinder"},
                {"id": "score_paths"},
                {"id": "sort_results_score"},
                {"id": "filter_analyses_top_n", "parameters": {"max_analyses": 500}},
                {"id": "filter_kgraph_orphans"},
                {"id": "aragorn.pathfinder"},
            ]
        else:
            workflow = [
                {"id": "aragorn.lookup"},
                {"id": "aragorn.omnicorp"},
                {"id": "aragorn.score"},
                {"id": "sort_results_score"},
                {"id": "filter_results_top_n", "parameters": {"max_results": 500}},
                {"id": "filter_kgraph_orphans"},
            ]

        if settings.aragorn_fuse_overlay_score:
            workflow = fuse_overlay_score(workflow)

    task[1]["workflow"] = json.dumps(workflow)


async def process_task(task, parent_ctx, logger, limiter):
    """Process a given task and ACK in redis."""
    await run_task_lifecycle(STREAM, GROUP, task, parent_ctx, logger, limiter, aragorn)


async def poll_for_tasks():
    """On initialization, poll indefinitely for available tasks."""
    await run_poll_loop(STREAM, GROUP, CONSUMER, TASK_LIMIT, process_task)


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
