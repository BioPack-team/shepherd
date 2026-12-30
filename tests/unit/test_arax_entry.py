"""Tests for ``workers.arax.worker``, the entry worker that sends each ARAX
query to the worker that answers it."""

import json
import logging
import subprocess
import sys

import pytest

from shepherd_utils.shared import wrap_up_task
from workers.arax.worker import STREAM, arax

logger = logging.getLogger(__name__)

NODES = {"a": {"ids": ["MONDO:0005148"]}, "b": {"ids": ["CHEBI:15365"]}}
PATH = {"subject": "a", "object": "b"}


def _query(**query_graph):
    return {"message": {"query_graph": {"nodes": NODES, **query_graph}}}


def _task():
    return [
        "task_id",
        {
            "query_id": "query_id",
            "response_id": "response_id",
            "workflow": json.dumps(None),
            "log_level": "20",
            "otel": json.dumps({}),
            "metadata": json.dumps({}),
        },
    ]


@pytest.mark.parametrize(
    "query, worker",
    [
        (_query(paths={"p0": PATH}), "arax.pathfinder"),
        # arax_internal picks how arax.lookup answers; it never moves a
        # pathfinder query
        (
            {**_query(paths={"p0": PATH}), "parameters": {"arax_internal": True}},
            "arax.pathfinder",
        ),
        (_query(edges={"e0": PATH}), "arax.lookup"),
        (_query(edges={"e0": {**PATH, "knowledge_type": "inferred"}}), "arax.lookup"),
        # An ARAXi plan has no query graph of its own
        ({"operations": {"actions": ["add_qnode(key=n0)"]}}, "arax.lookup"),
        ({"message": {"query_graph": None}}, "arax.lookup"),
    ],
)
@pytest.mark.asyncio
async def test_each_query_goes_to_the_worker_that_answers_it(mocker, query, worker):
    mocker.patch("workers.arax.worker.get_message", return_value=query)
    add_task = mocker.patch("shepherd_utils.shared.add_task")
    mocker.patch("shepherd_utils.shared.mark_task_as_complete")
    mocker.patch("shepherd_utils.shared.save_logs")
    task = _task()

    await arax(task, logger)
    await wrap_up_task(STREAM, "consumer", task, logger)

    assert add_task.await_args.args[0] == worker
    # What the next worker gets, so that finish_query follows it
    assert json.loads(add_task.await_args.args[1]["workflow"]) == [{"id": worker}]


@pytest.mark.parametrize(
    "query",
    [
        _query(paths={"p0": PATH, "p1": PATH}),
        _query(paths={"p0": PATH}, edges={"e0": PATH}),
    ],
)
@pytest.mark.asyncio
async def test_unsupported_pathfinder_queries_are_refused(mocker, query):
    mocker.patch("workers.arax.worker.get_message", return_value=query)
    with pytest.raises(Exception, match="supported"):
        await arax(_task(), logger)


def test_the_entry_worker_does_not_load_arax():
    """Its image has none of ARAX's packages."""
    code = (
        "import sys, workers.arax.worker\n"
        "print([m for m in sys.modules if m.startswith('shepherd_utils.arax')])"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )
    assert done.stdout.strip().splitlines()[-1] == "[]"
