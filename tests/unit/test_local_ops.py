"""Consecutive lightweight workflow steps run in one load/save pass (#219)."""

import json
import logging

from shepherd_utils.db import get_message, save_message
from workers.sort_results_score.worker import sort_results_score

logger = logging.getLogger(__name__)

DEFAULT_TAIL = [
    {"id": "sort_results_score"},
    {"id": "filter_results_top_n", "parameters": {"max_results": 1}},
    {"id": "filter_kgraph_orphans"},
]


def _edge(subject, obj):
    return {
        "subject": subject,
        "object": obj,
        "predicate": "biolink:related_to",
        "knowledge_level": "knowledge_assertion",
        "agent_type": "manual_agent",
        "sources": [
            {"resource_id": "infores:kp", "resource_role": "primary_knowledge_source"}
        ],
    }


def _response():
    """Two answers; the lower-scored one's node and edge are used only by it."""
    nodes = {c: {"categories": ["biolink:NamedThing"]} for c in ("A", "B", "C")}
    return {
        "message": {
            "query_graph": {
                "nodes": {"n0": {"ids": ["A"]}, "n1": {}},
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            },
            "knowledge_graph": {
                "nodes": nodes,
                "edges": {"ab": _edge("A", "B"), "ac": _edge("A", "C")},
            },
            "results": [
                {
                    "node_bindings": {"n0": {"ids": ["A"]}, "n1": {"ids": ["C"]}},
                    "analyses": [
                        {
                            "resource_id": "infores:x",
                            "edge_bindings": {"e0": {"ids": ["ac"]}},
                            "score": 0.2,
                        }
                    ],
                },
                {
                    "node_bindings": {"n0": {"ids": ["A"]}, "n1": {"ids": ["B"]}},
                    "analyses": [
                        {
                            "resource_id": "infores:x",
                            "edge_bindings": {"e0": {"ids": ["ab"]}},
                            "score": 0.9,
                        }
                    ],
                },
            ],
        }
    }


def _task(workflow):
    return [
        "1-0",
        {
            "query_id": "q",
            "response_id": "r",
            "workflow": json.dumps(workflow),
            "log_level": "20",
            "otel": "{}",
        },
    ]


async def test_the_default_tail_runs_in_one_pass(redis_mock, mocker):
    """sort -> filter -> orphans used to be three worker hops, each loading
    and saving the whole response. The sort worker now does all three."""
    await save_message("r", _response(), logger)
    saves = mocker.spy(
        __import__("workers.sort_results_score.worker", fromlist=["x"]),
        "save_response",
    )
    task = _task(DEFAULT_TAIL)

    await sort_results_score(task, logger)

    assert saves.call_count == 1
    message = await get_message("r", logger)
    (result,) = message["message"]["results"]
    assert result["node_bindings"]["n1"]["ids"] == ["B"]
    assert set(message["message"]["knowledge_graph"]["edges"]) == {"ab"}
    assert set(message["message"]["knowledge_graph"]["nodes"]) == {"A", "B"}
    # wrap_up_task drops the head and hands on to what follows: nothing here,
    # so finish_query -- not filter_results_top_n.
    assert json.loads(task[1]["workflow"]) == [{"id": "sort_results_score"}]


async def test_the_run_stops_at_a_step_that_is_not_local(redis_mock):
    await save_message("r", _response(), logger)
    workflow = [
        DEFAULT_TAIL[0],
        DEFAULT_TAIL[1],
        {"id": "aragorn.score"},
        DEFAULT_TAIL[2],
    ]
    task = _task(workflow)

    await sort_results_score(task, logger)

    assert json.loads(task[1]["workflow"]) == [
        DEFAULT_TAIL[0],
        {"id": "aragorn.score"},
        DEFAULT_TAIL[2],
    ]
    # filtered, but the orphan removal waits for its own turn
    message = await get_message("r", logger)
    assert len(message["message"]["results"]) == 1


async def test_truncation_drops_the_dropped_results_graph(redis_mock):
    """C5-7: filter_results_top_n left the dropped results' nodes and edges
    in the knowledge graph."""
    from workers.filter_results_top_n.worker import filter_results_top_n

    response = _response()
    response["message"]["results"].reverse()  # best first
    await save_message("r", response, logger)

    await filter_results_top_n(_task([DEFAULT_TAIL[1]]), logger)

    message = await get_message("r", logger)
    assert set(message["message"]["knowledge_graph"]["edges"]) == {"ab"}


def _scored(score):
    analysis = {"resource_id": "infores:x", "edge_bindings": {"e0": {"ids": ["ab"]}}}
    if score is not None:
        analysis["score"] = score
    return {"analyses": [analysis], "tag": score}


async def test_unscored_results_sort_last_in_either_direction(redis_mock):
    """C5-8: an unscored result sorted as 0, so with negative scores it ranked
    above every scored one."""
    for direction, expected in (
        ("descending", [-1, -2, None]),
        ("ascending", [-2, -1, None]),
    ):
        await save_message(
            "r",
            {"message": {"results": [_scored(None), _scored(-2), _scored(-1)]}},
            logger,
        )
        await sort_results_score(
            _task([{"id": "sort_results_score", "ascending_or_descending": direction}]),
            logger,
        )
        message = await get_message("r", logger)
        assert [r["tag"] for r in message["message"]["results"]] == expected


def _recorded_spans(monkeypatch):
    """Record the task span and the local-op spans with an in-memory exporter."""
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    import shepherd_utils.local_ops as local_ops
    import shepherd_utils.shared as shared

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(shared, "_tracer", provider.get_tracer("test"))
    monkeypatch.setattr(local_ops, "_tracer", provider.get_tracer("test"))
    return exporter


async def test_each_batched_operation_gets_its_own_span(redis_mock, monkeypatch):
    """One worker running sort -> filter -> orphans still shows three
    operations in Jaeger: one span each, under the worker's task span."""
    import asyncio

    from opentelemetry.context import Context
    from shepherd_utils.shared import run_task_lifecycle

    exporter = _recorded_spans(monkeypatch)
    await save_message("r", _response(), logger)
    task = _task(DEFAULT_TAIL)
    task[1]["metadata"] = "{}"

    limiter = asyncio.Semaphore(1)
    await limiter.acquire()
    await run_task_lifecycle(
        "sort_results_score",
        "consumer",
        task,
        Context(),
        logger,
        limiter,
        sort_results_score,
    )

    spans = exporter.get_finished_spans()
    (task_span,) = [s for s in spans if s.parent is None]
    assert task_span.name == "sort_results_score"
    ops = sorted(
        (s for s in spans if s.parent is not None),
        key=lambda s: s.attributes["shepherd.local_ops.index"],
    )
    assert [s.name for s in ops] == [op["id"] for op in DEFAULT_TAIL]
    for index, span in enumerate(ops):
        assert span.parent.span_id == task_span.context.span_id
        assert span.context.trace_id == task_span.context.trace_id
        assert span.attributes["shepherd.operation"] == span.name
        assert span.attributes["shepherd.local_ops.run_by"] == "sort_results_score"
        assert span.attributes["shepherd.local_ops.count"] == 3
    # filter_results_top_n keeps one of the two results
    assert ops[1].attributes["shepherd.results.before"] == 2
    assert ops[1].attributes["shepherd.results.after"] == 1


async def test_a_failing_operation_marks_its_own_span(redis_mock, monkeypatch):
    import pytest
    from opentelemetry.trace import StatusCode

    import shepherd_utils.local_ops as local_ops
    from shepherd_utils.local_ops import apply_local_steps

    exporter = _recorded_spans(monkeypatch)

    def boom(message, operation, logger):
        raise ValueError("bad")

    monkeypatch.setitem(local_ops.LOCAL_OPERATIONS, "filter_results_top_n", boom)
    with pytest.raises(ValueError):
        apply_local_steps(
            "sort_results_score", _task(DEFAULT_TAIL), _response(), logger
        )

    by_name = {s.name: s for s in exporter.get_finished_spans()}
    assert by_name["sort_results_score"].status.status_code == StatusCode.UNSET
    assert by_name["filter_results_top_n"].status.status_code == StatusCode.ERROR
    assert "filter_kgraph_orphans" not in by_name


PATHFINDER_TAIL = [
    {"id": "sort_results_score"},
    {"id": "filter_analyses_top_n", "parameters": {"max_analyses": 1}},
    {"id": "filter_kgraph_orphans"},
    {"id": "aragorn.pathfinder"},
]


async def test_the_pathfinder_tail_runs_in_one_pass(redis_mock, mocker):
    """The pathfinder workflow's sort -> filter_analyses_top_n -> orphans is
    one load/save too, and hands the query on to the step after it."""
    response = _response()
    # One result with two analyses: the lower-scored one, and the edge only
    # it used, are dropped.
    first, second = response["message"]["results"]
    first["analyses"].append(second["analyses"][0])
    response["message"]["results"] = [first]
    await save_message("r", response, logger)
    saves = mocker.spy(
        __import__("workers.sort_results_score.worker", fromlist=["x"]),
        "save_response",
    )
    task = _task(PATHFINDER_TAIL)

    await sort_results_score(task, logger)

    assert saves.call_count == 1
    message = await get_message("r", logger)
    (result,) = message["message"]["results"]
    assert [a["score"] for a in result["analyses"]] == [0.9]
    assert set(message["message"]["knowledge_graph"]["edges"]) == {"ab"}
    assert json.loads(task[1]["workflow"]) == [
        {"id": "sort_results_score"},
        {"id": "aragorn.pathfinder"},
    ]


async def test_filter_analyses_worker_chains_the_steps_after_it(redis_mock):
    from workers.filter_analyses_top_n.worker import filter_analyses_top_n

    response = _response()
    first, second = response["message"]["results"]
    second["analyses"].append(first["analyses"][0])
    response["message"]["results"] = [second]
    await save_message("r", response, logger)
    task = _task(PATHFINDER_TAIL[1:])

    await filter_analyses_top_n(task, logger)

    message = await get_message("r", logger)
    assert set(message["message"]["knowledge_graph"]["edges"]) == {"ab"}
    assert json.loads(task[1]["workflow"]) == [
        PATHFINDER_TAIL[1],
        {"id": "aragorn.pathfinder"},
    ]
