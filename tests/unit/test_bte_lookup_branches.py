"""Branch-coverage tests for ``workers.bte_lookup.worker`` paths not
exercised by ``test_bte_lookup.py``.

Covers:

- ``run_async_lookup`` happy path and HTTPX-raises path.
- ``bte_lookup`` inferred fanout: expand_bte_query is called, requests
  fire via ``run_async_lookup``, failed responses get their callback ids
  removed.
- ``bte_lookup`` polling-loop branches: in-progress callbacks delay,
  timeout cleanup branch.
- ``process_task`` happy and failure paths.
"""

import asyncio
import json
import logging

import httpx
import pytest

from shepherd_utils import shared
from shepherd_utils.db import save_message
from workers.bte_lookup import worker as btel
from shepherd_utils import lookups as lk
from shepherd_utils.lookups import AsyncResponse
from shepherd_utils.query_errors import QueryError
from workers.bte_lookup.worker import bte_lookup, process_task


async def run_async_lookup(client, message, query_id, logger):
    # moved to shepherd_utils.lookups (#223 C9-5); bte's callback route
    return await lk.run_async_lookup(client, message, query_id, "bte", logger)


logger = logging.getLogger(__name__)


def _make_task():
    return [
        "test",
        {
            "query_id": "qid",
            "response_id": "rid",
            "workflow": json.dumps([{"id": "bte.lookup"}]),
            "log_level": "20",
            "otel": json.dumps({}),
        },
    ]


async def _store_query_data():
    """Store the task's query and response, which the polling loop checks are
    still there while callbacks are outstanding."""
    for message_id in ("qid", "rid"):
        await save_message(message_id, {"message": {}}, logger)


# --- run_async_lookup ----------------------------------------------------


@pytest.mark.asyncio
async def test_run_async_lookup_returns_success_on_200(redis_mock, mocker):
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)

    fake_response = mocker.Mock()
    fake_response.status_code = 200
    client = mocker.Mock()
    client.post = mocker.AsyncMock(return_value=fake_response)

    out = await run_async_lookup(client, {"message": {}}, "qid", logger)
    assert isinstance(out, AsyncResponse)
    assert out.success is True
    assert out.status_code == 200
    assert out.error is None


@pytest.mark.asyncio
async def test_run_async_lookup_returns_failure_on_non_200(redis_mock, mocker):
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)

    fake_response = mocker.Mock()
    fake_response.status_code = 500
    client = mocker.Mock()
    client.post = mocker.AsyncMock(return_value=fake_response)

    out = await run_async_lookup(client, {"message": {}}, "qid", logger)
    assert out.success is False
    assert out.status_code == 500


@pytest.mark.asyncio
async def test_run_async_lookup_returns_500_when_post_raises(redis_mock, mocker):
    """A network exception is caught and surfaced as a 500 ``AsyncResponse``
    with the error string populated."""
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)

    client = mocker.Mock()
    client.post = mocker.AsyncMock(side_effect=httpx.ConnectError("boom"))

    out = await run_async_lookup(client, {"message": {}}, "qid", logger)
    assert out.success is False
    assert out.status_code == 500
    assert "boom" in out.error
    assert out.in_flight is False


@pytest.mark.asyncio
async def test_run_async_lookup_read_timeout_is_in_flight(redis_mock, mocker):
    """A read timeout means the submission was sent but not ACKed: the service
    may still deliver the callback, so the response is flagged in_flight."""
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)

    client = mocker.Mock()
    client.timeout.read = 100.0
    client.post = mocker.AsyncMock(side_effect=httpx.ReadTimeout(""))

    out = await run_async_lookup(client, {"message": {}}, "qid", logger)
    assert out.success is False
    assert out.in_flight is True
    # httpx timeouts stringify to nothing; the error should still say what happened.
    assert "ReadTimeout" in out.error
    assert "100.0s" in out.error


@pytest.mark.asyncio
async def test_run_async_lookup_connect_timeout_is_not_in_flight(redis_mock, mocker):
    """A connect timeout never reached the service, so nothing is coming back."""
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)

    client = mocker.Mock()
    client.post = mocker.AsyncMock(side_effect=httpx.ConnectTimeout(""))

    out = await run_async_lookup(client, {"message": {}}, "qid", logger)
    assert out.success is False
    assert out.in_flight is False
    assert "ConnectTimeout" in out.error


@pytest.mark.asyncio
async def test_run_async_lookup_writes_callback_url_into_message(redis_mock, mocker):
    """The function mutates the supplied message to include a callback URL
    routed back to the BTE callback endpoint."""
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)

    fake_response = mocker.Mock()
    fake_response.status_code = 200
    client = mocker.Mock()
    client.post = mocker.AsyncMock(return_value=fake_response)

    msg = {"message": {}}
    await run_async_lookup(client, msg, "qid", logger)
    assert "callback" in msg
    assert "/bte/callback/" in msg["callback"]


# --- bte_lookup inferred fanout -----------------------------------------


@pytest.mark.asyncio
async def test_bte_lookup_inferred_fans_out_via_expand_bte_query(redis_mock, mocker):
    """Inferred query: expand_bte_query is called, multiple
    run_async_lookup calls fire (one per expanded message)."""
    inferred_msg = {
        "message": {
            "query_graph": {
                "nodes": {
                    "a": {"ids": ["X:1"], "categories": ["biolink:Drug"]},
                    "b": {"categories": ["biolink:Disease"]},
                },
                "edges": {
                    "e0": {
                        "subject": "a",
                        "object": "b",
                        "knowledge_type": "inferred",
                        "predicates": ["biolink:treats"],
                    }
                },
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel,
        "get_message",
        new_callable=mocker.AsyncMock,
        return_value=inferred_msg,
    )
    expanded = [
        {"message": {"query_graph": {}}, "parameters": {}, "submitter": "test"},
        {"message": {"query_graph": {}}, "parameters": {}, "submitter": "test"},
    ]
    mocker.patch.object(btel, "expand_bte_query", return_value=expanded)
    mock_run = mocker.patch.object(
        lk,
        "run_async_lookup",
        new_callable=mocker.AsyncMock,
        return_value=AsyncResponse(status_code=200, success=True, callback_id="cb-1"),
    )
    mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        return_value=[],
    )
    await bte_lookup(_make_task(), logger)
    # One run_async_lookup per expanded message.
    assert mock_run.call_count == 2


@pytest.mark.asyncio
async def test_bte_lookup_inferred_removes_failed_callback_ids(redis_mock, mocker):
    """A run_async_lookup that returns an unsuccessful AsyncResponse should
    trigger remove_callback_id."""
    inferred_msg = {
        "message": {
            "query_graph": {
                "nodes": {
                    "a": {"ids": ["X:1"], "categories": ["biolink:Drug"]},
                    "b": {"categories": ["biolink:Disease"]},
                },
                "edges": {
                    "e0": {
                        "subject": "a",
                        "object": "b",
                        "knowledge_type": "inferred",
                        "predicates": ["biolink:treats"],
                    }
                },
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel,
        "get_message",
        new_callable=mocker.AsyncMock,
        return_value=inferred_msg,
    )
    mocker.patch.object(
        btel,
        "expand_bte_query",
        return_value=[
            {"message": {"query_graph": {}}, "parameters": {}, "submitter": "t"}
        ],
    )
    mocker.patch.object(
        lk,
        "run_async_lookup",
        new_callable=mocker.AsyncMock,
        return_value=AsyncResponse(
            status_code=500, success=False, callback_id="failed-cb", error="x"
        ),
    )
    mock_remove = mocker.patch.object(
        lk, "remove_callback_id", new_callable=mocker.AsyncMock
    )
    mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        return_value=[],
    )
    # the only lookup was rejected: the query fails (502) rather than
    # waiting on nothing and reporting an empty answer
    with pytest.raises(QueryError, match="All 1 lookup") as e:
        await bte_lookup(_make_task(), logger)
    assert e.value.status_code == 502
    mock_remove.assert_awaited_once_with("failed-cb", logger)


@pytest.mark.asyncio
async def test_bte_lookup_inferred_keeps_in_flight_callback_ids(redis_mock, mocker):
    """A submission that timed out waiting for the ACK keeps its callback id:
    the retrieval service may still POST the results, and removing the id
    would make the callback handler reject them with a 500."""
    inferred_msg = {
        "message": {
            "query_graph": {
                "nodes": {
                    "a": {"ids": ["X:1"], "categories": ["biolink:Drug"]},
                    "b": {"categories": ["biolink:Disease"]},
                },
                "edges": {
                    "e0": {
                        "subject": "a",
                        "object": "b",
                        "knowledge_type": "inferred",
                        "predicates": ["biolink:treats"],
                    }
                },
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel,
        "get_message",
        new_callable=mocker.AsyncMock,
        return_value=inferred_msg,
    )
    mocker.patch.object(
        btel,
        "expand_bte_query",
        return_value=[
            {"message": {"query_graph": {}}, "parameters": {}, "submitter": "t"},
            {"message": {"query_graph": {}}, "parameters": {}, "submitter": "t"},
        ],
    )
    mocker.patch.object(
        lk,
        "run_async_lookup",
        new_callable=mocker.AsyncMock,
        side_effect=[
            AsyncResponse(
                status_code=500,
                success=False,
                callback_id="slow-ack-cb",
                error="ReadTimeout",
                in_flight=True,
            ),
            AsyncResponse(
                status_code=500, success=False, callback_id="failed-cb", error="x"
            ),
        ],
    )
    mock_remove = mocker.patch.object(
        lk, "remove_callback_id", new_callable=mocker.AsyncMock
    )
    mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        return_value=[],
    )
    await bte_lookup(_make_task(), logger)
    # Only the genuinely failed submission is dropped.
    mock_remove.assert_awaited_once_with("failed-cb", logger)


@pytest.mark.asyncio
async def test_bte_lookup_inferred_logs_exception_responses(redis_mock, mocker):
    """An exception in ``asyncio.gather`` (return_exceptions=True) is logged
    but no remove_callback_id is called for it."""
    inferred_msg = {
        "message": {
            "query_graph": {
                "nodes": {
                    "a": {"ids": ["X:1"], "categories": ["biolink:Drug"]},
                    "b": {"categories": ["biolink:Disease"]},
                },
                "edges": {
                    "e0": {
                        "subject": "a",
                        "object": "b",
                        "knowledge_type": "inferred",
                        "predicates": ["biolink:treats"],
                    }
                },
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel,
        "get_message",
        new_callable=mocker.AsyncMock,
        return_value=inferred_msg,
    )
    mocker.patch.object(
        btel,
        "expand_bte_query",
        return_value=[
            {"message": {"query_graph": {}}, "parameters": {}, "submitter": "t"}
        ],
    )
    # run_async_lookup raises -> gather captures and returns exception.
    mocker.patch.object(
        lk,
        "run_async_lookup",
        new_callable=mocker.AsyncMock,
        side_effect=RuntimeError("boom"),
    )
    mock_remove = mocker.patch.object(
        lk, "remove_callback_id", new_callable=mocker.AsyncMock
    )
    mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        return_value=[],
    )
    with pytest.raises(QueryError, match="RuntimeError: boom"):
        await bte_lookup(_make_task(), logger)
    assert not mock_remove.called


# --- bte_lookup timeout / polling branches ------------------------------


@pytest.mark.asyncio
async def test_bte_lookup_polling_loop_iterates_until_callbacks_drain(
    redis_mock, mocker
):
    """The polling loop sees in-progress callbacks for one iteration, then
    they drain on the next iteration and the loop breaks."""
    msg = {
        "message": {
            "query_graph": {
                "nodes": {"a": {"ids": ["X:1"]}, "b": {}},
                "edges": {"e0": {"subject": "a", "object": "b"}},
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel, "get_message", new_callable=mocker.AsyncMock, return_value=msg
    )
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)
    mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=mocker.AsyncMock,
        return_value=mocker.Mock(status_code=200),
    )
    # First call: in-progress; second call: drained.
    running = mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        side_effect=[[("running",)], []],
    )
    await _store_query_data()
    # Don't actually sleep.
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    await bte_lookup(_make_task(), logger)
    assert running.call_count == 2


@pytest.mark.asyncio
async def test_bte_lookup_polling_loop_retries_after_db_error(redis_mock, mocker):
    """An exception on get_running_callbacks doesn't abort the loop; it sleeps
    and retries on the next iteration."""
    msg = {
        "message": {
            "query_graph": {
                "nodes": {"a": {"ids": ["X:1"]}, "b": {}},
                "edges": {"e0": {"subject": "a", "object": "b"}},
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel, "get_message", new_callable=mocker.AsyncMock, return_value=msg
    )
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)
    mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=mocker.AsyncMock,
        return_value=mocker.Mock(status_code=200),
    )
    running = mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        side_effect=[RuntimeError("pg dead"), []],
    )
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    await bte_lookup(_make_task(), logger)
    assert running.call_count == 2


@pytest.mark.asyncio
async def test_bte_lookup_timeout_triggers_cleanup_callbacks(redis_mock, mocker):
    """When the polling loop never sees a drained queue and time runs out,
    cleanup_callbacks is called."""
    msg = {
        "message": {
            "query_graph": {
                "nodes": {"a": {"ids": ["X:1"]}, "b": {}},
                "edges": {"e0": {"subject": "a", "object": "b"}},
            }
        },
        # A tiny but non-zero timeout: the wait for callbacks
        # (shepherd_utils.completion) measures it on the monotonic clock,
        # which can't be faked without stopping the event loop too.
        "parameters": {"timeout": 0.2},
    }
    mocker.patch.object(
        btel, "get_message", new_callable=mocker.AsyncMock, return_value=msg
    )
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)
    mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=mocker.AsyncMock,
        return_value=mocker.Mock(status_code=200),
    )
    # Always say there's a callback in progress.
    mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        return_value=[("still-running",)],
    )
    await _store_query_data()

    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    mock_cleanup = mocker.patch.object(
        lk, "cleanup_callbacks", new_callable=mocker.AsyncMock
    )
    await bte_lookup(_make_task(), logger)
    assert mock_cleanup.called


# --- bte_lookup non-infer branch hits the http POST --------------------


@pytest.mark.asyncio
async def test_bte_lookup_non_infer_branch_writes_callback_url(redis_mock, mocker):
    """Pure-lookup queries set message['callback'] before posting to the
    retrieval URL."""
    msg = {
        "message": {
            "query_graph": {
                "nodes": {"a": {"ids": ["X:1"]}, "b": {}},
                "edges": {"e0": {"subject": "a", "object": "b"}},
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel, "get_message", new_callable=mocker.AsyncMock, return_value=msg
    )
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)
    mock_post = mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=mocker.AsyncMock,
        return_value=mocker.Mock(status_code=200),
    )
    mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        return_value=[],
    )
    await bte_lookup(_make_task(), logger)
    posted_msg = mock_post.call_args.kwargs["json"]
    assert "callback" in posted_msg
    assert "/bte/callback/" in posted_msg["callback"]


# --- bte_lookup adds default submitter ----------------------------------


@pytest.mark.asyncio
async def test_bte_lookup_adds_default_submitter_when_missing(redis_mock, mocker):
    """If the input message has no submitter, bte_lookup populates one with
    the shepherd-bte infores string."""
    msg = {
        "message": {
            "query_graph": {
                "nodes": {"a": {"ids": ["X:1"]}, "b": {}},
                "edges": {"e0": {"subject": "a", "object": "b"}},
            }
        },
        "parameters": {"timeout": 5},
    }
    mocker.patch.object(
        btel, "get_message", new_callable=mocker.AsyncMock, return_value=msg
    )
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)
    mock_post = mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=mocker.AsyncMock,
        return_value=mocker.Mock(status_code=200),
    )
    mocker.patch.object(
        lk,
        "get_running_callbacks",
        new_callable=mocker.AsyncMock,
        return_value=[],
    )
    await bte_lookup(_make_task(), logger)
    sent = mock_post.call_args.kwargs["json"]
    assert sent["submitter"].startswith("infores:shepherd-bte")


# --- process_task -------------------------------------------------------


class _Limiter:
    def __init__(self):
        self.released = False

    def release(self):
        self.released = True


@pytest.mark.asyncio
async def test_bte_lookup_process_task_happy_path(redis_mock, mocker):
    mocker.patch.object(btel, "bte_lookup", new_callable=mocker.AsyncMock)
    mock_wrap = mocker.patch.object(
        shared, "wrap_up_task", new_callable=mocker.AsyncMock
    )
    limiter = _Limiter()
    await process_task(_make_task(), None, logger, limiter)
    assert mock_wrap.called
    assert limiter.released


@pytest.mark.asyncio
async def test_bte_lookup_process_task_routes_failure_to_handle_task_failure(
    redis_mock, mocker
):
    mocker.patch.object(
        btel,
        "bte_lookup",
        new_callable=mocker.AsyncMock,
        side_effect=RuntimeError("kaboom"),
    )
    mock_failure = mocker.patch.object(
        shared, "handle_task_failure", new_callable=mocker.AsyncMock
    )
    limiter = _Limiter()
    await process_task(_make_task(), None, logger, limiter)
    assert mock_failure.called
    assert limiter.released


@pytest.mark.asyncio
async def test_bte_lookup_process_task_fails_on_stray_cancellation(redis_mock, mocker):
    mocker.patch.object(
        btel,
        "bte_lookup",
        new_callable=mocker.AsyncMock,
        side_effect=asyncio.CancelledError,
    )
    mock_failure = mocker.patch.object(
        shared, "handle_task_failure", new_callable=mocker.AsyncMock
    )
    limiter = _Limiter()
    await process_task(_make_task(), None, logger, limiter)
    # Not the task being cancelled, so the query fails rather than stalls (#213).
    assert mock_failure.called
    assert limiter.released


@pytest.mark.asyncio
async def test_bte_lookup_process_task_swallows_wrap_up_failure(redis_mock, mocker):
    """A wrap_up_task failure should be logged but not escape."""
    mocker.patch.object(btel, "bte_lookup", new_callable=mocker.AsyncMock)
    mocker.patch.object(
        shared,
        "wrap_up_task",
        new_callable=mocker.AsyncMock,
        side_effect=RuntimeError("redis dropped"),
    )
    limiter = _Limiter()
    # Should not raise.
    await process_task(_make_task(), None, logger, limiter)
    assert limiter.released


# --- lookup labels -------------------------------------------------------


@pytest.mark.asyncio
async def test_run_async_lookup_names_its_label_in_the_log(redis_mock, mocker, caplog):
    """The label sits on the submission line, beside the callback id: that
    pairing is what attributes a fat callback to its template later."""
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)
    fake_response = mocker.Mock()
    fake_response.status_code = 200
    client = mocker.Mock()
    client.post = mocker.AsyncMock(return_value=fake_response)

    with caplog.at_level(logging.INFO):
        out = await lk.run_async_lookup(
            client,
            {"message": {}},
            "qid",
            "bte",
            logger,
            label="Chem-physically_interacts-GeneThatUpregs-Gene",
        )
    assert out.label == "Chem-physically_interacts-GeneThatUpregs-Gene"
    sent = [
        record.message
        for record in caplog.records
        if "Sending lookup query" in record.message
    ]
    assert len(sent) == 1
    assert f"[{out.callback_id}]" in sent[0]
    assert "(Chem-physically_interacts-GeneThatUpregs-Gene)" in sent[0]


@pytest.mark.asyncio
async def test_run_async_lookup_log_is_unchanged_without_a_label(
    redis_mock, mocker, caplog
):
    mocker.patch.object(lk, "add_callback_id", new_callable=mocker.AsyncMock)
    fake_response = mocker.Mock()
    fake_response.status_code = 200
    client = mocker.Mock()
    client.post = mocker.AsyncMock(return_value=fake_response)

    with caplog.at_level(logging.INFO):
        out = await run_async_lookup(client, {"message": {}}, "qid", logger)
    assert out.label is None
    sent = next(
        record.message
        for record in caplog.records
        if "Sending lookup query" in record.message
    )
    assert (
        sent
        == f"[{out.callback_id}] Sending lookup query to {lk.settings.kg_retrieval_url}"
    )


@pytest.mark.asyncio
async def test_submit_lookups_pairs_labels_with_messages(redis_mock, mocker):
    """Labels go with the messages in order, and a short list leaves the rest
    unlabelled rather than shifting them."""
    seen = []

    async def _lookup(client, message, query_id, ara, logger, span_name, level, label):
        seen.append((message["message"]["id"], label))
        return AsyncResponse(
            status_code=200, success=True, callback_id="cb", label=label
        )

    mocker.patch.object(lk, "run_async_lookup", new=_lookup)
    messages = [{"message": {"id": index}} for index in range(3)]
    await lk.submit_lookups(messages, "qid", "bte", logger, labels=["direct", "tpl-a"])
    assert sorted(seen) == [(0, "direct"), (1, "tpl-a"), (2, None)]


@pytest.mark.asyncio
async def test_submit_lookups_warns_when_given_more_labels_than_messages(
    redis_mock, mocker, caplog
):
    """More labels than messages is a caller bug: say so rather than pairing
    them off silently, and submit the messages anyway."""

    async def _lookup(client, message, query_id, ara, logger, span_name, level, label):
        return AsyncResponse(
            status_code=200, success=True, callback_id="cb", label=label
        )

    mocker.patch.object(lk, "run_async_lookup", new=_lookup)
    with caplog.at_level(logging.WARNING):
        out = await lk.submit_lookups(
            [{"message": {}}], "qid", "bte", logger, labels=["direct", "tpl-a", "tpl-b"]
        )
    assert len(out) == 1
    assert out[0].label == "direct"
    assert any(
        "3 lookup labels for 1 message(s)" in record.message
        for record in caplog.records
    )
