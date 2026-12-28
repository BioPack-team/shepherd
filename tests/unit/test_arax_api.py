"""Tests for Shepherd's ARAX API (``shepherd_server/aras/arax.py``).

The streaming tests connect the real arax worker -- running ARAX's own
``query_return_stream`` on an ARAXi plan that needs no KP -- to the server's
relay through an in-memory stand-in for the Redis progress list.
"""

import asyncio
import json
import logging
import time

import pytest
import zstandard
from translator_tom import Response

import shepherd_server.aras.arax as api
import workers.arax.worker as worker
from shepherd_utils.arax_progress import DONE_MARKER
from shepherd_utils.ars import payload_store
from shepherd_utils.trapi import ENVELOPE_MEMBERS

logger = logging.getLogger(__name__)

PLAN = {
    "operations": {
        "actions": [
            "add_qnode(key=n0, categories=biolink:SmallMolecule)",
            "add_qnode(key=n1, categories=biolink:Disease)",
            "add_qedge(key=e0, subject=n0, object=n1)",
            "return(message=true, store=true)",
        ]
    }
}


SHEPHERD_LOG_ENTRY = {
    "timestamp": "2026-09-01T12:00:00+00:00",
    "level": "INFO",
    "message": "Sending qid to arax",
}


def _without_envelope(response):
    return {k: v for k, v in response.items() if k not in ENVELOPE_MEMBERS}


def _row(state="COMPLETED", status="OK"):
    """A shepherd_brain row, in the column order get_query_state returns."""
    return ("qid", None, None, None, None, None, None, "rid", None, state, status, None)


class FakeShepherd:
    """The data store and progress list both sides share."""

    def __init__(self, mocker, query):
        self.messages = {"qid": json.loads(json.dumps(query))}
        self.progress = []
        self.state = _row(state="QUEUED")
        # the query's log store: Shepherd's own entry, then ARAX's log
        self.logs = [SHEPHERD_LOG_ENTRY]
        # worker side
        mocker.patch.object(worker, "get_message_sync", side_effect=self._get)
        # where save_response_sync stores, so the stored form is what is kept
        mocker.patch("shepherd_utils.db.save_message_sync", side_effect=self._save)
        mocker.patch.object(worker, "push_progress", side_effect=self._push)
        mocker.patch.object(
            worker,
            "finish_progress",
            side_effect=lambda rid: self._push(rid, DONE_MARKER),
        )
        # server side
        mocker.patch.object(
            api,
            "run_query",
            new_callable=mocker.AsyncMock,
            return_value=("qid", "rid", logger),
        )
        mocker.patch.object(api, "read_progress", side_effect=self._read)
        mocker.patch.object(api, "get_query_state", side_effect=self._state)
        mocker.patch(
            "shepherd_server.base_routes.get_query_state", side_effect=self._state
        )
        mocker.patch.object(api, "get_message", side_effect=self._aget)
        import fakeredis

        self.redis = fakeredis.aioredis.FakeRedis()
        mocker.patch.object(api.arax_status, "data_db_client", self.redis)
        mocker.patch.object(api, "get_logs", side_effect=self._logs)
        mocker.patch(
            "shepherd_server.base_routes.asyncio.sleep", new_callable=mocker.AsyncMock
        )
        mocker.patch.object(api.asyncio, "sleep", new_callable=mocker.AsyncMock)

    def _get(self, key):
        return json.loads(json.dumps(self.messages[key]))

    def _save(self, key, message):
        self.messages[key] = json.loads(json.dumps(message))

    def _push(self, rid, line):
        assert rid == "rid"
        self.progress.append(line)

    async def _read(self, rid, start):
        return self.progress[start:]

    async def _state(self, qid, logger):
        return self.state

    async def _aget(self, key, logger):
        return self._get(key)  # a missing one is a KeyError, as in the real store

    async def _logs(self, key, logger):
        return json.loads(json.dumps(self.logs))

    def run_worker(self):
        summary = worker.arax_query_task("qid", "rid")
        # what the worker's save_arax_logs puts in the log store
        self.logs.extend(summary["logs"])
        self.state = _row()
        return summary


async def _collect(response):
    chunks = []
    async for chunk in response.body_iterator:
        chunks.append(chunk if isinstance(chunk, str) else chunk.decode())
    return "".join(chunks).splitlines()


@pytest.mark.asyncio
async def test_stream_relays_arax_progress_then_the_response(mocker):
    shepherd = FakeShepherd(mocker, dict(PLAN, stream_progress=True))
    # Let the stream loop start before the query finishes (see the next test)
    from shepherd_utils.arax.ARAX_query import ARAXQuery

    query = ARAXQuery.query

    def slow_query(self, *args, **kwargs):
        time.sleep(0.3)
        return query(self, *args, **kwargs)

    mocker.patch.object(ARAXQuery, "query", slow_query)
    summary = shepherd.run_worker()
    assert summary["http_status"] == 200
    assert shepherd.progress[-1] == DONE_MARKER

    response = await api.arax_stream_query(dict(PLAN, stream_progress=True))
    assert response.status_code == 200
    assert response.media_type == "text/event-stream"
    lines = [json.loads(line) for line in await _collect(response)]

    # ARAX's own stream: log entries and the pid token (query_plan updates too,
    # when a plan has any) ...
    messages = [x["message"] for x in lines if "message" in x and "level" in x]
    assert any("Processing action 'add_qedge'" in m for m in messages)
    tokens = [x for x in lines if set(x) == {"pid", "authorization"}]
    assert len(tokens) == 1
    # the server's own token, which /status?terminate_pid resolves to this query
    assert tokens[0]["pid"] == 1
    assert tokens[0]["authorization"] == api.arax_status.pid_authorization(1)
    # ... then the response, as saved, finished as a TRAPI 2.0 Response
    final = lines[-1]
    assert final["status"] == "Success"
    assert set(final["message"]["query_graph"]["nodes"]) == {"n0", "n1"}
    assert _without_envelope(final) == shepherd.messages["rid"]
    assert final["schema_version"] == "2.0.0"
    assert final["logs"] == shepherd.logs
    Response.from_dict(final)
    # nothing but the done marker is left out
    assert len(lines) == len(shepherd.progress)


@pytest.mark.asyncio
async def test_stream_of_a_failed_query_ends_with_arax_error_envelope(mocker):
    query = {"stream_progress": True, "submitter": "tester"}
    shepherd = FakeShepherd(mocker, query)
    summary = shepherd.run_worker()
    assert summary["http_status"] == 400

    lines = [
        json.loads(line) for line in await _collect(await api.arax_stream_query(query))
    ]
    final = lines[-1]
    assert final["tool_version"].startswith("ARAX ")
    assert any(
        x.get("code") == "NoQueryMessageOrOperations" and x.get("level") == "ERROR"
        for x in final["logs"]
    )


@pytest.mark.asyncio
async def test_stream_without_worker_progress_ends_when_the_query_does(mocker):
    """A pathfinder query goes to arax.pathfinder, which relays nothing."""
    mocker.patch.object(api.settings, "server_url", "https://shepherd.example.org")
    shepherd = FakeShepherd(mocker, {})
    shepherd.messages["rid"] = {"message": {"results": []}}
    shepherd.state = _row()
    lines = await _collect(await api.arax_stream_query({"stream_progress": True}))
    assert [json.loads(line) for line in lines] == [
        {
            "biolink_version": api.finalize_response({})["biolink_version"],
            # what ARAX's own envelope says; its UI takes any status but these
            # two ("OK", "Success") for an error
            "description": "Normal completion",
            "id": "https://shepherd.example.org/arax/response/rid",
            "logs": [SHEPHERD_LOG_ENTRY],
            "message": {"results": []},
            "schema_version": "2.0.0",
            "status": "Success",
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout, wait", [(30, 360), (600, 600), (-1, 360)])
async def test_a_streamed_querys_timeout_only_lengthens_the_wait(mocker, timeout, wait):
    """DEC-40: it is ARAX's per-KP limit, 30 seconds from the ARAX UI."""
    FakeShepherd(mocker, {})
    stream = mocker.patch.object(api, "stream_query_progress")
    await api.arax_stream_query(
        {"stream_progress": True, "parameters": {"timeout": timeout}}
    )
    assert stream.call_args.args[3] == wait


@pytest.mark.asyncio
async def test_a_failed_pathfinder_query_is_not_a_success(mocker):
    shepherd = FakeShepherd(mocker, {})
    shepherd.messages["rid"] = {"message": {"results": []}, "status": "Error"}
    shepherd.state = _row(status="ERROR")
    response = await api.arax_sync_query({})
    body = json.loads(bytes(response.body))
    assert response.status_code == 500
    assert body["status"] == "Error"
    assert body.get("description") != "Normal completion"


def _assert_the_ui_shows(line, status, reason):
    """ARAX's UI takes the line with ``logs`` as the answer; without one it
    shows only a SyntaxError."""
    final = json.loads(line)
    assert (final["status"], final["description"]) == (status, reason)
    assert [(x["level"], x["message"]) for x in final["logs"]] == [("ERROR", reason)]
    Response.from_dict(final)


@pytest.mark.asyncio
async def test_stream_times_out(mocker):
    FakeShepherd(mocker, {})
    mocker.patch.object(api, "DEFAULT_SYNC_TIMEOUT", 0)
    lines = await _collect(
        await api.arax_stream_query(
            {"stream_progress": True, "parameters": {"timeout": 0}}
        )
    )
    _assert_the_ui_shows(lines[-1], "TIMEOUT", "Query timeout")


@pytest.mark.asyncio
async def test_a_lost_response_is_reported(mocker):
    shepherd = FakeShepherd(mocker, {})
    shepherd.state = _row()
    lines = await _collect(await api.arax_stream_query({"stream_progress": True}))
    _assert_the_ui_shows(lines[-1], "ERROR", "Unable to get response")
    response = await api.arax_sync_query({})
    assert response.status_code == 500
    assert json.loads(response.body)["description"] == "Unable to get response"


@pytest.mark.asyncio
async def test_sync_query_returns_arax_envelope_logs_and_status(mocker):
    shepherd = FakeShepherd(mocker, PLAN)
    shepherd.run_worker()
    response = await api.arax_sync_query(dict(PLAN))
    body = json.loads(bytes(response.body))
    assert response.status_code == 200
    assert body["http_status"] == 200
    # ARAX's own log, from the query's log store
    assert any("Processing action" in entry["message"] for entry in body["logs"])


@pytest.mark.asyncio
async def test_sync_query_response_is_valid_trapi_2(mocker):
    query = dict(PLAN, parameters={"log_level": "DEBUG", "timeout": 30})
    shepherd = FakeShepherd(mocker, query)
    shepherd.run_worker()
    response = await api.arax_sync_query(json.loads(json.dumps(query)))
    body = json.loads(bytes(response.body))
    assert body["schema_version"] == "2.0.0"
    assert body["biolink_version"]
    # TRAPI 2.0: the server repeats the query's parameters
    assert body["parameters"] == {"log_level": "DEBUG", "timeout": 30}
    assert body["logs"]
    Response.from_dict(body)


@pytest.mark.asyncio
async def test_sync_query_arax_error_keeps_arax_http_status(mocker):
    query = {"submitter": "tester"}
    shepherd = FakeShepherd(mocker, query)
    shepherd.run_worker()
    shepherd.state = _row(status="ERROR")
    response = await api.arax_sync_query(query)
    body = json.loads(bytes(response.body))
    assert response.status_code == 400
    assert body["status"] == "NoQueryMessageOrOperations"


@pytest.mark.asyncio
async def test_sync_query_non_arax_response_is_finished_like_shepherds(mocker):
    shepherd = FakeShepherd(mocker, {})
    shepherd.messages["rid"] = {"message": {}, "status": "Error", "description": "x"}
    shepherd.state = _row(status="ERROR")
    response = await api.arax_sync_query({})
    body = json.loads(bytes(response.body))
    assert response.status_code == 500
    assert body["logs"] == [SHEPHERD_LOG_ENTRY]
    Response.from_dict(body)


# ---------------------------------------------------------------------------
# /response (API-07, API-08); behavior parity is in arax/test_response_parity.py
# ---------------------------------------------------------------------------


class _Validator:
    def __init__(self, **kwargs):
        pass

    def check_compliance_of_trapi_response(self, envelope):
        pass

    def get_all_messages(self):
        return {
            "Validate TRAPI Response": {"Standards Test": {"error": {}, "critical": {}}}
        }

    def dumps(self):
        return "ok"


@pytest.fixture
def arax_client(mocker):
    import httpx

    from shepherd_utils.arax.ResponseCache import response_lookup

    async def inline(fn, *args):
        return fn(*args)

    mocker.patch.object(api, "_run_in_pool", side_effect=inline)
    mocker.patch.object(response_lookup, "_TRAPIResponseValidator", _Validator)
    mocker.patch.object(
        api.arax_status,
        "query_parameters_for_response",
        new_callable=mocker.AsyncMock,
        return_value={},
    )
    mocker.patch.object(api, "get_logs", new_callable=mocker.AsyncMock, return_value=[])
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.ARAX), base_url="http://testserver"
    )


@pytest.mark.asyncio
async def test_get_response_serves_a_stored_response_validated(arax_client, mocker):
    stored = {
        "message": {"knowledge_graph": {"nodes": {}, "edges": {}}},
        "x": float("nan"),
    }
    mocker.patch(
        "shepherd_utils.db.get_message_sync",
        side_effect=lambda i: stored if i == "abc" else {}[i],
    )
    async with arax_client as client:
        response = await client.get("/response/abc")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    # json.dumps, as ARAX's Flask API serializes: NaN passes through
    assert "NaN" in response.text
    body = json.loads(response.text)
    assert body["validation_result"]["status"] == "PASS"
    assert body["validation_result"]["provenance_summary"]["n_sources"] == 0


@pytest.mark.asyncio
async def test_get_response_ignores_the_uis_x_prefix_on_a_shepherd_id(
    arax_client, mocker
):
    """DEC-19: the UI sends X+id for every non-numeric id (its load box, ?r=
    links, history); Shepherd's ids are hex, so X916eaac7 is response 916eaac7."""
    stored = {"message": {"knowledge_graph": {"nodes": {}, "edges": {}}}}
    requested = []

    def get(message_id):
        requested.append(message_id)
        return {"916eaac7": stored}[message_id]

    mocker.patch("shepherd_utils.db.get_message_sync", side_effect=get)
    async with arax_client as client:
        response = await client.get("/response/X916eaac7")
    assert response.status_code == 200
    assert requested == ["916eaac7"]
    assert response.json()["validation_result"]["status"] == "PASS"


@pytest.mark.parametrize("prefix", ["", "X"])
@pytest.mark.parametrize("known_to_ars", [False, True])
@pytest.mark.asyncio
async def test_get_response_asks_the_ars_registry_about_a_uuid(
    arax_client, mocker, prefix, known_to_ars
):
    """Issue 256: Shepherd's response ids are UUIDs, as long as ARS PKs. Only
    an id its ARS knows is read from the ARS; it used to be every long id."""
    response_id = "3f0c1f5e-8a55-4f0e-9a53-6f1f0f0f2b11"
    stored = {"message": {"knowledge_graph": {"nodes": {}, "edges": {}}}}
    mocker.patch(
        "shepherd_utils.arax.ResponseCache.response_lookup.component_cache_get",
        return_value=None,
    )
    load = mocker.patch("shepherd_utils.db.get_message_sync", return_value=stored)
    fetch_ars = mocker.patch.object(
        api, "_fetch_ars", new_callable=mocker.AsyncMock, return_value=(404, b"")
    )
    registry = mocker.patch(
        "shepherd_utils.ars.db.get_message_row",
        new_callable=mocker.AsyncMock,
        return_value={"id": response_id} if known_to_ars else None,
    )
    async with arax_client as client:
        response = await client.get(f"/response/{prefix}{response_id}")
    registry.assert_awaited_once_with(response_id)
    if known_to_ars:
        assert response.status_code == 404
        assert "Cannot fetch from ARS" in response.json()["detail"]
        fetch_ars.assert_awaited_once()
        load.assert_not_called()
    else:
        assert response.status_code == 200
        load.assert_called_once_with(response_id)
        fetch_ars.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_response_not_found_is_arax_404(arax_client, mocker):
    mocker.patch("shepherd_utils.db.get_message_sync", side_effect=KeyError)
    async with arax_client as client:
        response = await client.get("/response/nope")
    assert response.status_code == 404
    assert response.json() == {
        "status": 404,
        "title": "Response not found",
        "detail": "There is no response corresponding to response_id=nope",
        "type": "about:blank",
    }


@pytest.mark.asyncio
async def test_get_response_is_a_trapi_2_response(arax_client, mocker):
    """A stored response is envelope-free; /response finishes it as it is
    delivered: versions, the query's parameters and the query's logs."""
    stored = {
        "message": {"knowledge_graph": {"nodes": {}, "edges": {}}, "results": []},
        "status": "Success",
        "tool_version": "ARAX 2.0.0",
    }
    mocker.patch("shepherd_utils.db.get_message_sync", return_value=stored)
    lookup = mocker.patch.object(
        api.arax_status,
        "query_parameters_for_response",
        new_callable=mocker.AsyncMock,
        return_value={"log_level": "DEBUG"},
    )
    mocker.patch.object(
        api,
        "get_logs",
        new_callable=mocker.AsyncMock,
        return_value=[SHEPHERD_LOG_ENTRY],
    )
    async with arax_client as client:
        response = await client.get("/response/Xabc12345")
    assert response.status_code == 200
    lookup.assert_awaited_once_with("abc12345")
    body = response.json()
    assert body["schema_version"] == "2.0.0"
    assert body["parameters"] == {"log_level": "DEBUG"}
    assert body["logs"] == [SHEPHERD_LOG_ENTRY]
    assert body["validation_result"]["status"] == "PASS"
    Response.from_dict(body)


ARCHIVED_ID = "0b9a6a5e-3c1f-4a55-9d0e-5f3c1a2b4d6e"


@pytest.fixture
def expired_response(mocker, tmp_path):
    """A finished query that is gone from Redis and is not an ARS message."""
    from shepherd_utils.arax.ResponseCache import response_lookup

    mocker.patch.object(response_lookup, "component_cache_get", return_value=None)
    mocker.patch.object(api.settings, "ars_payload_dir", str(tmp_path))
    mocker.patch.object(api.settings, "payload_s3_bucket", "")
    mocker.patch("shepherd_utils.db.get_message_sync", side_effect=KeyError)
    mocker.patch.object(api, "_is_ars_message", return_value=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["", "X"])
async def test_get_response_outlives_redis_in_the_archive(
    arax_client, expired_response, prefix
):
    # what finish_query archives: the response, its query, then its status and
    # logs (shepherd_utils/response_archive.py)
    parts = [
        {
            "message": {"knowledge_graph": {"nodes": {}, "edges": {}}, "results": []},
            "status": "Success",
        },
        {"message": {}, "parameters": {"log_level": "DEBUG"}},
        {"status": "OK", "description": None, "logs": [SHEPHERD_LOG_ENTRY]},
    ]
    payload_store.write(
        ARCHIVED_ID,
        b"".join(zstandard.compress(json.dumps(part).encode()) for part in parts),
        payload_store.ARA,
    )
    async with arax_client as client:
        response = await client.get(f"/response/{prefix}{ARCHIVED_ID}")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "Success"
    assert body["parameters"] == {"log_level": "DEBUG"}
    assert body["logs"] == [SHEPHERD_LOG_ENTRY]
    assert body["validation_result"]["status"] == "PASS"


@pytest.mark.asyncio
@pytest.mark.parametrize("archived", [None, b"not an archive"])
async def test_get_response_without_a_readable_archive_is_404(
    arax_client, expired_response, archived
):
    if archived is not None:
        payload_store.write(ARCHIVED_ID, archived, payload_store.ARA)
    async with arax_client as client:
        response = await client.get(f"/response/{ARCHIVED_ID}")
    assert response.status_code == 404
    assert response.json()["title"] == "Response not found"


class _FakeCursor:
    def __init__(self, row):
        self.row = row

    async def fetchone(self):
        return self.row


class _FakePool:
    def __init__(self, row):
        self.row = row
        self.executed = []

    def connection(self, timeout=None):
        pool = self

        class _Connection:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

            async def execute(self, sql, params):
                pool.executed.append((sql, params))
                return _FakeCursor(pool.row)

        return _Connection()


@pytest.mark.asyncio
async def test_query_parameters_for_response_reads_the_query(mocker):
    pool = _FakePool(("q1",))
    mocker.patch.object(api.arax_status.db, "pool", pool)
    # The lookup lives in shepherd_utils.db (get_response_query_parameters),
    # which the base GET /response/{id} uses too.
    get = mocker.patch.object(
        api.arax_status.db,
        "get_message",
        new_callable=mocker.AsyncMock,
        return_value={"message": {}, "parameters": {"timeout": 5}},
    )
    assert await api.arax_status.query_parameters_for_response("r1") == {"timeout": 5}
    assert pool.executed[0][1] == ("r1",)
    assert get.await_args.args[0] == "q1"

    mocker.patch.object(api.arax_status.db, "pool", _FakePool(None))
    assert await api.arax_status.query_parameters_for_response("r2") == {}
    get.return_value = None
    mocker.patch.object(api.arax_status.db, "pool", pool)
    assert await api.arax_status.query_parameters_for_response("r1") == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "in_brain, archived, expected",
    [(True, True, {"message": {"a": 1}}), (True, False, None), (False, False, None)],
)
async def test_status_id_outlives_redis_in_the_archive(
    arax_client, mocker, tmp_path, in_brain, archived, expected
):
    import fakeredis

    response_id = "0b9a6a5e-3c1f-4a55-9d0e-5f3c1a2b4d6e"
    row = ("q1", None, None, None, None, None, None, response_id, None, "COMPLETED")
    mocker.patch("shepherd_utils.db.pool", _FakePool(row if in_brain else None))
    mocker.patch("shepherd_utils.db.data_db_client", fakeredis.aioredis.FakeRedis())
    mocker.patch.object(api.settings, "ars_payload_dir", str(tmp_path))
    mocker.patch.object(api.settings, "payload_s3_bucket", "")
    if archived:
        # what finish_query archives: the response, its query, then how it ended
        # (shepherd_utils/response_archive.py)
        parts = [{"message": {}}, {"message": {"a": 1}}, {"status": "OK", "logs": []}]
        payload_store.write(
            response_id,
            b"".join(zstandard.compress(json.dumps(part).encode()) for part in parts),
            payload_store.ARA,
        )
    async with arax_client as client:
        response = await client.get("/status", params={"id": "q1"})
    assert response.status_code == 200
    assert response.json() == expected


@pytest.mark.asyncio
async def test_post_response_stores_the_callback(arax_client, mocker):
    from shepherd_utils.arax.ResponseCache import response_lookup

    store = mocker.patch.object(response_lookup, "store_callback")
    async with arax_client as client:
        response = await client.post("/response", json={"a": 1})
    assert response.status_code == 200
    assert response.json() == "received!"
    store.assert_called_once_with({"a": 1})


@pytest.mark.asyncio
async def test_fetch_ars_reads_shepherds_own_ars(mocker):
    import datetime
    import uuid
    from unittest.mock import AsyncMock

    import shepherd_utils.ars.db as ars_db

    pk = uuid.uuid4()
    ts = datetime.datetime(2026, 9, 1, tzinfo=datetime.timezone.utc)
    row = {
        "id": pk,
        "name": "",
        "code": 200,
        "status": "D",
        "agent": "ara-shepherd-arax",
        "ref": None,
        "ts": ts,
        "updated_at": ts,
        "url": None,
        "result_count": 1,
        "result_stat": None,
        "retain": False,
        "merge_semaphore": False,
        "merged_version": None,
        "merged_versions_list": None,
        "params": {},
        "clients": [],
    }
    mocker.patch.object(
        ars_db, "get_message_row", new_callable=AsyncMock, return_value=row
    )
    mocker.patch.object(
        ars_db,
        "load_message_bytes",
        new_callable=AsyncMock,
        return_value=b'{"message": {}}',
    )
    status, content = await api._fetch_ars(str(pk), False)
    assert status == 200
    body = json.loads(content)
    assert body["pk"] == str(pk)
    assert body["fields"]["name"] == "ara-shepherd-arax"
    assert body["fields"]["data"] == {"message": {}}


def test_ars_host_is_shepherds(mocker):
    mocker.patch.object(api.settings, "server_url", "https://shepherd.example.org/")
    assert api.ars_host() == "shepherd.example.org"


# ---------------------------------------------------------------------------
# /status (API-09)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_terminate_ends_the_stream(mocker):
    shepherd = FakeShepherd(mocker, dict(PLAN, stream_progress=True))
    shepherd.progress[:] = [
        json.dumps({"timestamp": "t", "level": "INFO", "code": "", "message": "a"})
        + "\n",
        json.dumps({"pid": 4242, "authorization": "x"}) + "\n",
    ]
    response = await api.arax_stream_query(dict(PLAN, stream_progress=True))
    lines = []
    async for chunk in response.body_iterator:
        line = json.loads(chunk)
        lines.append(line)
        if "pid" in line:
            # the client asks to terminate as soon as it has the token
            assert await api.arax_status.terminate(line["pid"], "wrong") == {
                "status": "ERROR",
                "description": "Invalid authorization provided",
            }
            assert await api.arax_status.terminate(
                line["pid"], line["authorization"]
            ) == {"status": "OK", "description": f"Process {line['pid']} terminated"}
    # the stream ended there, with no final envelope
    assert [set(x) for x in lines] == [
        {"timestamp", "level", "code", "message"},
        {"pid", "authorization"},
    ]


@pytest.mark.asyncio
async def test_terminate_unknown_pid(mocker):
    import fakeredis

    mocker.patch.object(
        api.arax_status, "data_db_client", fakeredis.aioredis.FakeRedis()
    )
    pid = 99
    assert await api.arax_status.terminate(
        pid, api.arax_status.pid_authorization(pid)
    ) == {"status": "ERROR", "description": "ERROR: Attempt to terminate pid=99 failed"}


@pytest.fixture
def status_client():
    import httpx

    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.ARAX), base_url="http://testserver"
    )


@pytest.mark.asyncio
async def test_status_recent_and_active_queries(status_client, mocker):
    import datetime

    start = datetime.datetime(2026, 9, 1, 12, 0, 0)
    rows = [
        (
            "q1",
            start,
            start + datetime.timedelta(seconds=42),
            "sub",
            "1.2.3.4",
            "arax",
            "h",
            "r1",
            None,
            "COMPLETED",
            "OK",
            "done",
        ),
        ("q2", start, None, None, None, "arax", None, "r2", None, "QUEUED", "OK", None),
    ]
    recent = mocker.patch.object(
        api.arax_status,
        "get_recent_queries",
        new_callable=mocker.AsyncMock,
        return_value=rows,
    )
    mocker.patch.object(
        api.arax_status.settings, "server_url", "https://shepherd.example.org"
    )
    async with status_client as client:
        body = (await client.get("/status", params={"last_n_hours": 5})).json()
        await client.get("/status", params={"mode": "active"})
    assert recent.await_args_list[0].args[:3] == ("arax", 5.0, False)
    assert recent.await_args_list[1].args[:3] == ("arax", 24.0, True)
    newest_first = [q["query_id"] for q in body["recent_queries"]]
    assert newest_first == ["q2", "q1"]
    q1 = body["recent_queries"][1]
    assert q1 == {
        "query_id": "q1",
        "pid": None,
        "start_datetime": "2026-09-01 12:00:00",
        "domain": "shepherd.example.org",
        "hostname": "h",
        "instance_name": api.arax_status.settings.server_location,
        "state": "Completed",
        "elapsed": 42,
        "submitter": "sub",
        "response_id": "r1",
        "status": "OK",
        "description": "done",
        "remote_address": "1.2.3.4",
    }
    assert body["recent_queries"][0]["state"] == "started"
    assert "current_datetime" in body


@pytest.mark.asyncio
async def test_status_id_returns_the_input_query(status_client, mocker):
    mocker.patch.object(
        api.arax_status,
        "get_message",
        new_callable=mocker.AsyncMock,
        return_value={"message": 1},
    )
    async with status_client as client:
        body = (await client.get("/status", params={"id": "q1"})).json()
    assert body == {"message": 1}


@pytest.mark.asyncio
async def test_status_site_config_kp_cache_and_system_load(status_client):
    async with status_client as client:
        config = (await client.get("/status", params={"mode": "site_config"})).json()
        kp_cache = (await client.get("/status", params={"mode": "kp_cache"})).json()
        load = (await client.get("/status", params={"mode": "system_load"})).json()
    assert config["config"]["arax_version"] == "2.0.0"
    assert config["config"]["cohd_database_version"] == "1.0_KG2.8.0"
    # upstream trapi2.0 (090d73b7): kg2c_sqlite / tier0_sqlite are info_for_overlay_sqlite
    assert "info_for_overlay_sqlite_version" in config["config"]
    assert "kg2c_sqlite_version" not in config["config"]
    assert "tier0_sqlite_version" not in config["config"]
    assert kp_cache["cache_stats"]["n_cached_queries"] == 0
    assert kp_cache["cache_data"] == []
    assert kp_cache["column_data"][0]["key"] == "kp_query_id"
    assert load == []


@pytest.mark.asyncio
async def test_status_kp_cache_lists_the_cached_kp_queries(status_client):
    """The KP cache the arax workers fill (DEC-18), as ARAX lists it."""
    from shepherd_utils.arax.Expand.trapi_query_cacher import KPQueryCacher

    KPQueryCacher().store_response(
        kp_curie="infores:retriever",
        query_url="http://retriever.test/query",
        query_object={"message": {}},
        response_object={"message": {"results": [{}, {}]}},
        http_code=200,
        elapsed_time=1.234,
    )
    async with status_client as client:
        kp_cache = (await client.get("/status", params={"mode": "kp_cache"})).json()
    assert kp_cache["cache_stats"]["n_cached_queries"] == 1
    # JSON object keys: the status code is a string here, as from ARAX
    assert kp_cache["cache_stats"]["http_status_codes"] == {"200": 1}
    (entry,) = kp_cache["cache_data"]
    assert entry["kp_curie"] == "infores:retriever"
    assert entry["first_query_n_results"] == 2
    assert entry["first_query_elapsed"] == 1.23


@pytest.mark.asyncio
async def test_status_recent_pks_reads_shepherds_ars(status_client, mocker):
    import shepherd_utils.arax.NodeSynonymizer.node_synonymizer as ns

    pk = "0b6a7f2c-7c3e-4ab0-9a55-1d2c3e4f5a6b"
    latest = {"latest_3_pks": [pk]}
    message = {"pk": pk, "fields": {"name": "ars-default-agent", "data": None}}
    trace = {
        "message": pk,
        "status": "Done",
        "timestamp": "2026-09-01 12:00:00",
        "query_graph": {
            "nodes": {"n0": {"ids": ["MONDO:1"]}, "n1": {}},
            "edges": {"e0": {"predicates": ["biolink:treats"]}},
        },
        "children": [
            {
                "actor": {"agent": "ara-shepherd-arax"},
                "code": 200,
                "status": "Done",
                "result_count": 4,
            },
            {"actor": {"agent": "ars-ars-agent"}, "code": 200, "status": "Done"},
        ],
    }

    async def latest_pks(n):
        assert n == 3
        return 200, json.dumps(latest).encode()

    async def fetch_ars(key, trace_):
        return 200, json.dumps(trace if trace_ else message).encode()

    mocker.patch.object(api, "_fetch_latest_pks", side_effect=latest_pks)
    mocker.patch.object(api, "_fetch_ars", side_effect=fetch_ars)
    mocker.patch.object(
        ns.NodeSynonymizer,
        "get_normalizer_results",
        lambda self, entities=None, **kw: {entities: {"id": {"name": "a disease"}}},
    )
    mocker.patch.object(ns.NodeSynonymizer, "__init__", lambda self, *a, **k: None)
    mocker.patch.object(api.settings, "server_url", "https://shepherd.example.org")
    async with status_client as client:
        body = (
            await client.get(
                "/status",
                params={
                    "mode": "recent_pks",
                    "last_n_hours": 3,
                    "authorization": "ars.ci.transltr.io",
                },
            )
        ).json()
    assert body == {
        "agents_list": ["shepherd-arax"],
        "pks": {
            pk: {
                "agents": {"shepherd-arax": {"status": "Done", "n_results": 4}},
                "status": "Done",
                "timestamp": "2026-09-01 12:00:00",
                "query": "___ treats a disease",
                "ars_host": "shepherd.example.org",
            }
        },
        "sorted_pk_list": [pk],
    }


# ---------------------------------------------------------------------------
# /entity, /meta_knowledge_graph, /rtxcomplete/nodeslike; behavior parity for
# the last two is in arax/test_aux_parity.py
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_entity_get_and_post_go_to_the_synonymizer(status_client, mocker):
    calls = []

    def fake(entities):
        calls.append(entities)
        return {"MONDO:1": {"id": {"identifier": "MONDO:1"}}}

    mocker.patch.object(api, "_normalizer_results", side_effect=fake)
    async with status_client as client:
        got = await client.get("/entity", params=[("q", "MONDO:1"), ("q", "asthma")])
        posted = await client.post("/entity", json=["MONDO:1"])
    assert got.json() == posted.json() == {"MONDO:1": {"id": {"identifier": "MONDO:1"}}}
    assert calls == [["MONDO:1", "asthma"], ["MONDO:1"]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method,body",
    [("GET", None), ("POST", b""), ("POST", b"null"), ("POST", b"{not json")],
)
async def test_entity_without_terms_is_a_bad_request(status_client, method, body):
    async with status_client as client:
        response = await client.request(method, "/entity", content=body)
    assert response.status_code == 400
    assert response.headers["content-type"] == "application/problem+json"
    problem = response.json()
    assert problem.pop("detail")
    assert problem == {"type": "about:blank", "title": "Bad Request", "status": 400}


@pytest.mark.asyncio
async def test_meta_knowledge_graph_formats(status_client, mocker):
    import shepherd_utils.arax.KnowledgeSources.knowledge_source_metadata as ksm

    base = {
        "nodes": {"biolink:Gene": {"id_prefixes": ["NCBIGene"]}},
        "edges": [
            {
                "subject": "biolink:Gene",
                "predicate": "biolink:interacts_with",
                "object": "biolink:Gene",
                "qualifiers": [
                    {"qualifier_type_id": "biolink:object_aspect_qualifier"},
                    {
                        "qualifier_type_id": "biolink:object_direction_qualifier",
                        "applicable_values": [],
                    },
                ],
                "association": {},
            }
        ],
    }
    mocker.patch.object(
        ksm.KnowledgeSourceMetadata,
        "_fetch_retriever_meta_kg",
        lambda self: json.loads(json.dumps(base)),
    )
    mocker.patch.object(
        ksm.KnowledgeSourceMetadata, "cached_meta_knowledge_graph", None
    )
    mocker.patch.object(ksm.KnowledgeSourceMetadata, "cache_timestamp", None)
    mocker.patch.object(
        ksm.KnowledgeSourceMetadata, "_save_backup_meta_kg", lambda self, kg: True
    )
    async with status_client as client:
        simple = (
            await client.get("/meta_knowledge_graph", params={"format": "simple"})
        ).json()
        full = (await client.get("/meta_knowledge_graph")).json()
    assert simple == {
        "predicates_by_categories": {
            "biolink:Gene": {"biolink:Gene": ["biolink:interacts_with"]}
        },
        "supported_predicates": ["biolink:interacts_with"],
    }
    assert full["edges"][0]["knowledge_types"] == ["lookup"]
    assert [a["attribute_type_id"] for a in full["edges"][0]["attributes"]] == [
        "biolink:original_predicate",
        "biolink:knowledge_level",
        "biolink:agent_type",
    ]
    # upstream trapi2.0 (db6140e7)
    assert full["edges"][0]["attributes"][0]["constraint_name"] == "original predicate"
    # TRAPI 2.0 minItems (upstream trapi2.0 2f78aa95): empty lists and objects
    # inside nodes and edges are left out, at any depth
    assert full["nodes"] == {"biolink:Gene": {"id_prefixes": ["NCBIGene"]}}
    assert "association" not in full["edges"][0]
    assert full["edges"][0]["qualifiers"] == [
        {"qualifier_type_id": "biolink:object_aspect_qualifier"},
        {"qualifier_type_id": "biolink:object_direction_qualifier"},
    ]
    # the cached meta-KG itself is not changed
    cached = ksm.KnowledgeSourceMetadata.cached_meta_knowledge_graph
    assert cached["nodes"]["biolink:Gene"]["attributes"] == []


def test_retriever_meta_kg_is_fetched_for_tier_0(mocker):
    """upstream trapi2.0 (7fd99e72): Expand queries Retriever's tier 0, so the
    advertised meta-KG is the tier 0 one."""
    import shepherd_utils.arax.KnowledgeSources.knowledge_source_metadata as ksm

    mocker.patch.object(
        ksm.settings, "sync_kg_retrieval_url", "http://retriever.test/query"
    )
    get = mocker.patch.object(ksm.requests, "get")
    get.return_value.status_code = 200
    get.return_value.json.return_value = {"nodes": {}, "edges": []}
    assert ksm.KnowledgeSourceMetadata()._fetch_retriever_meta_kg() == {
        "nodes": {},
        "edges": [],
    }
    get.assert_called_once_with(
        "http://retriever.test/meta_knowledge_graph", params={"tier": 0}, timeout=30
    )


def test_retriever_meta_kg_url(mocker):
    import shepherd_utils.arax.KnowledgeSources.knowledge_source_metadata as ksm

    mocker.patch.object(
        ksm.settings, "sync_kg_retrieval_url", "http://retriever.test/query"
    )
    assert ksm._retriever_meta_kg_url() == "http://retriever.test/meta_knowledge_graph"


@pytest.mark.asyncio
async def test_nodeslike_is_jsonp(status_client, mocker, tmp_path):
    import sqlite3

    from shepherd_utils.arax.autocomplete import rtxcomplete

    db = tmp_path / "autocomplete.sqlite"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE terms(term VARCHAR(255))")
    con.executemany("INSERT INTO terms VALUES (?)", [("asthma",), ("astrocytoma",)])
    con.commit()
    con.close()
    mocker.patch.object(type(rtxcomplete.RTXConfig), "autocomplete_path", str(db))
    mocker.patch.object(api.settings, "arax_dbs_dir", str(tmp_path))
    mocker.patch.object(api, "_autocomplete_loaded", False)
    async with status_client as client:
        ok = await client.get(
            "/rtxcomplete/nodeslike",
            params={"word": "ast", "limit": 15, "callback": "cb123();alert(1)"},
        )
        missing = await client.get("/rtxcomplete/nodeslike", params={"word": "ast"})
    assert (
        ok.text
        == 'cb123([{"curie": "??", "name": "asthma", "type": "??"}, {"curie": "??", "name": "astrocytoma", "type": "??"}]);'
    )
    assert ok.headers["content-type"].startswith("text/html")
    assert missing.text == "error"


@pytest.mark.asyncio
async def test_nodeslike_without_the_database_does_not_create_it(
    status_client, mocker, tmp_path
):
    from shepherd_utils.arax.autocomplete import rtxcomplete

    db = tmp_path / "missing.sqlite"
    mocker.patch.object(type(rtxcomplete.RTXConfig), "autocomplete_path", str(db))
    mocker.patch.object(api, "_autocomplete_loaded", False)
    async with status_client as client:
        response = await client.get(
            "/rtxcomplete/nodeslike",
            params={"word": "ast", "limit": 5, "callback": "cb"},
        )
    assert response.text == "error"
    assert not db.exists()


def test_sanitize_callback():
    assert api.sanitize_callback(None) == "autocomplete_callback"
    assert api.sanitize_callback("jQuery_123(x)") == "jQuery_123"
    assert api.sanitize_callback("(evil)") == "autocomplete_callback"


# ---------------------------------------------------------------------------
# TRAPI workflows: ARAX validates and runs them itself
# ---------------------------------------------------------------------------

ARAX_WORKFLOW = [
    {"id": "fill", "parameters": {"allowlist": ["infores:ctd"]}},
    {"id": "bind"},
    {
        "id": "overlay_compute_ngd",
        "parameters": {"virtual_relation_label": "N1", "qnode_keys": ["n0", "n1"]},
    },
    {"id": "complete_results"},
]


@pytest.fixture
def intake(monkeypatch):
    import shepherd_server.base_routes as base_routes

    stored, tasks = [], []

    async def fake_add_query(
        query_id, response_id, query, callback_url, logger, target=None
    ):
        stored.append((query, target))

    async def fake_add_task(queue, payload, _logger, **_kwargs):
        tasks.append((queue, payload))

    monkeypatch.setattr(base_routes, "add_query", fake_add_query)
    monkeypatch.setattr(base_routes, "add_task", fake_add_task)
    return base_routes, stored, tasks


@pytest.mark.asyncio
@pytest.mark.parametrize("target", [api.ARATargetEnum.ARAX, "arax"])
async def test_arax_workflow_is_left_for_arax(intake, target):
    base_routes, stored, tasks = intake
    query = {"message": {"query_graph": {}}, "workflow": ARAX_WORKFLOW}
    await base_routes.run_query(target, query)
    # stored as given, for the arax worker to translate ...
    assert stored == [(query, "arax")]
    # ... and not turned into Shepherd steps
    ((queue, payload),) = tasks
    assert queue == "arax"
    assert json.loads(payload["workflow"]) is None


@pytest.mark.asyncio
async def test_arax_workflow_that_is_not_a_list_is_left_for_arax(intake):
    base_routes, stored, _ = intake
    await base_routes.run_query("arax", {"message": {}, "workflow": {"id": "lookup"}})
    assert stored[0][0]["workflow"] == {"id": "lookup"}


@pytest.mark.asyncio
async def test_other_aras_still_get_shepherds_workflow_check(intake):
    base_routes, _, tasks = intake
    # rejected as a client error (400), not a bare KeyError/TypeError (500)
    with pytest.raises(base_routes.TRAPIRequestError, match="is not supported"):
        await base_routes.run_query(
            "aragorn", {"message": {}, "workflow": ARAX_WORKFLOW}
        )
    with pytest.raises(base_routes.TRAPIRequestError):
        await base_routes.run_query(
            "bte", {"message": {}, "workflow": {"id": "lookup"}}
        )
    assert tasks == []
    await base_routes.run_query(
        "aragorn", {"message": {}, "workflow": [{"id": "aragorn.lookup"}]}
    )
    assert json.loads(tasks[0][1]["workflow"]) == [{"id": "aragorn.lookup"}]


@pytest.mark.asyncio
async def test_arax_rejects_a_workflow_operation_it_does_not_know(mocker):
    """End to end through the real worker: the operation reaches ARAX, which
    answers with its own error, as its /query does."""
    query = {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"ids": ["CHEBI:5"]},
                    "n1": {"categories": ["biolink:Disease"]},
                },
                "edges": {"e0": {"subject": "n0", "object": "n1"}},
            }
        },
        "workflow": [{"id": "teleport"}],
    }
    shepherd = FakeShepherd(mocker, query)
    shepherd.run_worker()
    shepherd.state = _row(status="ERROR")
    response = await api.arax_sync_query(query)
    body = json.loads(bytes(response.body))
    assert response.status_code == 400
    assert body["status"] == "NotImplementedError"


# ---------------------------------------------------------------------------
# /query bodies: TRAPI 2.0 members are validated; ARAX's own members pass
# ---------------------------------------------------------------------------


@pytest.fixture
def query_client(mocker):
    import httpx

    sync = mocker.patch.object(
        api,
        "arax_sync_query",
        new_callable=mocker.AsyncMock,
        return_value=api.ORJSONResponse(content={"ok": True}),
    )
    stream = mocker.patch.object(
        api,
        "arax_stream_query",
        new_callable=mocker.AsyncMock,
        return_value=api.ORJSONResponse(content={"ok": True}),
    )
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.ARAX), base_url="http://testserver"
    )
    return client, sync, stream


QG_2 = {
    "nodes": {"n0": {"ids": ["CHEBI:1"]}, "n1": {"categories": ["biolink:Disease"]}},
    "edges": {"e0": {"subject": "n0", "object": "n1"}},
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"message": {"query_graph": QG_2}, "log_level": "DEBUG"},
        {"message": {"query_graph": QG_2}, "bypass_cache": True},
        {
            "message": {
                "query_graph": {
                    "nodes": QG_2["nodes"],
                    "edges": {
                        "e0": {
                            "subject": "n0",
                            "object": "n1",
                            "qualifier_constraints": [],
                        }
                    },
                }
            }
        },
        # ARAX's DSL-only bodies are still checked for 1.x spellings
        {"operations": {"actions": ["return(message=true)"]}, "log_level": "DEBUG"},
        dict(PLAN, stream_progress=True, log_level="DEBUG"),
        {"message": None},
        {"message": {"query_graph": {"nodes": {}, "edges": {}}}},
    ],
)
async def test_query_rejects_a_trapi_1_or_invalid_body(query_client, body):
    client, sync, stream = query_client
    async with client:
        response = await client.post("/query", json=body)
    assert response.status_code == 400
    assert response.json()["status"] == "ERROR"
    sync.assert_not_called()
    stream.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        # ARAXi only, no message (ARAX's own /query takes it)
        PLAN,
        {"message": {}, "operations": PLAN["operations"], "query_options": {}},
        {
            "message": {"query_graph": QG_2},
            "parameters": {"log_level": "DEBUG", "bypass_cache": True},
            "return_minimal_metadata": True,
            "max_results": 10,
        },
        # the ARAX UI's options, which upstream trapi2.0 sends in additional_properties
        {
            "message": {"query_graph": QG_2},
            "additional_properties": {
                "prune_threshold": 50,
                "max_pathfinder_paths": 10,
                "max_path_length": 3,
            },
        },
        # ARAX translates and validates a TRAPI workflow itself (DEC-17)
        {"message": {"query_graph": QG_2}, "workflow": [{"id": "teleport"}]},
        # nothing at all: ARAX answers NoQueryMessageOrOperations itself
        {"submitter": "tester"},
    ],
)
async def test_query_accepts_arax_bodies(query_client, body):
    client, sync, stream = query_client
    async with client:
        response = await client.post("/query", json=body)
    assert response.status_code == 200
    sync.assert_awaited_once()
    assert sync.await_args.args[0] == body
    stream.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refused_by,error,status_code",
    [
        ("parse_arax_query_body", api.TRAPIRequestError("why"), 400),
        ("parse_arax_query_body", api.QueryBodyError("why"), 422),
        ("parse_arax_query_body", api.QueryBodyTooLarge("why"), 413),
        ("parse_arax_query_body", api.BodyReadTimeout("why"), 408),
        ("run_query", api.QueryIntakeError("why"), 503),
    ],
)
async def test_a_refused_query_tells_the_ui_why(mocker, refused_by, error, status_code):
    """ARAX's UI cuts an answer at every "}" that ends a line, and shows the
    ``detail`` of an error. Without either it shows only a SyntaxError."""
    import httpx

    mocker.patch.object(
        api, "parse_arax_query_body", return_value={"stream_progress": True}
    )
    mocker.patch.object(api, refused_by, side_effect=error)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.ARAX), base_url="http://testserver"
    ) as client:
        response = await client.post("/query", json={})
    assert response.status_code == status_code
    assert response.headers["content-type"] == "application/json"
    assert response.text.endswith("}\n")
    assert response.json() == {
        "status": "ERROR",
        "description": "why",
        "detail": "why",
    }


@pytest.mark.asyncio
async def test_streamed_query_body_is_validated_then_streamed(query_client):
    client, sync, stream = query_client
    async with client:
        response = await client.post("/query", json=dict(PLAN, stream_progress=True))
    assert response.status_code == 200
    stream.assert_awaited_once()
    sync.assert_not_called()


def test_heartbeat_timestamp_carries_an_offset():
    """A stream heartbeat's timestamp is RFC 3339 with the local offset (as
    ARAX's own log entries are), not a naive local time (D11)."""
    from datetime import datetime

    line = json.loads(api._heartbeat_line())
    assert datetime.fromisoformat(line["timestamp"]).utcoffset() is not None


@pytest.mark.asyncio
async def test_a_failed_meta_kg_refresh_is_an_error_in_the_log(mocker, caplog):
    """RTXteam/RTX#2908. refresh_meta_kg returns False for most failures."""
    mocker.patch("shepherd_utils.data_download.ensure_arax_dbs")
    mocker.patch.object(
        api, "_refresh_meta_kg", side_effect=[False, RuntimeError("no disk"), True]
    )
    mocker.patch.object(
        api.asyncio, "sleep", side_effect=[None, None, asyncio.CancelledError]
    )
    with pytest.raises(asyncio.CancelledError):
        await api.arax_background_tasks()
    records = [r for r in caplog.records if r.name == "shepherd.arax.background"]
    assert [(r.levelname, r.message, bool(r.exc_info)) for r in records] == [
        ("ERROR", "ARAX meta-KG refresh failed", False),
        ("ERROR", "ARAX meta-KG refresh failed: no disk", True),
    ]
