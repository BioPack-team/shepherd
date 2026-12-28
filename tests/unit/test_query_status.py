"""Tests for how a query's outcome is reported back to the caller.

``/asyncquery_status/{qid}`` used to answer ``{"status": "Queued"}`` for every
query it was ever asked about (a hardcoded stub with a TODO), so a query that
failed was indistinguishable from a healthy one. The sync path had the milder
version of the same problem: it returned the stored response with no hint that
the query had finished with anything other than OK.
"""

import asyncio
import json
import logging
from datetime import datetime

import orjson
import pytest

from shepherd_server import base_routes
from shepherd_server.base_routes import (
    ARATargetEnum,
    QueryIntakeError,
    query_status,
    query_status_code,
    run_sync_query,
)

from shepherd_utils.trapi import apply_query_status

from .test_callback_size_limit import _make_request

logger = logging.getLogger(__name__)


def _query_request(query, disconnected=False):
    """Wrap a TRAPI query dict in a Request, the way a real POST arrives.

    ``run_sync_query`` parses the raw body itself (see ``parse_query_body``),
    so these tests have to hand it a request rather than a dict. Once the body
    is read, a connected client's ``receive`` blocks until the client goes away
    (as under uvicorn), so ``is_disconnected()`` stays False; pass
    ``disconnected=True`` for a caller that has already hung up.
    """
    request = _make_request(orjson.dumps(query), {})
    if disconnected:
        return request
    body_receive = request._receive
    body_read = False

    async def receive():
        nonlocal body_read
        if not body_read:
            body_read = True
            return await body_receive()
        await asyncio.Event().wait()

    request._receive = receive
    return request


def _row(state="QUEUED", status="OK", description=None, domain="aragorn"):
    """A shepherd_brain row, in the column order get_query_state returns."""
    return (
        "qid",
        "start",
        "stop",
        "submitter",
        "ip",
        domain,
        "hostname",
        "response_id",
        None,
        state,
        status,
        description,
    )


def _patch_state(mocker, row, logs=None):
    mocker.patch(
        "shepherd_server.base_routes.get_query_state",
        new_callable=mocker.AsyncMock,
        return_value=row,
    )
    mocker.patch(
        "shepherd_server.base_routes.get_logs",
        new_callable=mocker.AsyncMock,
        return_value=logs if logs is not None else [],
    )


def _body(response):
    return json.loads(bytes(response.body))


@pytest.mark.asyncio
async def test_status_unknown_query_is_not_found(mocker):
    _patch_state(mocker, None)
    response = await query_status("qid")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_status_with_postgres_down_is_unavailable_not_missing(mocker):
    """A client told 404 stops asking about a query that may be running
    fine; an outage answers 503 so it tries again."""
    from shepherd_utils.db import DatabaseUnavailableError

    state = mocker.patch(
        "shepherd_server.base_routes.get_query_state",
        new_callable=mocker.AsyncMock,
        side_effect=DatabaseUnavailableError("connection refused"),
    )
    response = await query_status("qid")
    assert response.status_code == 503
    assert state.await_args.kwargs == {"raise_on_unavailable": True}


@pytest.mark.asyncio
async def test_status_in_flight_query_is_running(mocker):
    _patch_state(mocker, _row(state="QUEUED", status="OK"))
    assert _body(await query_status("qid"))["status"] == "Running"


@pytest.mark.asyncio
async def test_status_finished_query_is_completed(mocker):
    _patch_state(mocker, _row(state="COMPLETED", status="OK"))
    assert _body(await query_status("qid"))["status"] == "Completed"


@pytest.mark.parametrize(
    "state,status",
    [
        ("COMPLETED", "ERROR"),
        ("COMPLETED", "TIMEOUT"),
        ("ABANDONED", "Abandoned: no completion within budget"),
    ],
)
@pytest.mark.asyncio
async def test_status_failed_query_is_reported_as_failed(mocker, state, status):
    _patch_state(mocker, _row(state=state, status=status))
    body = _body(await query_status("qid"))
    assert body["status"] == "Failed"
    assert status in body["description"]


@pytest.mark.asyncio
async def test_status_carries_the_query_logs(mocker):
    """The logs are where the upstream status code is recorded."""
    logs = [{"level": "ERROR", "message": "ARAX service returned HTTP 500"}]
    _patch_state(mocker, _row(state="COMPLETED", status="ERROR"), logs=logs)
    assert _body(await query_status("qid"))["logs"] == logs


@pytest.mark.parametrize(
    "row",
    [
        _row(state="QUEUED", status="OK"),
        _row(state="COMPLETED", status="OK", description="All done."),
        _row(state="COMPLETED", status="TIMEOUT"),
    ],
)
@pytest.mark.asyncio
async def test_status_without_logs_reports_one_entry(mocker, row):
    """TRAPI 2.0 requires at least one log entry: with none stored, the status
    itself is reported as an INFO entry (as upstream ARAX's tracker does)."""
    _patch_state(mocker, row, logs=[])
    body = _body(await query_status("qid"))
    assert len(body["logs"]) == 1
    entry = body["logs"][0]
    assert entry["level"] == "INFO"
    assert entry["message"] == body["description"]
    assert datetime.fromisoformat(entry["timestamp"]).tzinfo is not None


@pytest.mark.parametrize(
    "domain,path",
    [
        ("arax", "/arax/response/response_id"),
        ("aragorn", "/response/response_id"),
        ("bte", "/response/response_id"),
        (None, "/response/response_id"),
    ],
)
@pytest.mark.asyncio
async def test_status_links_the_trapi_response(mocker, domain, path):
    """response_url is a URL a client can GET for the TRAPI Response: ARAX's
    own /arax/response route for an ARAX query, the generic /response route
    for any other."""
    mocker.patch.object(base_routes.settings, "server_url", "https://shepherd.test/")
    _patch_state(mocker, _row(state="COMPLETED", status="OK", domain=domain))
    body = _body(await query_status("qid"))
    assert body["response_url"] == "https://shepherd.test" + path


@pytest.mark.asyncio
async def test_status_is_a_valid_trapi2_async_query_status_response(mocker):
    v2_0 = pytest.importorskip("translator_tom").v2_0
    _patch_state(mocker, _row(state="QUEUED", status="OK", domain="arax"), logs=[])
    v2_0.AsyncQueryStatusResponse.from_dict(_body(await query_status("qid")))


# --- apply_query_status ----------------------------------------------------


def test_ok_query_is_left_untouched():
    response = {"message": {}}
    apply_query_status(response, "OK")
    assert response == {"message": {}}


def test_failed_query_is_marked_on_the_response():
    response = {"message": {}}
    apply_query_status(response, "ERROR")
    assert response["status"] == "Error"
    assert "ERROR" in response["description"]


def test_ara_reported_error_is_not_overwritten():
    """ARAX's own status is more specific than the query-level one."""
    response = {"message": {}, "status": "InternalError", "description": "upstream"}
    apply_query_status(response, "ERROR")
    assert response["status"] == "InternalError"
    assert response["description"] == "upstream"


def test_success_claimed_for_a_failed_query_is_corrected():
    response = {"message": {}, "status": "Success"}
    apply_query_status(response, "TIMEOUT")
    assert response["status"] == "Error"


# --- /query ----------------------------------------------------------------
#
# The body has carried a TRAPI error status since apply_query_status went in,
# but the HTTP code stayed 200, so a caller checking the code rather than
# parsing the payload saw every failed query as a successful one.


def _patch_sync_query(mocker, row, response=None):
    mocker.patch(
        "shepherd_server.base_routes.run_query",
        new_callable=mocker.AsyncMock,
        return_value=("qid", "response_id", logger),
    )
    # The route reads the stored bytes (raw=True), not a decoded response.
    mocker.patch(
        "shepherd_server.base_routes.get_message",
        new_callable=mocker.AsyncMock,
        return_value=None if response is None else orjson.dumps(response),
    )
    _patch_state(mocker, row)


@pytest.mark.asyncio
async def test_query_returns_200_for_a_healthy_query(mocker):
    _patch_sync_query(
        mocker, _row(state="COMPLETED", status="OK"), response={"message": {}}
    )
    response = await run_sync_query(ARATargetEnum.ARAX, _query_request({"message": {}}))
    assert response.status_code == 200
    assert "status" not in _body(response)


@pytest.mark.parametrize(
    "status,code",
    [
        # An operation failed: a genuine internal error.
        ("ERROR", 500),
        # Out of budget, or reaped without ever completing: the work behind
        # Shepherd didn't finish in time.
        ("TIMEOUT", 504),
        ("Abandoned: no completion within budget", 504),
    ],
)
@pytest.mark.asyncio
async def test_query_returns_the_code_for_how_it_failed(mocker, status, code):
    _patch_sync_query(
        mocker, _row(state="COMPLETED", status=status), response={"message": {}}
    )
    response = await run_sync_query(ARATargetEnum.ARAX, _query_request({"message": {}}))
    assert response.status_code == code
    # The body still says which kind of failure it was.
    assert _body(response)["status"] == "Error"
    assert status in _body(response)["description"]


@pytest.mark.asyncio
async def test_query_answers_with_the_code_and_reason_its_worker_gave(mocker):
    """BTE's worker refuses a Pathfinder query as unsupported: the caller gets
    TRAPI's 501 and the worker's reason, not a 500 that reads as a crash."""
    _patch_sync_query(
        mocker,
        _row(
            state="COMPLETED",
            status="ERROR 501",
            description="BTE does not support Pathfinder type queries.",
        ),
        response={"message": {}},
    )
    response = await run_sync_query(ARATargetEnum.BTE, _query_request({"message": {}}))
    assert response.status_code == 501
    body = _body(response)
    assert body["status"] == "Error"
    assert body["description"] == "BTE does not support Pathfinder type queries."


@pytest.mark.asyncio
async def test_async_status_reports_the_reason_its_worker_gave(mocker):
    _patch_state(
        mocker,
        _row(
            state="COMPLETED",
            status="ERROR 501",
            description="BTE does not support Pathfinder type queries.",
        ),
    )
    body = _body(await query_status("qid"))
    assert body["status"] == "Failed"
    assert body["description"] == "BTE does not support Pathfinder type queries."


def test_stored_description_does_not_override_the_aras_own():
    response = {"status": "OK", "description": "ARA says hi"}
    apply_query_status(response, "ERROR 501", "from the worker")
    assert response == {"status": "Error", "description": "ARA says hi"}


@pytest.mark.asyncio
async def test_query_returns_an_error_code_when_the_response_is_missing(mocker):
    _patch_sync_query(mocker, _row(state="COMPLETED", status="OK"))
    # get_message raises KeyError for a blob that is gone.
    base_routes.get_message.side_effect = KeyError("response_id")
    response = await run_sync_query(ARATargetEnum.ARAX, _query_request({"message": {}}))
    assert response.status_code == 500
    assert _body(response)["description"] == "Unable to get response"


@pytest.mark.asyncio
async def test_query_returns_an_error_code_when_it_times_out(mocker):
    """The caller's own timeout elapsed with the query still in flight."""
    _patch_sync_query(mocker, _row(state="QUEUED", status="OK"))
    response = await run_sync_query(
        ARATargetEnum.ARAX,
        _query_request({"message": {}, "parameters": {"timeout": 0}}),
    )
    assert response.status_code == 504
    assert _body(response)["status"] == "TIMEOUT"


@pytest.mark.asyncio
async def test_query_stops_polling_once_the_client_disconnects(mocker):
    """A caller that gave up must not leave the server polling Postgres for
    the rest of the query's timeout -- under load those abandoned pollers are
    what exhausted the pool."""
    _patch_sync_query(mocker, _row(state="QUEUED", status="OK"))
    response = await run_sync_query(
        ARATargetEnum.ARAX,
        _query_request({"message": {}}, disconnected=True),
    )
    assert response.status_code == 499
    base_routes.get_query_state.assert_not_called()


@pytest.mark.asyncio
async def test_query_returns_unavailable_when_intake_fails(mocker):
    """The query was never accepted, so the caller can retry it as-is."""
    mocker.patch(
        "shepherd_server.base_routes.run_query",
        new_callable=mocker.AsyncMock,
        side_effect=QueryIntakeError("datastore unavailable"),
    )
    response = await run_sync_query(ARATargetEnum.ARAX, _query_request({"message": {}}))
    assert response.status_code == 503
    assert "datastore unavailable" in _body(response)["description"]


@pytest.mark.parametrize(
    "status,code",
    [
        (None, 200),
        ("OK", 200),
        ("ERROR", 500),
        ("TIMEOUT", 504),
        ("Abandoned: no completion within budget", 504),
        ("something nobody writes today", 500),
        # A worker named its own code (shepherd_utils.query_errors).
        ("ERROR 501", 501),
        ("ERROR 422", 422),
        # ...but never one that would pass a failed query off as a success.
        ("ERROR 200", 500),
        ("ERROR banana", 500),
    ],
)
def test_query_status_code_mapping(status, code):
    assert query_status_code(status) == code


@pytest.mark.asyncio
async def test_sync_query_response_is_finalized_as_trapi_2(mocker):
    """/query answers with a TRAPI 2.0 Response: version stamps, the query's
    parameters echoed back, the query's logs attached, and forbidden empties
    (here an empty auxiliary_graphs) pruned -- by save_response, which every
    stored response went through, so the route can wrap the stored bytes."""
    from translator_tom import Response

    from shepherd_utils.trapi import prepare_stored_response

    log = {"timestamp": "2024-01-01T00:00:00+00:00", "level": "INFO", "message": "hi"}
    _patch_sync_query(
        mocker,
        _row(state="COMPLETED", status="OK"),
        response=prepare_stored_response(
            {
                "message": {
                    "knowledge_graph": {"nodes": {}, "edges": {}},
                    "results": [],
                    "auxiliary_graphs": {},
                },
                "submitter": "infores:someone",
            }
        ),
    )
    mocker.patch(
        "shepherd_server.base_routes.get_logs",
        new_callable=mocker.AsyncMock,
        return_value=[log],
    )
    response = await run_sync_query(
        ARATargetEnum.ARAX,
        _query_request({"message": {}, "parameters": {"timeout": 30}}),
    )
    assert response.status_code == 200
    body = _body(response)
    Response.from_dict(body)
    assert body["schema_version"] == "2.0.0"
    assert body["parameters"] == {"timeout": 30}
    assert body["logs"] == [log]
    assert "auxiliary_graphs" not in body["message"]
    assert "submitter" not in body


def test_sync_timeout_honours_zero_and_defaults_otherwise():
    from shepherd_server.base_routes import DEFAULT_SYNC_TIMEOUT, sync_timeout

    assert sync_timeout({"parameters": {"timeout": 0}}) == 0.0
    assert sync_timeout({"parameters": {"timeout": 12.5}}) == 12.5
    for parameters in ({"timeout": -1}, {"timeout": "soon"}, {}, None):
        assert sync_timeout({"parameters": parameters}) == DEFAULT_SYNC_TIMEOUT
