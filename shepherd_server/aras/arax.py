"""Shepherd's ARAX API, mounted at /arax.

The ARAX UI stays external (DEC-2), but Shepherd serves what it calls under one
base path (the "UI contract" in docs/ARAX_PORT_BASELINE.md). Queries run in the
arax worker, which runs the ported ARAX library in-process (DEC-14).
"""

import asyncio
import json
import logging
import os
import re
import threading
import time
from datetime import datetime
from typing import AsyncIterator, Optional
from urllib.parse import urlparse

import httpx
import orjson

from fastapi import FastAPI, Request, Response
from fastapi.openapi.docs import (
    get_swagger_ui_html,
)
from fastapi.responses import JSONResponse, ORJSONResponse, StreamingResponse
from starlette.responses import HTMLResponse

from shepherd_server.base_routes import (
    BODY_READ_TIMEOUT_CODE,
    CLIENT_CLOSED_REQUEST_CODE,
    DEFAULT_SYNC_TIMEOUT,
    QUERY_BODY_ERROR_CODE,
    QUERY_ERROR_CODE,
    QUERY_INVALID_CODE,
    QUERY_TIMEOUT_CODE,
    QUERY_TOO_LARGE_CODE,
    QUERY_UNAVAILABLE_CODE,
    TERMINAL_QUERY_STATES,
    ARATargetEnum,
    BodyReadTimeout,
    ClientDisconnected,
    QueryBodyError,
    QueryBodyTooLarge,
    QueryIntakeError,
    apply_query_status,
    base_router,
    parse_query_body,
    query_description,
    query_openapi_extra,
    query_status_code,
    query_timeout,
    run_async_query,
    run_query,
    trapi_response_url,
    wait_for_query,
)
from shepherd_server.aras import arax_status
from shepherd_server.openapi import set_open_api_schema
from shepherd_utils import completion
from shepherd_utils.arax_progress import is_done, read_progress
from shepherd_utils.config import settings
from shepherd_utils.data_download import arax_cache_path
from shepherd_utils.process_pool import ProcessPoolManager
from shepherd_utils.db import get_logs, get_message, get_query_state
from shepherd_utils.trapi import (
    TRAPIRequestError,
    finalize_response,
    query_parameters,
    validate_query,
)

ARAX = FastAPI(title="Shepherd ARAX", telemetry={"tracing": False})

# How often the streaming endpoint looks for new progress lines (ARAX's own
# stream loop sleeps 0.2 s between checks)
STREAM_POLL_SEC = 0.2
# How often a stream reads its query's state from Postgres while relaying
# progress (#221). The progress lines are cheap Redis reads and keep the 0.2s
# cadence; the state read used to as well, one Postgres read per stream every
# 0.2s. finish_query's completion signal wakes it sooner.
STREAM_STATE_CHECK_SEC = 2.0
# ARAX's stream heartbeat: after this long with nothing to send it emits a
# "still progressing" DEBUG entry. The worker relays ARAX's own; this covers a
# query that isn't ARAX's (a pathfinder query routed to arax.pathfinder).
STREAM_HEARTBEAT_SEC = 180.0


def _heartbeat_line() -> str:
    return (
        json.dumps(
            {
                "timestamp": datetime.now().astimezone().isoformat(),
                "level": "DEBUG",
                "code": "",
                "message": "Query is still progressing...",
            }
        )
        + "\n"
    )


# ARAX's UI (postQuery_ARAX in rtx.js) reads an answer of /query in pieces, cut
# at every "}" that ends a line. The piece with `logs` is the answer, and a piece
# with `detail` is an error. If it gets neither, it shows only a SyntaxError. The
# two functions below end a query without its response in a form the UI can show.


# The last line of a stream: a TRAPI Response that says why there is no answer.
def _error_line(query: dict, description: str, status: str = "ERROR") -> str:
    log_entry = {
        "timestamp": datetime.now().astimezone().isoformat(),
        "level": "ERROR",
        "code": status,
        "message": description,
    }
    response = {"status": status, "description": description}
    return json.dumps(finalize_response(response, query, [log_entry])) + "\n"


# The answer to a query that was refused, or that failed before its stream began.
def _error_response(
    status_code: int, description: str, status: str = "ERROR"
) -> Response:
    body = {"status": status, "description": description, "detail": description}
    return Response(
        content=json.dumps(body) + "\n",
        status_code=status_code,
        media_type="application/json",
    )


def is_arax_envelope(response: dict) -> bool:
    """Whether ARAX produced this response (ARAX's create_envelope stamps it)."""
    tool_version = response.get("tool_version")
    return isinstance(tool_version, str) and tool_version.startswith("ARAX ")


def validate_arax_query(query: dict) -> None:
    """Validate the TRAPI 2.0 members of a body posted to ARAX's ``/query``.

    ARAX's ``/query`` also takes its own members (``operations``,
    ``stream_progress``, ``additional_properties``, the legacy
    ``query_options``, ``return_minimal_metadata``, ...),
    which the 2.0 Query allows as additional properties, and a body with only
    ARAXi ``operations`` and no ``message`` (TRAPI's Query requires one):
    ARAX answers a body with neither itself (``NoQueryMessageOrOperations``).
    So a body without ``message`` is validated as if it had an empty one. The
    rest is ``validate_query``: TOM's model (``workflow`` left to ARAX,
    DEC-17), and a 400 for a 1.x spelling (top-level ``log_level`` /
    ``bypass_cache``, ``qualifier_constraints`` / ``attribute_constraints``,
    ``intermediate_categories``), as for every other ARA.

    Raises:
        TRAPIRequestError: with a client-safe description of the problem.
    """
    if "message" in query:
        validate_query(query)
    else:
        validate_query({**query, "message": {}})


async def parse_arax_query_body(request: Request) -> dict:
    """``parse_query_body``, with ``validate_arax_query``'s rules.

    Raises ``QueryBodyError`` / ``TRAPIRequestError`` /
    ``QueryBodyTooLarge`` / ``BodyReadTimeout`` as ``parse_query_body``.
    """
    try:
        return await parse_query_body(request)
    except TRAPIRequestError:
        # parse_query_body got as far as a JSON object; Starlette keeps the
        # body, so read it again for ARAX's message-less bodies
        query = orjson.loads(await request.body())
        if "message" in query:
            raise
        validate_arax_query(query)
        return query


async def arax_final_response(
    query_state: tuple, logger: logging.Logger, query: dict
) -> tuple[Optional[dict], int]:
    """The finished query's response and the HTTP status to answer with.

    The stored response is envelope-free (``save_response``), so it is
    finished as a TRAPI 2.0 Response: ``schema_version``,
    ``biolink_version``, the query's ``parameters`` and the query's logs --
    for an ARAX query, ARAX's own log, which the arax worker put in the log
    store -- are added (``finalize_response``).

    A response ARAX produced carries (from the non-streaming path)
    ``http_status``, and is answered with it, as ARAX's ``/query`` does.
    Anything else (an error response the worker wrote because ARAX could not
    answer, or a pathfinder query's response) is finished the way Shepherd's
    generic ``/query`` does it. The ``arax.pathfinder`` worker's response says
    nothing about how it went, and ARAX's UI shows an answer as an error unless
    its ``status`` is "OK" or "Success", so a finished one also gets the
    ``status``, ``description`` and ``id`` of ARAX's own envelope.
    """
    response_id = query_state[7]
    status = query_state[10]
    try:
        response = await get_message(response_id, logger)
    except KeyError:
        return None, QUERY_ERROR_CODE
    finalize_response(response, query, await get_logs(response_id, logger))
    if is_arax_envelope(response):
        return response, response.get("http_status", 200)
    apply_query_status(response, status, query_description(query_state))
    status_code = query_status_code(status)
    if status_code == 200:
        response.setdefault("status", "Success")
        response.setdefault("description", "Normal completion")
        response.setdefault(
            "id", trapi_response_url(ARATargetEnum.ARAX.value, response_id)
        )
    return response, status_code


async def arax_sync_query(query: dict, request: Optional[Request] = None) -> Response:
    """ARAX's non-streaming ``/query`` (API-01)."""
    try:
        query_id, _, logger = await run_query(ARATargetEnum.ARAX, query)
    except QueryIntakeError as e:
        return _error_response(QUERY_UNAVAILABLE_CODE, str(e))
    timeout = query_timeout(query)
    logger.info(f"Query running with {timeout} second timeout.")
    try:
        query_state = await wait_for_query(query_id, logger, timeout, request)
    except ClientDisconnected:
        return Response(status_code=CLIENT_CLOSED_REQUEST_CODE)
    if query_state is None:
        logger.error("Query timed out")
        return _error_response(QUERY_TIMEOUT_CODE, "Query timeout", status="TIMEOUT")
    response, status_code = await arax_final_response(query_state, logger, query)
    if response is None:
        return _error_response(QUERY_ERROR_CODE, "Unable to get response")
    return ORJSONResponse(content=response, status_code=status_code)


async def stream_query_progress(
    query_id: str,
    response_id: str,
    logger: logging.Logger,
    timeout: float,
    query: dict,
) -> AsyncIterator[str]:
    """ARAX's ``stream_progress`` NDJSON (API-02), relayed from the worker.

    Yields each line ARAX's stream produced (log entries, the pid token,
    ``query_plan`` updates, heartbeats) as the worker relays it, then the saved
    response as the final line, serialized as ARAX does (``sort_keys``,
    ``allow_nan=False``).
    """
    start = time.time()
    query_done = completion.signalled(completion.DONE, query_id)
    await completion.ensure_listening()
    try:
        async for line in _relay_progress(
            query_id, response_id, logger, timeout, query, start, query_done
        ):
            yield line
    finally:
        completion.release(completion.DONE, query_id, query_done)


async def _relay_progress(
    query_id, response_id, logger, timeout, query, start, query_done
) -> AsyncIterator[str]:
    """The body of ``stream_query_progress``; see there."""
    last_sent = start
    index = 0
    done = False
    finished = False
    last_state_check = 0.0
    while not done:
        lines = await read_progress(response_id, index)
        for line in lines:
            index += 1
            if is_done(line):
                done = True
                break
            if line.startswith('{"pid": '):
                # ARAX's kill token names its worker child's pid; hand out one
                # that /status?terminate_pid can resolve to this stream
                line = json.dumps(await arax_status.issue_pid_token(response_id)) + "\n"
            last_sent = time.time()
            yield line
        if done or finished:
            break
        if await arax_status.is_terminated(response_id):
            # As when ARAX's child is killed: the stream just ends
            logger.info("Query stream terminated by the client")
            return
        now = time.time()
        if query_done.is_set() or now - last_state_check >= STREAM_STATE_CHECK_SEC:
            query_done.clear()
            last_state_check = now
            query_state = await get_query_state(query_id, logger)
            if query_state is not None and query_state[9] in TERMINAL_QUERY_STATES:
                # One more read for lines pushed just before it finished
                finished = True
                continue
        if now > start + timeout:
            logger.error("Query timed out")
            yield _error_line(query, "Query timeout", status="TIMEOUT")
            return
        if now - last_sent > STREAM_HEARTBEAT_SEC:
            last_sent = now
            yield _heartbeat_line()
        await asyncio.sleep(STREAM_POLL_SEC)

    # The worker saves the response before marking the stream done, but the
    # query itself is only COMPLETED once its workflow wraps up.
    query_state = await wait_for_query(
        query_id, logger, max(timeout - (time.time() - start), 1)
    )
    if query_state is None:
        yield _error_line(query, "Query timeout", status="TIMEOUT")
        return
    response, _ = await arax_final_response(query_state, logger, query)
    if response is None:
        yield _error_line(query, "Unable to get response")
        return
    yield json.dumps(response, sort_keys=True, allow_nan=False) + "\n"


async def arax_stream_query(query: dict) -> Response:
    """ARAX's streaming ``/query`` (API-02).

    ``parameters.timeout`` can only lengthen its wait past Shepherd's default,
    as it does the worker's budget (``task_deadline.query_budget``): this is how
    the ARAX UI calls, and the UI (as ARAX itself) means the time limit of each
    KP request by it, which ARAX applies in Expand (DEC-40).
    """
    try:
        query_id, response_id, logger = await run_query(ARATargetEnum.ARAX, query)
    except QueryIntakeError as e:
        return _error_response(QUERY_UNAVAILABLE_CODE, str(e))
    # ARAX streams with HTTP 200 whatever happens; the outcome is in the body
    return StreamingResponse(
        stream_query_progress(
            query_id,
            response_id,
            logger,
            max(float(DEFAULT_SYNC_TIMEOUT), query_timeout(query)),
            query,
        ),
        media_type="text/event-stream",
    )


@ARAX.post("/query", openapi_extra=query_openapi_extra())
async def sync_query(request: Request) -> Response:
    try:
        query = await parse_arax_query_body(request)
    except QueryBodyError as e:
        return _error_response(QUERY_BODY_ERROR_CODE, str(e))
    except TRAPIRequestError as e:
        return _error_response(QUERY_INVALID_CODE, str(e))
    except QueryBodyTooLarge as e:
        return _error_response(QUERY_TOO_LARGE_CODE, str(e))
    except BodyReadTimeout as e:
        return _error_response(BODY_READ_TIMEOUT_CODE, str(e))
    if query.get("stream_progress", False):
        return await arax_stream_query(query)
    return await arax_sync_query(query, request)


@ARAX.post("/asyncquery", openapi_extra=query_openapi_extra("AsyncQuery"))
async def async_query(request: Request) -> Response:
    response = await run_async_query(ARATargetEnum.ARAX, request)
    return response


# ---------------------------------------------------------------------------
# Stored responses (API-07, API-08)
# ---------------------------------------------------------------------------

# Validating and summarizing a response is CPU-bound (ARAX forks a child per
# request for it), so those steps run in a small process pool, created on
# first use.
RESPONSE_POOL_WORKERS = 2
# upstream's requests.get for a response URL has no timeout
RESPONSE_URL_TIMEOUT_SEC = 120
_response_pool: Optional[ProcessPoolManager] = None


def _get_response_pool() -> ProcessPoolManager:
    global _response_pool
    if _response_pool is None:
        _response_pool = ProcessPoolManager(
            RESPONSE_POOL_WORKERS, name="arax response pool"
        )
    return _response_pool


async def _run_in_pool(fn, *args):
    return await _get_response_pool().run(asyncio.get_running_loop(), fn, *args)


async def _fetch_url(url: str) -> tuple[int, bytes]:
    async with httpx.AsyncClient(timeout=RESPONSE_URL_TIMEOUT_SEC) as client:
        response = await client.get(url, headers={"accept": "application/json"})
    return response.status_code, response.content


async def _fetch_ars(pk: str, trace: bool) -> tuple[int, bytes]:
    """GET /ars/api/messages/{pk}[?trace=y] from Shepherd's own ARS (DEC-3),
    in-process, so the JSON is exactly what that endpoint serves."""
    from shepherd_server.aras.ars import ARS

    transport = httpx.ASGITransport(app=ARS)
    async with httpx.AsyncClient(transport=transport, base_url="http://ars") as client:
        response = await client.get(
            f"/api/messages/{pk}",
            params={"trace": "y"} if trace else None,
            headers={"accept": "application/json"},
        )
    return response.status_code, response.content


def ars_host() -> str:
    """Shepherd's host, which serves the ARS at /ars (upstream names the ARS
    instance it read the message from)."""
    return urlparse(settings.server_url).netloc


def _arax_json(result) -> Response:
    """Serialize as ARAX's Flask API does: plain json.dumps for a dict (nulls
    and NaN kept), and a (body, status) tuple as that status."""
    status_code = 200
    if isinstance(result, tuple):
        result, status_code = result
    return Response(
        content=json.dumps(result),
        status_code=status_code,
        media_type="application/json",
    )


def finish_stored_response(response_id: str, parameters: dict, logs: list):
    """``response_lookup.load_and_finish_local_response`` for a response in
    Shepherd's stored form (runs in a pool child).

    A stored response has no delivery envelope (``save_response``), so it is
    finished as a TRAPI 2.0 Response (``finalize_response``: versions, the
    query's ``parameters``, the query's logs) before ARAX validates and
    summarizes it, as it is when delivered.

    A response that is gone from Redis is read from the archive finish_query
    made, as the generic ``/response/{id}`` does. The archive has its own copy
    of the query and the logs, because Redis has dropped those too.
    """
    from shepherd_utils import response_archive
    from shepherd_utils.arax.ResponseCache import response_lookup
    from shepherd_utils.db import get_message_sync

    try:
        envelope = get_message_sync(response_id)
    except KeyError:
        try:
            archive = response_archive.load_archive_sync(response_id)
        # BLE001 warns that catching every exception can hide bugs. Here the reason
        # is logged and the caller gets a 404, as on the generic route
        # (response_archive.load_archive). The store is a disk or S3 and a file in
        # it can be damaged, so a list of exact errors would miss some and turn a
        # dead link into a 500.
        except Exception as e:  # noqa: BLE001
            logging.getLogger("shepherd.arax.response").error(
                f"Could not read the archive of {response_id}: {e}"
            )
            archive = None
        if archive is None:
            return response_lookup.not_found(response_id)
        envelope = orjson.loads(archive.response)
        parameters, logs = dict(query_parameters(archive.query)), archive.logs
    if not isinstance(envelope, dict) or "message" not in envelope:
        return response_lookup.not_found(response_id)
    finalize_response(envelope, {"parameters": parameters}, logs)
    return response_lookup.finish_local_response(envelope)


async def _load_stored_response(response_id: str):
    """``get_response``'s ``load_local``: a Shepherd response is kept in its
    stored form, so it is finished by ``finish_stored_response``, with the
    query's parameters and logs read here (async)."""
    logger = logging.getLogger("shepherd.arax.response")
    parameters = await arax_status.query_parameters_for_response(response_id)
    logs = await get_logs(response_id, logger)
    return await _run_in_pool(finish_stored_response, response_id, parameters, logs)


async def _is_ars_message(message_id: str) -> bool:
    """``get_response``'s ``is_ars_id``: Shepherd's ARS keeps its payloads in
    the same store as Shepherd's responses, under the ARS PK (a UUID, like
    Shepherd's response ids), so its registry tells which one an id is."""
    import uuid

    from shepherd_utils.ars import db as ars_db

    try:
        uuid.UUID(message_id)
    except ValueError:
        return False
    return await ars_db.get_message_row(message_id) is not None


@ARAX.get("/response/{response_id}")
async def get_response(response_id: str) -> Response:
    """A stored response: Shepherd's, or an ARS message from Shepherd's ARS (API-07)."""
    from shepherd_utils.arax.ResponseCache import response_lookup

    result = await response_lookup.get_response(
        response_id,
        fetch_url=_fetch_url,
        fetch_ars=_fetch_ars,
        ars_host=ars_host(),
        run=_run_in_pool,
        load_local=_load_stored_response,
        is_ars_id=_is_ars_message,
    )
    return _arax_json(result)


@ARAX.post("/response")
async def post_response(request: Request) -> Response:
    """Callback sink: keep the posted body (API-08)."""
    from shepherd_utils.arax.ResponseCache import response_lookup

    body = await request.json()
    await asyncio.to_thread(response_lookup.store_callback, body)
    return JSONResponse(content="received!")


# ---------------------------------------------------------------------------
# Status (API-09)
# ---------------------------------------------------------------------------


async def _fetch_latest_pks(n) -> tuple[int, bytes]:
    from shepherd_server.aras.ars import ARS

    transport = httpx.ASGITransport(app=ARS)
    async with httpx.AsyncClient(transport=transport, base_url="http://ars") as client:
        response = await client.get(
            f"/api/latest_pk/{n}", headers={"accept": "application/json"}
        )
    return response.status_code, response.content


async def _in_thread(fn, *args):
    return await asyncio.to_thread(fn, *args)


@ARAX.get("/status")
async def get_status(
    last_n_hours: Optional[int] = None,
    id: Optional[str] = None,
    terminate_pid: Optional[int] = None,
    authorization: Optional[str] = None,
    mode: Optional[str] = None,
) -> Response:
    """ARAX's status_controller.get_status, backed by Shepherd (API-09)."""
    if mode is not None:
        if mode == "kp_cache":
            return _arax_json(await asyncio.to_thread(arax_status.kp_cache_listing))

        if mode == "recent_pks":
            from shepherd_utils.arax.ResponseCache.recent_uuid_manager import (
                RecentUUIDManager,
            )

            # DEC-3: always Shepherd's own ARS, whichever host the UI names
            manager = RecentUUIDManager(_fetch_latest_pks, _fetch_ars, _in_thread)
            return _arax_json(
                await manager.get_recent_uuids(
                    ars_host=ars_host(), top_n_pks=last_n_hours
                )
            )

        if mode == "site_config":
            from shepherd_utils.arax.RTXConfiguration import RTXConfiguration

            return _arax_json(RTXConfiguration().get_config_settings())

        if mode == "system_load":
            # ARAX samples its host's load into a file every minute (OPS-04);
            # Shepherd's load is in its telemetry instead
            return _arax_json([])

    if authorization is not None and authorization == "smartapi":
        from shepherd_utils.arax.Expand.smartapi import SmartAPI

        return _arax_json(await asyncio.to_thread(SmartAPI().get_trapi_endpoints))

    if terminate_pid is not None:
        return _arax_json(await arax_status.terminate(terminate_pid, authorization))
    if id is not None:
        return _arax_json(await arax_status.query_by_id(id))
    return _arax_json(await arax_status.recent_queries(last_n_hours, mode))


# ---------------------------------------------------------------------------
# Entity lookup (API-06), meta-KG (API-05 / AUX-01), autocomplete (AUX-02)
# ---------------------------------------------------------------------------


def _normalizer_results(entities):
    from shepherd_utils.arax.NodeSynonymizer.node_synonymizer import NodeSynonymizer

    return NodeSynonymizer().get_normalizer_results(entities)


# ARAX's answer to an /entity request with nothing to look up (entity_api_impl)
def _entity_bad_request(detail: str) -> Response:
    return JSONResponse(
        status_code=400,
        media_type="application/problem+json",
        content={
            "type": "about:blank",
            "title": "Bad Request",
            "status": 400,
            "detail": detail,
        },
    )


@ARAX.get("/entity")
async def get_entity(request: Request) -> Response:
    """ARAX's entity_controller.get_entity: q may be repeated."""
    q = request.query_params.getlist("q")
    if not q:
        return _entity_bad_request("Required query parameter q is missing")
    return _arax_json(await asyncio.to_thread(_normalizer_results, q))


@ARAX.post("/entity")
async def post_entity(request: Request) -> Response:
    """ARAX's entity_controller.post_entity: the body goes to the synonymizer as is."""
    try:
        body = await request.json()
    except ValueError:  # no body at all, or not JSON
        body = None
    if body is None:
        return _entity_bad_request(
            "A request body with the terms to look up is required"
        )
    return _arax_json(await asyncio.to_thread(_normalizer_results, body))


def _drop_empty_containers(value):
    """Return a copy of value with empty lists/dicts left out of every nested dict.

    TRAPI 2.0 requires optional list fields in the meta KG (e.g. MetaEdge.qualifiers,
    MetaQualifier.applicable_values) to have at least one item or be left out
    (upstream ``trapi2.0`` 2f78aa95, meta_knowledge_graph_api_impl).
    """
    if isinstance(value, dict):
        cleaned = {key: _drop_empty_containers(item) for key, item in value.items()}
        return {key: item for key, item in cleaned.items() if item != [] and item != {}}
    if isinstance(value, list):
        return [_drop_empty_containers(item) for item in value]
    return value


def _meta_knowledge_graph(format_):
    from shepherd_utils.arax.KnowledgeSources.knowledge_source_metadata import (
        KnowledgeSourceMetadata,
    )

    meta_kg_dict = KnowledgeSourceMetadata().get_meta_knowledge_graph(format_=format_)
    if meta_kg_dict is None:
        return None
    # Top-level 'nodes' and 'edges' are required, so only clean inside them
    # (upstream trapi2.0's endpoint does the same)
    cleaned = dict(meta_kg_dict)
    for key in ("nodes", "edges"):
        if key in cleaned:
            cleaned[key] = _drop_empty_containers(cleaned[key])
    return cleaned


@ARAX.get("/meta_knowledge_graph")
async def meta_knowledge_graph(format: Optional[str] = None) -> Response:
    """ARAX's meta-KG, built from Retriever's (DEC-11)."""
    return _arax_json(await asyncio.to_thread(_meta_knowledge_graph, format))


# autocomplete's module-level sqlite connections are shared, so one lookup at a time
_autocomplete_lock = threading.Lock()
_autocomplete_loaded = False


def sanitize_callback(callback):
    """autocomplete/server.py's: keep a leading [a-zA-Z0-9_]+ run."""
    if callback is None or not isinstance(callback, str):
        return "autocomplete_callback"
    match = re.match(r"([a-zA-Z0-9_]+).*$", callback)
    if match:
        callback = match.group(1)
    else:
        callback = "autocomplete_callback"
    return callback


def _nodes_like(word, limit, callback) -> str:
    global _autocomplete_loaded
    from shepherd_utils.arax.autocomplete import rtxcomplete

    with _autocomplete_lock:
        if not _autocomplete_loaded:
            # sqlite would create an empty file in place of a missing one,
            # which the startup download would then take for the real thing
            if not os.path.exists(rtxcomplete.RTXConfig.autocomplete_path):
                raise FileNotFoundError(rtxcomplete.RTXConfig.autocomplete_path)
            os.makedirs(arax_cache_path(), exist_ok=True)
            rtxcomplete.load()
            _autocomplete_loaded = True
        result = rtxcomplete.get_nodes_like(word, limit)
    return callback + "(" + json.dumps(result) + ");"


@ARAX.get("/rtxcomplete/nodeslike")
async def nodes_like(request: Request) -> Response:
    """autocomplete/server.py's nodesLikeSearch (JSONP): prefix, then substring,
    matches from the autocomplete database. "error" on any failure, as upstream."""
    params = request.query_params
    try:
        limit = params["limit"]
        word = params["word"]
        callback = sanitize_callback(params["callback"])
        body = await asyncio.to_thread(_nodes_like, word, limit, callback)
    except Exception as e:
        logging.getLogger("shepherd.arax.autocomplete").warning(
            f"nodeslike failed: {type(e).__name__}: {e}"
        )
        body = "error"
    return Response(content=body, media_type="text/html; charset=UTF-8")


# ARAX's background tasker refreshes the meta-KG hourly (OPS-07, DEC-11)
META_KG_REFRESH_SEC = 3600


def _refresh_meta_kg() -> bool:
    from shepherd_utils.arax.KnowledgeSources.meta_kg_background_refresh import (
        refresh_meta_kg,
    )

    return refresh_meta_kg()


async def arax_background_tasks() -> None:
    """Run for the server's lifetime: fetch the autocomplete database on first
    start (DEC-6), then refresh the meta-KG every hour."""
    log = logging.getLogger("shepherd.arax.background")
    try:
        from shepherd_utils.data_download import ARAX_AUTOCOMPLETE, ensure_arax_dbs

        await asyncio.to_thread(ensure_arax_dbs, [ARAX_AUTOCOMPLETE], log)
    except Exception as e:
        log.error(f"Could not fetch the ARAX autocomplete database: {e}")
    while True:
        try:
            if not await asyncio.to_thread(_refresh_meta_kg):
                # refresh_meta_kg printed why: Retriever gave no meta-KG and there
                # is no backup, or it hit an error of its own
                log.error("ARAX meta-KG refresh failed")
        except Exception as e:
            log.error(f"ARAX meta-KG refresh failed: {e}", exc_info=True)
        await asyncio.sleep(META_KG_REFRESH_SEC)


ARAX.include_router(base_router, prefix="")


@ARAX.get("/docs", include_in_schema=False)
async def custom_swagger_ui_html(req: Request) -> HTMLResponse:
    """Customize Swagger UI."""
    root_path = req.scope.get("root_path", "").rstrip("/")
    openapi_url = root_path + ARAX.openapi_url
    swagger_favicon_url = root_path + "/static/favicon.png"
    return get_swagger_ui_html(
        openapi_url=openapi_url,
        title=ARAX.title + " - Swagger UI",
        swagger_favicon_url=swagger_favicon_url,
    )


set_open_api_schema(
    ARAX,
    infores="infores:shepherd-arax",
    subpath="/arax",
    # As ARAX's own document says. No multi-CURIE queries: MANY and ALL are
    # rejected (DEC-38)
    x_trapi={
        "multicuriequery": False,
        "asyncquery": True,
        "pathfinderquery": True,
    },
)
