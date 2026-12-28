"""Base API routes that all Shepherd ARAs can use."""

import asyncio
import email.message
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Optional, Tuple

import orjson
import zstandard
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse, ORJSONResponse
from opentelemetry.propagate import extract, inject

from shepherd_utils.broker import add_task
from shepherd_utils.callback_url import CallbackURLError, validate_callback_url
from shepherd_utils.config import settings
from shepherd_utils.db import (
    new_id,
    DatabaseUnavailableError,
    DecompressedTooLargeError,
    add_query,
    add_ready_callback,
    NotAJSONObjectError,
    get_callback_query_id,
    get_logs,
    get_message,
    get_query_log_level,
    get_query_state,
    get_response_query_parameters,
    remove_callback_id,
    save_logs,
    encode_callback_body,
    save_encoded_message,
)
from shepherd_utils import completion, response_archive
from shepherd_utils.logger import (
    attach_query_handler,
    transient_logger,
    resolve_log_level,
    setup_logging,
)
from shepherd_utils.otel import setup_tracer
from shepherd_utils.query_errors import status_error_code
from shepherd_utils.response_limit import (
    TOO_LARGE_LOG_MARKER,
    fail_response_too_large,
)
from shepherd_utils.trapi import (
    # Not used here since /query stopped decoding the response; re-exported
    # for shepherd_server/aras/arax.py, which imports it from this module.
    apply_query_status,  # noqa: F401
    operation_parameters,
    TRAPIRequestError,
    query_log_level,
    query_parameters,
    stamp_query_status,
    validate_query,
    wrap_stored_response,
)
from shepherd_utils.task_deadline import (
    TIMEOUT_STATUS,
    deadline_field,
    query_deadline,
)

setup_logging()

tracer = setup_tracer("shepherd-server")

base_router = APIRouter()

# shepherd_brain.state/status (see shepherd_db/init_db.sql). A query is
# inserted QUEUED/OK and only leaves that state when it finishes, is
# abandoned, or times out.
TERMINAL_QUERY_STATES = {"COMPLETED", "ABANDONED"}
OK_QUERY_STATUS = "OK"
# The status prefix the janitor writes when a query never completed within its
# budget (see the ABANDONED update in shepherd_utils.db).
ABANDONED_STATUS_PREFIX = "abandoned"
# What /query answers with for each way a query can fail. TRAPI 2.0 only
# documents 200/400/409/429/500/501 for this operation, but a caller is better
# served by the code that actually describes what happened: a query that ran
# out of time is not an internal error, and one that was never accepted because
# the datastore was unavailable is worth retrying.
QUERY_ERROR_CODE = 500
QUERY_TIMEOUT_CODE = 504
QUERY_UNAVAILABLE_CODE = 503
# nginx's code for "the client closed the connection before we answered". Never
# reaches the caller (it is gone); it only labels the request in access logs.
CLIENT_CLOSED_REQUEST_CODE = 499
# What a body we refuse to parse answers with. 422 is what FastAPI's own
# ``query: dict = Body(...)`` validation returned for the same rejections, kept
# so the parser swap isn't visible to callers.
QUERY_BODY_ERROR_CODE = 422
# What a JSON body that isn't a valid TRAPI 2.0 query answers with -- TRAPI's
# own "Bad request. The request is invalid according to this OpenAPI schema".
QUERY_INVALID_CODE = 400
# What a body over ``query_max_request_size`` answers with.
QUERY_TOO_LARGE_CODE = 413
# What a body that stops arriving (``request_body_idle_timeout_sec``) answers
# with. The caller is most likely gone, but a slow one learns why.
BODY_READ_TIMEOUT_CODE = 408
# How long /query holds the connection when the client names no (usable)
# ``parameters.timeout``.
DEFAULT_SYNC_TIMEOUT = 360


class QueryIntakeError(Exception):
    """Raised when a query can't be accepted because its initial state could
    not be persisted (e.g. the datastore is full or unavailable).

    The message is client-safe -- it's surfaced verbatim in the HTTP response,
    so it must not leak connection details. The specific underlying cause is
    logged server-side (see ``PG_DISK_FULL`` in ``shepherd_utils.db``)."""


class QueryBodyError(Exception):
    """Raised when a posted query body isn't a JSON object.

    Client-safe like ``QueryIntakeError``: the message is returned verbatim as
    the 422 ``detail``."""


class QueryBodyTooLarge(Exception):
    """Raised when a posted query body exceeds ``query_max_request_size``.

    Client-safe: the message is returned verbatim as the 413 ``description``."""


class BodyReadTimeout(Exception):
    """Raised when a request body goes ``request_body_idle_timeout_sec``
    without delivering a byte. Client-safe, like ``QueryBodyError``."""


class ARATargetEnum(str, Enum):
    ARAGORN = "aragorn"
    ARAX = "arax"
    BTE = "bte"
    EXAMPLE = "example"
    SIPR = "sipr"


default_input_query: dict = {
    "message": {
        "query_graph": {
            "edges": {
                "e01": {
                    "object": "n0",
                    "subject": "n1",
                    "predicates": ["biolink:regulates"],
                }
            },
            "nodes": {
                "n0": {"ids": ["NCBIGene:23321"], "categories": ["biolink:Gene"]},
                "n1": {"categories": ["biolink:Gene"]},
            },
        },
    },
    "parameters": {"log_level": "INFO"},
}


def query_openapi_extra(schema: str = "Query") -> dict:
    """Build the OpenAPI overrides for one /query or /asyncquery route.

    Those routes take the raw ``Request`` so the body can be parsed with orjson
    (see ``parse_query_body``), which leaves FastAPI with no body parameter to
    infer a schema from -- and so no auto-generated request body or 422.
    Declaring both here, and wiring them in via each route's ``openapi_extra``,
    documents the body as TRAPI 2.0's ``Query`` / ``AsyncQuery`` (``schema``):
    the schemas themselves come from ``translator_tom`` and are added to the
    document's components by ``shepherd_server.openapi``, so the TRAPI
    validators and the Swagger "Try it out" example see the real contract.

    A fresh dict per call: FastAPI stores ``openapi_extra`` on the route and
    merges it into the generated operation, and eight routes sharing one mutable
    module-level dict would make any future in-place merge leak across apps.

    The 422 body is documented as ``{"status": str, "description": str}`` rather
    than FastAPI's ``HTTPValidationError`` (``{"detail": [ValidationError,...]}``):
    the rejection is ours now, and that is the shape these routes already use for
    every other error they return -- including /asyncquery's pre-existing
    missing-callback 422.
    """
    return {
        "requestBody": {
            "content": {
                "application/json": {
                    "schema": {"$ref": f"#/components/schemas/{schema}"},
                    "examples": {"default": {"value": default_input_query}},
                }
            },
            "required": True,
        },
        "responses": {
            "200": {
                "description": "OK",
                "content": {
                    "application/json": {
                        "schema": {
                            "$ref": "#/components/schemas/"
                            + (
                                "AsyncQueryResponse"
                                if schema == "AsyncQuery"
                                else "Response"
                            )
                        }
                    }
                },
            },
            "400": {
                "description": (
                    "Bad request. The request is invalid according to the TRAPI "
                    "2.0 schema."
                ),
                "content": {
                    "application/json": {
                        "schema": {
                            "type": "object",
                            "title": "QueryBadRequest",
                            "properties": {
                                "status": {"type": "string"},
                                "description": {"type": "string"},
                            },
                        }
                    }
                },
            },
            "422": {
                "description": "Validation Error",
                "content": {
                    "application/json": {
                        "schema": {
                            "type": "object",
                            "title": "QueryValidationError",
                            "properties": {
                                "status": {"type": "string"},
                                "description": {"type": "string"},
                            },
                        }
                    }
                },
            },
        },
    }


def _is_json_content_type(content_type: Optional[str]) -> bool:
    """Whether a Content-Type header names a JSON body.

    Mirrors the rule FastAPI applied when these routes still declared a
    ``query: dict = Body(...)`` parameter: an absent header is accepted, and a
    present one has to be ``application/json`` or a ``+json`` structured suffix
    (``application/trapi+json``). Parsed via ``email.message`` so parameters
    (``application/json; charset=utf-8``) and casing are handled the same way.
    """
    if not content_type:
        return True
    message = email.message.Message()
    message["content-type"] = content_type
    if message.get_content_maintype() != "application":
        return False
    subtype = message.get_content_subtype()
    return subtype == "json" or subtype.endswith("+json")


async def parse_query_body(request: Request) -> dict:
    """Read and parse a posted TRAPI query body.

    Deliberately bypasses FastAPI's own body handling, which routes through
    Starlette's ``Request.json()`` -> stdlib ``json.loads``. TRAPI query bodies
    routinely carry a populated knowledge graph, and parsing one is pure CPU on
    the single event loop this server runs on, so it stalls every other
    in-flight request for its duration. orjson cuts that stall by roughly a
    third (measured: ~87ms -> ~59ms on a 6.8MB body), which makes it cheaper but
    does not make it go away -- the parse is still synchronous. Dropping
    FastAPI's ``dict`` body field also skips a pydantic pass, but that one is a
    shallow check on the four top-level keys and measures at ~0ms; it is not
    part of the win. Moving the parse to a thread would not help as much as it
    sounds: orjson and the pydantic-core validation in ``validate_query`` both
    hold the GIL while they run, so the loop would still be stalled.

    What bounds the stall is the size cap: the body is read through
    ``_read_body_within_limit`` against ``query_max_request_size``, so an
    oversized body is refused with 413 before it is buffered or parsed, and a
    body that stops arriving is dropped after ``request_body_idle_timeout_sec``
    instead of holding the worker open.

    Raises ``QueryBodyTooLarge`` for a body over the cap and
    ``BodyReadTimeout`` for one that stalls.

    Raises ``QueryBodyError`` for a body that isn't JSON-typed, isn't valid
    JSON, or isn't a JSON object. The ``query: dict = Body(...)`` signature got
    all three checks for free; without them a form-encoded post or a posted list
    would reach ``query.get(...)`` downstream and 500.

    Raises ``TRAPIRequestError`` for a JSON object that isn't a TRAPI 2.0 query
    (``validate_query``), including one still using a 1.x spelling, so a stale
    client gets a 400 naming the fix rather than silently unfiltered results.
    """
    content_type = request.headers.get("content-type")
    if not _is_json_content_type(content_type):
        raise QueryBodyError(
            "Invalid request body: expected content-type application/json, "
            f"got {content_type}."
        )
    max_bytes = settings.query_max_request_size_bytes
    raw = await _read_body_within_limit(
        request, max_bytes, settings.request_body_idle_timeout_sec
    )
    if raw is None:
        raise QueryBodyTooLarge(
            f"Request body exceeds the maximum allowed size of {max_bytes} bytes."
        )
    try:
        query = orjson.loads(raw)
    except orjson.JSONDecodeError as e:
        raise QueryBodyError("Invalid request body: not valid JSON.") from e
    if not isinstance(query, dict):
        raise QueryBodyError("Invalid request body: expected a JSON object.")
    validate_query(query)
    return query


# The workflow operations Shepherd runs itself (ARAX checks its own).
SUPPORTED_WORKFLOW_OPERATIONS = frozenset(
    [
        "lookup",  # just for O&O ranker comparison work
        "score",  # Ditto
        "aragorn.graphenrich",
        "aragorn.lookup",
        "aragorn.pathfinder",
        "aragorn.omnicorp",
        "aragorn.score",
        "aragorn.overlay_score",
        "arax.pathfinder",
        "arax.rank",
        "bte.lookup",
        "sort_results_score",
        "filter_results_top_n",
        "filter_kgraph_orphans",
        "score_paths",
        "filter_analyses_top_n",
    ]
)
# Operation settings that must be a positive integer.
_POSITIVE_INT_SETTINGS = {
    "filter_results_top_n": "max_results",
    "filter_analyses_top_n": "max_analyses",
}
_SORT_DIRECTIONS = ("ascending", "descending")


def check_workflow(workflow) -> None:
    """Reject a workflow Shepherd can't run, as a client error.

    A malformed workflow used to raise a bare ``TypeError`` / ``KeyError`` out
    of intake (a 500), and settings a worker would misread -- a negative or
    non-integer ``max_results`` deletes the wrong results; an unknown sort
    direction silently sorts descending -- were accepted and failed later, or
    not at all.

    Raises:
        TRAPIRequestError: with a client-safe description of the problem.
    """
    if not isinstance(workflow, list):
        raise TRAPIRequestError("Invalid workflow: expected a list of operations.")
    for operation in workflow:
        if not isinstance(operation, dict):
            raise TRAPIRequestError(
                "Invalid workflow: every operation must be an object."
            )
        op_id = operation.get("id")
        if op_id not in SUPPORTED_WORKFLOW_OPERATIONS:
            raise TRAPIRequestError(
                f"Invalid workflow: operation {op_id!r} is not supported."
            )
        parameters = operation.get("parameters")
        if parameters is not None and not isinstance(parameters, dict):
            raise TRAPIRequestError(
                f"Invalid workflow: {op_id} parameters must be an object."
            )
        settings_ = operation_parameters(operation)
        key = _POSITIVE_INT_SETTINGS.get(op_id)
        if key is not None and key in settings_:
            value = settings_[key]
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise TRAPIRequestError(
                    f"Invalid workflow: {op_id} {key} must be a positive integer."
                )
        if op_id == "sort_results_score" and "ascending_or_descending" in settings_:
            if settings_["ascending_or_descending"] not in _SORT_DIRECTIONS:
                raise TRAPIRequestError(
                    f"Invalid workflow: sort_results_score ascending_or_descending "
                    f"must be one of {list(_SORT_DIRECTIONS)}."
                )


async def run_query(
    target: str,
    query: dict,
    callback_url: Optional[str] = None,
) -> Tuple[str, str, logging.Logger]:
    """Run a single query."""
    query_id = new_id()
    response_id = new_id()
    # Set up logger
    # Same resolver the callback handler and the merge use, so an unparseable
    # level from a client falls back to the default instead of failing intake.
    level_number = resolve_log_level(
        query_log_level(query), resolve_log_level(settings.log_level)
    )
    # Unregistered, so it is freed with the request (#216).
    logger = transient_logger(f"shepherd.{query_id}", logging.getLogger("shepherd"))
    logger.setLevel(level_number)
    attach_query_handler(logger)

    logger.info(f"Sending {query_id} to {target}")

    span_carrier = {}
    # adds otel trace to carrier for next worker
    inject(span_carrier)

    # ``target`` is either an ARATargetEnum (which subclasses str -- value
    # like "aragorn") or already a plain string for workflow-driven queries.
    target_name = target.value if hasattr(target, "value") else target
    workflow = None
    # ARAX runs a query's TRAPI workflow itself (operation_to_ARAXi, in the
    # arax worker) and validates it against its own operations, so for ARAX
    # the workflow stays in the stored query, unchecked here and not turned
    # into Shepherd steps: the arax task starts like one with no workflow.
    if (
        target_name != ARATargetEnum.ARAX.value
        and "workflow" in query
        and query["workflow"] is not None
    ):
        workflow = query["workflow"]
        check_workflow(workflow)

    # save query to db
    try:
        await add_query(
            query_id,
            response_id,
            query,
            callback_url,
            logger,
            target=target_name,
        )
        # Stamp the whole-query deadline once, here, and let it ride along with
        # the task from operation to operation. Workers check it as they pick a
        # task up and wrap the query up instead of running work whose answer
        # would land after the caller has stopped waiting.
        deadline = query_deadline(query)
        if deadline is not None:
            logger.debug(
                f"Query {query_id} has {deadline - time.time():.0f}s to finish."
            )
        await add_task(
            target,
            {
                "query_id": query_id,
                "response_id": response_id,
                "workflow": json.dumps(workflow),
                "log_level": level_number,
                "otel": json.dumps(span_carrier),
                "metadata": json.dumps({}),
                **deadline_field(deadline),
            },
            logger,
            # Strict: an enqueue failure must reach the except below, not
            # answer Accepted for a query no worker will ever pick up.
            raise_on_failure=True,
        )
    except Exception as e:
        # Previously this was swallowed and we returned as if the query had been
        # accepted -- so a full/unavailable datastore left the query unsaved and
        # unqueued: the sync path then polled a row that never existed until it
        # timed out (~6 min), and the async path returned a fake 200 Accepted for
        # a job that would never run. Surface it instead so the caller gets a
        # real error describing what happened.
        logger.error(f"Failed to accept query {query_id}: {e}")
        raise QueryIntakeError(
            "Unable to accept query: failed to persist initial query state "
            "(datastore unavailable). Please retry shortly."
        ) from e

    return query_id, response_id, logger


def sync_timeout(query: dict) -> float:
    """How long /query waits for ``query``, in seconds.

    TRAPI 2.0's ``parameters.timeout`` when it is a non-negative number: the
    time the client is willing to wait, so ``0`` means "don't wait" (as it did
    before 2.0). A negative one asks the server to drop its own default
    timeout, but a synchronous connection can't be held open forever, so it
    (like an absent or unusable value) gets the default.

    >>> sync_timeout({"parameters": {"timeout": 30}})
    30.0
    >>> sync_timeout({"parameters": {"timeout": 0}})
    0.0
    >>> sync_timeout({"parameters": {"timeout": -1}}) == DEFAULT_SYNC_TIMEOUT
    True
    >>> sync_timeout({"parameters": None}) == DEFAULT_SYNC_TIMEOUT
    True
    """
    requested = query_parameters(query).get("timeout")
    if requested is None or isinstance(requested, bool):
        return float(DEFAULT_SYNC_TIMEOUT)
    try:
        timeout = float(requested)
    except (TypeError, ValueError):
        return float(DEFAULT_SYNC_TIMEOUT)
    if timeout != timeout or timeout < 0:  # NaN or negative
        return float(DEFAULT_SYNC_TIMEOUT)
    return timeout


def query_status_code(status: Optional[str]) -> int:
    """The HTTP code describing how a query ended, from its stored status.

    A query that ran out of its budget (``TIMEOUT``) or was reaped without ever
    completing (``Abandoned: ...``) is a gateway timeout: Shepherd is fine, the
    work behind it didn't finish in time. A failure whose worker named its own
    code (``"ERROR 501"``: BTE refusing a Pathfinder query, see
    ``shepherd_utils.query_errors``) is answered with that code -- the ARA's
    worker is what knows whether it broke or simply doesn't do this. Anything
    else non-OK is an operation that failed, which is a genuine internal error.
    """
    if not status or status == OK_QUERY_STATUS:
        return 200
    worker_code = status_error_code(status)
    if worker_code is not None:
        return worker_code
    if status == TIMEOUT_STATUS or status.lower().startswith(ABANDONED_STATUS_PREFIX):
        return QUERY_TIMEOUT_CODE
    return QUERY_ERROR_CODE


def query_description(query_state) -> Optional[str]:
    """The stored ``description`` of a ``shepherd_brain`` row (the reason a
    failing worker gave), or None."""
    if query_state is None or len(query_state) <= 11:
        return None
    return query_state[11] or None


def query_timeout(query_dict: dict) -> float:
    """How long a synchronous caller waits for the query (``parameters.timeout``,
    see ``sync_timeout``)."""
    return sync_timeout(query_dict)


class ClientDisconnected(Exception):
    """The caller of a sync query went away before it finished."""


# Longest gap between a sync /query wait's own checks (see wait_for_query).
SYNC_WAIT_MAX_INTERVAL_SEC = 2.0


async def wait_for_query(
    query_id: str,
    logger: logging.Logger,
    timeout: float,
    request: Optional[Request] = None,
) -> Optional[tuple]:
    """Wait until the query is COMPLETED; its state row, or None on timeout.

    With ``request``, raises ``ClientDisconnected`` as soon as its caller is
    gone. Each poll takes a pooled connection, and a caller that timed out or
    went away used to leave this loop running for the rest of the query's
    timeout -- so a load test whose client gives up early stacked abandoned
    pollers on top of its live ones (and carried them into whatever ran next)
    until the pool was exhausted and intake started answering 503. The query
    itself keeps running; only this wait for it ends.
    """
    start = time.time()

    async def _check():
        if request is not None and await request.is_disconnected():
            logger.info(
                f"Client disconnected after {time.time() - start:.0f}s; no "
                f"longer waiting on query {query_id}."
            )
            raise ClientDisconnected()
        query_state = await get_query_state(query_id, logger)
        if query_state is None:
            # Debug, not warning: this fires on every check while a query is
            # still in flight, and would flood the logs if the DB is down.
            logger.debug(f"Failed to get the query state of query id {query_id}")
            return None
        return query_state if query_state[9] == "COMPLETED" else None

    # finish_query signals completion (shepherd_utils.completion), so this
    # wakes as soon as the query is done instead of reading Postgres every
    # 0.5s for the whole wait (#221). It still re-checks on its own, backing
    # off to every 2s -- which also bounds how long a gone client is noticed.
    return await completion.wait_for(
        completion.DONE,
        query_id,
        _check,
        timeout,
        max_interval=min(SYNC_WAIT_MAX_INTERVAL_SEC, completion.MAX_INTERVAL_SEC),
    )


async def run_sync_query(
    target: ARATargetEnum,
    request: Request,
) -> Response:
    """Handle synchronous TRAPI queries."""
    try:
        query_dict = await parse_query_body(request)
    except QueryBodyError as e:
        return ORJSONResponse(
            content={"status": "ERROR", "description": str(e)},
            status_code=QUERY_BODY_ERROR_CODE,
        )
    except QueryBodyTooLarge as e:
        return ORJSONResponse(
            content={"status": "ERROR", "description": str(e)},
            status_code=QUERY_TOO_LARGE_CODE,
        )
    except BodyReadTimeout as e:
        return ORJSONResponse(
            content={"status": "ERROR", "description": str(e)},
            status_code=BODY_READ_TIMEOUT_CODE,
        )
    except TRAPIRequestError as e:
        return ORJSONResponse(
            content={"status": "ERROR", "description": str(e)},
            status_code=QUERY_INVALID_CODE,
        )
    try:
        query_id, response_id, logger = await run_query(target, query_dict)
    except TRAPIRequestError as e:
        return ORJSONResponse(
            content={"status": "ERROR", "description": str(e)},
            status_code=QUERY_INVALID_CODE,
        )
    except QueryIntakeError as e:
        return ORJSONResponse(
            content={"status": "ERROR", "description": str(e)},
            status_code=QUERY_UNAVAILABLE_CODE,
        )
    timeout = query_timeout(query_dict)
    logger.info(f"Query running with {timeout} second timeout.")
    try:
        query_state = await wait_for_query(query_id, logger, timeout, request)
    except ClientDisconnected:
        return Response(status_code=CLIENT_CLOSED_REQUEST_CODE)
    if query_state is not None:
        # grab final response
        response_id = query_state[7]
        status = query_state[10]
        try:
            # The stored bytes, not a decoded tree: decoding and re-encoding
            # the response here held the event loop -- and every other
            # request on this process -- for seconds on a large one. The
            # envelope goes around them as on /response and finish_query's
            # delivery.
            stored = await get_message(response_id, logger, raw=True)
        except KeyError:
            return ORJSONResponse(
                content={
                    "status": "ERROR",
                    "description": "Unable to get response",
                },
                status_code=QUERY_ERROR_CODE,
            )
        # The stored status is the one thing that knows the query
        # failed -- a response an operation never got to write looks
        # exactly like one that legitimately found nothing. Report it
        # rather than handing back a body that only says "here you go".
        # Only a failed query's response is decoded for that.
        stored = stamp_query_status(stored, status, query_description(query_state))
        logs = await get_logs(response_id, logger)
        body = wrap_stored_response(stored, query_dict, logs)
        del stored
        # The body has said "status": "Error" since the status stamp went
        # in, but the HTTP code said 200 -- so a caller that checks the
        # code (rather than parsing the payload for a status field) saw
        # every failed query as a successful one.
        return Response(
            content=body,
            media_type="application/json",
            status_code=query_status_code(status),
        )

    logger.error("Query timed out")
    return ORJSONResponse(
        content={"status": "TIMEOUT", "description": "Query timeout"},
        status_code=QUERY_TIMEOUT_CODE,
    )


async def run_async_query(
    target: ARATargetEnum,
    request: Request,
) -> ORJSONResponse:
    """Handle asynchronous TRAPI queries."""
    try:
        query = await parse_query_body(request)
    except QueryBodyError as e:
        return ORJSONResponse(
            content={"status": "Failed", "description": str(e)},
            status_code=QUERY_BODY_ERROR_CODE,
        )
    except QueryBodyTooLarge as e:
        return ORJSONResponse(
            content={"status": "Failed", "description": str(e)},
            status_code=QUERY_TOO_LARGE_CODE,
        )
    except BodyReadTimeout as e:
        return ORJSONResponse(
            content={"status": "Failed", "description": str(e)},
            status_code=BODY_READ_TIMEOUT_CODE,
        )
    except TRAPIRequestError as e:
        return ORJSONResponse(
            content={"status": "Failed", "description": str(e)},
            status_code=QUERY_INVALID_CODE,
        )
    callback_url = query.get("callback")
    if callback_url is None:
        return ORJSONResponse(
            content={
                "status": "Failed",
                "description": "callback URL missing",
            },
            status_code=QUERY_BODY_ERROR_CODE,
        )
    # The callback is caller-supplied and finish_query POSTs the response to
    # it, so it is checked here (scheme, and every address its host resolves
    # to) before anything is stored -- see shepherd_utils/callback_url.py.
    # Same code as the missing callback above: both are a bad callback field.
    try:
        await validate_callback_url(callback_url)
    except CallbackURLError as e:
        return ORJSONResponse(
            content={"status": "Failed", "description": str(e)},
            status_code=QUERY_BODY_ERROR_CODE,
        )
    try:
        query_id, _, _ = await run_query(target, query, callback_url)
    except TRAPIRequestError as e:
        return ORJSONResponse(
            content={"status": "Failed", "description": str(e)},
            status_code=QUERY_INVALID_CODE,
        )
    except QueryIntakeError as e:
        return ORJSONResponse(
            content={"status": "Failed", "description": str(e)},
            status_code=QUERY_ERROR_CODE,
        )
    return ORJSONResponse(
        content={
            "status": "Accepted",
            "description": f"Query commenced. Will send result to {callback_url}",
            "job_id": query_id,
        },
        status_code=200,
    )


async def _read_body_within_limit(
    request: Request, max_bytes: int, idle_timeout: float = 0.0
):
    """Read the request body, aborting if it exceeds ``max_bytes``.

    Returns the body bytes, or ``None`` if the limit was exceeded. A
    ``max_bytes`` of 0 disables the limit and reads the whole body.

    The declared ``Content-Length`` is checked first so well-behaved clients are
    rejected without buffering anything; the stream is then read in chunks and
    aborted the moment the running total crosses the limit, so a missing or
    dishonest ``Content-Length`` can't force us to buffer an unbounded body.

    A size cap never trips on a body that simply stops arriving (a client that
    declares a large ``Content-Length`` and goes quiet), so with
    ``idle_timeout`` > 0 each chunk must arrive within that many seconds of the
    last, or ``BodyReadTimeout`` is raised. 0 waits indefinitely.
    """
    if max_bytes > 0:
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                if int(content_length) > max_bytes:
                    return None
            except ValueError:
                pass

    chunks = []
    total = 0
    stream = request.stream().__aiter__()
    while True:
        try:
            if idle_timeout > 0:
                chunk = await asyncio.wait_for(stream.__anext__(), idle_timeout)
            else:
                chunk = await stream.__anext__()
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError as e:
            raise BodyReadTimeout(
                f"Request body stalled: no data received for {idle_timeout:g}s."
            ) from e
        total += len(chunk)
        if max_bytes > 0 and total > max_bytes:
            return None
        chunks.append(chunk)
    body = b"".join(chunks)
    # Cache it where Starlette's own Request.body() does, so a handler that
    # reads the body again (parse_arax_query_body) gets it rather than an
    # exhausted stream.
    request._body = body
    return body


async def _save_callback_error_logs(callback_id: str, logger: logging.Logger) -> None:
    """Persist a callback handler's logs on an error path.

    The rejection paths (oversized body, unparseable body) bail out before the
    body's ``response_id`` is known, so resolve it from the callback->query
    mapping and flush the logger's records under it -- the same key
    ``finish_query`` reads. If the callback can't be mapped to a live query
    there's nothing to key the logs on, so they're dropped.
    """
    original_query = await get_callback_query_id(callback_id, logger)
    if original_query is None:
        return
    query_state = await get_query_state(original_query[0], logger)
    if query_state is None:
        return
    await save_logs(query_state[7], logger)


async def _fail_query_for_oversized_callback(
    callback_id: str, reason: str, logger: logging.Logger
) -> None:
    """Fail the query behind an oversized callback, as RESPONSE_TOO_LARGE.

    A callback too big to accept is a response too big to build: dropping just
    that callback and letting the query carry on would deliver an answer that
    silently omits most of its data. So the whole query is failed instead
    (``fail_response_too_large``: empty response saying why, marker for the
    merge worker, callback rows cleared so the lookup stops waiting, CRITICAL
    log in the worker output and the query's log list). The query behind the
    callback is resolved through the callback->query mapping, which is the
    only route back to it -- the body that would name it is what we refused.
    """
    original_query = await get_callback_query_id(callback_id, logger)
    if original_query is None:
        logger.critical(
            f"{TOO_LARGE_LOG_MARKER} callback={callback_id}: {reason}. The "
            "callback no longer maps to a query, so there is nothing to fail."
        )
        return
    query_id = original_query[0]
    query_state = await get_query_state(query_id, logger)
    if query_state is None:
        logger.critical(
            f"{TOO_LARGE_LOG_MARKER} callback={callback_id} query={query_id}: "
            f"{reason}. The query has no state row, so only the callback is "
            "dropped."
        )
        await remove_callback_id(callback_id, logger)
        return
    await fail_response_too_large(
        query_id, query_state[7], f"callback {callback_id}: {reason}", logger
    )


async def callback(
    target: ARATargetEnum,
    callback_id: str,
    request: Request,
) -> Response:
    """Handle asynchronous callback queries from subservices."""
    # Set up the query logger up front, keyed only on the callback_id we always
    # have, so the rejection / parse-error paths below can persist their logs
    # too. The requested log level lives in the body -- which those paths never
    # parse -- so leave the logger at its inherited default until we have it.
    # Unregistered, so it is freed with the request (#216).
    logger = transient_logger(f"shepherd.{callback_id}", logging.getLogger("shepherd"))
    attach_query_handler(logger)
    max_bytes = settings.callback_max_request_size_bytes
    try:
        raw = await _read_body_within_limit(
            request, max_bytes, settings.request_body_idle_timeout_sec
        )
    except BodyReadTimeout as e:
        # Not a reason to fail the query: the sender can redeliver.
        logger.warning(f"Rejecting callback {callback_id}: {e}")
        await _save_callback_error_logs(callback_id, logger)
        return JSONResponse(
            content={"detail": str(e)}, status_code=BODY_READ_TIMEOUT_CODE
        )
    if raw is None:
        # The rejection fails the whole query (see
        # _fail_query_for_oversized_callback), which also clears its callback
        # rows so the lookup worker stops waiting -- otherwise it would block
        # until its timeout, since a callback only leaves the set once
        # merge_message has processed it, which never happens for a payload
        # we refused to read.
        await _fail_query_for_oversized_callback(
            callback_id,
            f"request body exceeds the maximum allowed size of {max_bytes} "
            f"bytes (callback_max_request_size="
            f"{settings.callback_max_request_size})",
            logger,
        )
        return JSONResponse(
            content={
                "detail": (
                    f"Request body exceeds the maximum allowed size of {max_bytes} "
                    "bytes."
                )
            },
            status_code=413,
        )
    # Stored as it came, never parsed here: parsing a large message holds the
    # GIL long enough for uvicorn's supervisor to take this worker for hung and
    # kill it. merge_message parses it. The cap applies to what that has to
    # hold in memory, so a compressed body is bounded on its decompressed size.
    zstd_encoded = "zstd" in request.headers.get("content-encoding", "").lower()
    try:
        blob, payload_size = await asyncio.to_thread(
            encode_callback_body, raw, zstd_encoded, max_bytes
        )
    except DecompressedTooLargeError as e:
        await _fail_query_for_oversized_callback(
            callback_id,
            f"zstd-encoded request body decompresses past the maximum allowed "
            f"size of {max_bytes} bytes (callback_max_request_size="
            f"{settings.callback_max_request_size}): {e}",
            logger,
        )
        return JSONResponse(
            content={
                "detail": (
                    f"Request body decompresses past the maximum allowed size "
                    f"of {max_bytes} bytes."
                )
            },
            status_code=413,
        )
    except (NotAJSONObjectError, zstandard.ZstdError):
        logger.warning(f"Rejecting callback {callback_id}: invalid request body.")
        await _save_callback_error_logs(callback_id, logger)
        return JSONResponse(
            content={"detail": "Invalid request body"},
            status_code=422,
        )
    # get associated query id for this callback. Resolved before anything else
    # is logged: the level to log it at is a property of the query, and this
    # mapping is the only route back to it.
    original_query = await get_callback_query_id(callback_id, logger)
    if original_query is None:
        # No callback->query mapping, so there's no response_id to persist these
        # logs under; surface it in the console/collector at least.
        logger.warning(f"Callback {callback_id}: couldn't find original query.")
        return Response("Couldn't find original query.", 500)
    # Apply the level the client asked for. It lives in the stored query's
    # ``parameters`` -- the body we were just posted is the subservice's
    # response, which says nothing about what our client asked for (it used to
    # be read from there, which quietly meant INFO for every callback and
    # dropped a DEBUG query's logs from here on).
    level_number = await get_query_log_level(original_query[0], logger)
    logger.setLevel(level_number)
    logger.debug(f"Got original query: {original_query}")
    logger.info(f"[{callback_id}] Got back a {payload_size}-byte response.")
    query_state = await get_query_state(original_query[0], logger)
    if query_state is None:
        logger.warning(
            f"Callback {callback_id}: failed to get query state for "
            f"{original_query[0]}."
        )
        return Response("Failed to get query state.", 500)
    response_id = query_state[7]
    # save callback to redis
    logger.debug(f"Saving callback {callback_id} to redis")
    try:
        # Strict: if the payload can't be stored, the sender has to be told so
        # it redelivers. Swallowing the failure and carrying on (as this used
        # to) could still record the callback as ready once Redis was back --
        # e.g. across a Redis restart -- and merge_message would then skip it
        # as missing, silently dropping results the sender was told arrived.
        await save_encoded_message(callback_id, blob, logger, raise_on_failure=True)
    except Exception:
        logger.error(
            f"[{callback_id}] could not save callback payload after retries; "
            "asking the sender to retry delivery"
        )
        await save_logs(response_id, logger)
        return Response("Failed to save callback.", 500)
    logger.debug(f"Saved callback {callback_id} to redis")
    # Record this callback in the per-query ready index *before* enqueuing the
    # wake task, so that whichever merge_message worker picks up the wake signal
    # can drain every arrived callback for this query under one lock. Set
    # membership implies the payload above is already saved. If the record
    # can't land even after retries, tell the sender delivery failed (a 200
    # here would silently drop their results: merge workers only ever drain
    # the ready set). The payload save above is idempotent, so a redelivery
    # simply overwrites and re-records.
    try:
        await add_ready_callback(response_id, callback_id, logger)
    except Exception:
        logger.error(
            f"[{callback_id}] could not record callback as ready after "
            "retries; asking the sender to retry delivery"
        )
        await save_logs(response_id, logger)
        return Response("Failed to record callback.", 500)
    # adds otel trace to carrier for next worker
    parent_ctx = extract(json.loads(original_query[1]))
    with tracer.start_as_current_span("callback", context=parent_ctx) as span:
        span.set_attribute("callback.id", callback_id)
        span.set_attribute("callback.payload_bytes", len(raw))
        span.set_attribute("callback.decompressed_bytes", payload_size)
        span_carrier = {}
        inject(span_carrier)
        # add new task to merge callback response into original message.
        # Strict, like the two writes above: the wake task is what gets this
        # callback merged, so if it can't be queued the sender is told to
        # redeliver (the save and the ready-index add are idempotent) rather
        # than getting a 200 for results nothing will merge.
        try:
            await add_task(
                "merge_message",
                {
                    "target": target,
                    "query_id": original_query[0],
                    "response_id": response_id,
                    "callback_id": callback_id,
                    "log_level": level_number,
                    "otel": json.dumps(span_carrier),
                    "metadata": json.dumps({}),
                },
                logger,
                raise_on_failure=True,
            )
        except Exception:
            logger.error(
                f"[{callback_id}] could not queue the merge after retries; "
                "asking the sender to retry delivery"
            )
            await save_logs(response_id, logger)
            return Response("Failed to queue callback merge.", 500)
    # Persist the logs generated while handling this callback so they land in
    # the query's log list (keyed by response_id, the same key finish_query
    # reads). Without this, everything logged above -- the result count, the
    # callback/query lookups -- is dropped on return.
    await save_logs(response_id, logger)
    return Response("Callback received.", 200)


def trapi_response_url(target: Optional[str], response_id: str) -> str:
    """A URL a client can GET for the query's TRAPI Response.

    ARAX serves its stored responses at ``/arax/response/{id}`` (its own route,
    shepherd_server/aras/arax.py); every other ARA's is served by the generic
    ``/response/{id}`` route, which is mounted at the server root.
    """
    base = str(settings.server_url).rstrip("/")
    if target == ARATargetEnum.ARAX.value:
        return f"{base}/arax/response/{response_id}"
    return f"{base}/response/{response_id}"


@base_router.get("/asyncquery_status/{qid}", status_code=200)
async def query_status(
    qid: str,
):
    """Handle query status requests."""
    logger = logging.getLogger("shepherd.query_status")
    logger.setLevel(logging.INFO)
    attach_query_handler(logger)
    try:
        # Unreachable must not read as "not found": a client told 404 stops
        # asking about a query that may be running fine.
        query_state = await get_query_state(qid, logger, raise_on_unavailable=True)
    except DatabaseUnavailableError:
        return JSONResponse(
            content={"error": "Query state temporarily unavailable"},
            status_code=503,
        )
    if query_state is None:
        return JSONResponse(content={"error": "Not found"}, status_code=404)

    target = query_state[5]
    response_id = query_state[7]
    state = query_state[9]
    status = query_state[10]
    description = query_state[11]
    logs = await get_logs(response_id, logger) if response_id else []

    if state not in TERMINAL_QUERY_STATES:
        # Shepherd doesn't track a separate running state: a query is in the
        # pipeline from the moment it is accepted until it finishes.
        trapi_status = "Running"
        default_description = "Query is currently running."
    elif status == OK_QUERY_STATUS:
        trapi_status = "Completed"
        default_description = "Query has finished."
    else:
        # The query reached the end of the line with something other than OK
        # (ERROR from a failed operation, TIMEOUT, ABANDONED). Previously this
        # endpoint answered "Queued" for every query it was ever asked about,
        # so a failed query and a healthy one looked exactly alike here.
        trapi_status = "Failed"
        default_description = f"Query finished with status {status}."

    description = description or default_description
    if not logs:
        # TRAPI 2.0: logs has minItems 1. As upstream ARAX's tracker does
        # (trapi2.0 1770d452), report the status itself as an INFO entry.
        logs = [
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "level": "INFO",
                "message": description,
            }
        ]
    content = {
        "status": trapi_status,
        "description": description,
        "logs": logs,
    }
    if response_id:
        content["response_url"] = trapi_response_url(target, response_id)
    return ORJSONResponse(content=content)


@base_router.get("/response/{query_id}", status_code=200)
async def get_query_response(
    query_id: str,
):
    """Get a query response."""
    level_number = logging.INFO
    logger = logging.getLogger("shepherd.get_query")
    logger.setLevel(level_number)
    attach_query_handler(logger)
    try:
        # The stored bytes, not a decoded tree: decoding and re-encoding a
        # multi-hundred-MB response held the event loop for every other
        # request (C3-10). The envelope goes around them as finish_query's
        # delivery does.
        stored = await get_message(query_id, logger, raw=True)
    except KeyError:
        # Gone from Redis: serve the copy finish_query archived, which
        # outlives it and carries its own query and logs
        # (shepherd_utils/response_archive.py).
        archive = await response_archive.load_archive(query_id, logger)
        if archive is None:
            return JSONResponse(content={"error": "Not found"}, status_code=404)
        stored, logs = archive.response, archive.logs
        parameters = dict(query_parameters(archive.query))
        del archive
    else:
        logs = await get_logs(query_id, logger)
        # A stored response carries no parameters (save_response); the ones
        # to repeat are its query's.
        parameters = await get_response_query_parameters(query_id, logger)
    body = wrap_stored_response(stored, {"parameters": parameters}, logs)
    del stored
    return Response(content=body, media_type="application/json")
