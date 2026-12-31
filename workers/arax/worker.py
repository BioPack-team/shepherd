"""ARAX entry module.

A query takes one of two paths, picked by its ``parameters.arax_internal``
(``true`` or ``false``), or by ``settings.arax_internal_default``
(``ARAX_INTERNAL_DEFAULT``, false unless set) when it doesn't say:

- Legacy (``false``): it is POSTed to the remote ARAX service at
  ``settings.arax_url`` and ARAX's TRAPI response is saved as the answer.
- Internal (``true``): it runs through ARAX's query pipeline in-process (DEC-14 in docs/ARAX_PORT_BASELINE.md): the ported
  library in ``shepherd_utils/arax/`` interprets the query graph (or the ARAXi
  operations / TRAPI workflow), runs the resulting plan -- Expand against
  Retriever, overlays, filters, Resultify with ARAX's ranker, Infer, Connect --
  and applies the ResultTransformer, exactly as ARAX's own ``/query`` does.

TRAPI pathfinder queries (``query_graph.paths``) still go to the
``arax.pathfinder`` worker (DEC-7).

Tracing: the query runs in a pool child, which continues the task's trace
from a carrier the parent injects (``setup_pool_child_tracer``). The child's
``arax.query`` span holds ``arax.load_query``, ARAX's own steps -- one span
per ARAXi action, per KP Expand queried, and the HTTP calls beneath them
(``shepherd_utils.arax_tracing``) -- and ``arax.save_response``.

Pool children are prewarmed (``pool_prewarm``): each one sets up tracing and
imports the ARAX library when the pool is built, not on a query's critical
path. A child that still starts cold (prewarm off, or a replacement after
``max_tasks_per_child`` recycling or a pool rebuild) records its startup as an
``arax.pool.child_startup`` span beside ``arax.query``, and every
``arax.query`` says whether its child was cold.
"""

import asyncio
import contextlib
import gc
import json
import logging
import multiprocessing
import os
import random
import time
import uuid
from datetime import datetime

import httpx
import orjson
from opentelemetry.propagate import extract, inject
from opentelemetry.trace import Status, StatusCode, get_current_span

from shepherd_utils import (
    arax_experiments,
    arax_normalization,
    arax_xcrg_patches,
    process_usage,
)
from shepherd_utils.arax_progress import finish_progress, push_progress
from shepherd_utils.arax_tracing import instrument_arax
from shepherd_utils.config import settings
from shepherd_utils.cpu import resolve_pool_workers
from shepherd_utils.data_download import (
    ARAX_COHD,
    ARAX_CURIE_TO_PMIDS,
    ARAX_EXPLAINABLE_DTD,
    ARAX_FDA_APPROVED_DRUGS,
    ARAX_XCRG_TF_EDGES,
    arax_biolink_cache_path,
    arax_db_path,
    copy_to_local_disk,
    ensure_arax_dbs,
    ensure_arax_pathfinder_dbs,
)
from shepherd_utils.db import (
    _get_sync_data_db,
    _set_unless_sealed_sync,
    compress_blob,
    get_message,
    get_message_sync,
    save_logs,
    save_response,
    save_response_sync,
)
from shepherd_utils.inject_shepherd_arax_provenance import (
    add_shepherd_arax_to_edge_sources,
)
from shepherd_utils.logger import get_query_handler, get_worker_logger
from shepherd_utils.otel import setup_pool_child_tracer, setup_tracer
from shepherd_utils.process_pool import ProcessPoolManager, gc_paused
from shepherd_utils.shared import run_task_lifecycle, run_poll_loop
from shepherd_utils.task_deadline import get_deadline
from shepherd_utils.trapi import (
    normalize_query_graph,
    prepare_stored_response,
    query_parameters,
)

# Queue name
STREAM = "arax"
GROUP = "consumer"
CONSUMER = str(uuid.uuid4())[:8]
TASK_LIMIT = 10
tracer = setup_tracer(STREAM)
LOGGER = get_worker_logger(STREAM)
# The data files ARAX's actions read (DEC-6). curie_ngd and the tier0 overlay
# sqlite (FET, Connect) are the pathfinder's, fetched by
# ensure_arax_pathfinder_dbs; autocomplete is only used by the UI API.
ARAX_WORKER_DBS = (
    ARAX_CURIE_TO_PMIDS,
    ARAX_EXPLAINABLE_DTD,
    ARAX_FDA_APPROVED_DRUGS,
    ARAX_COHD,
)
# This process's pool-child setup (done once, by the warmup or the first task)
# and the number of tasks it has run
_child_startup: dict = {}
_child_tasks = 0
# Used when ARAX produced a response that can't be returned at all. ARAX's
# /query fails the same way (its child process dies serializing it).
INTERNAL_ERROR = 500
# The legacy path: how long to wait on the remote ARAX service
ARAX_TIMEOUT = 300
# How much of a failing ARAX response body goes into the error. The body of a
# non-2xx can be an arbitrarily large HTML error page, and this string ends up
# in the query's logs, so keep only the head of it.
ERROR_BODY_BYTES = 500
# Used when the remote ARAX service never answered at all, so there is no status
# code of its own to pass on: we are a gateway in front of it.
BAD_GATEWAY = 502
GATEWAY_TIMEOUT = 504
# The legacy path: a gateway error or a dropped connection is often a moment of
# overload in front of ARAX, so the call gets a few more tries (see retry_delay)
ARAX_RETRY_STATUS_CODES = frozenset({BAD_GATEWAY, 503, GATEWAY_TIMEOUT})
ARAX_RETRY_ERRORS = (httpx.NetworkError, httpx.RemoteProtocolError)
ARAX_MAX_ATTEMPTS = 5
ARAX_RETRY_DELAY = 5


class ARAXServiceError(Exception):
    """ARAX did not produce a successful TRAPI response.

    Carries ARAX's HTTP status code (the one its ``/query`` would have answered
    with), so it reaches the task span as ``arax.status_code``, the query's logs
    via ``run_task_lifecycle``, and the caller. ``retryable`` says whether
    another try could go differently.
    """

    def __init__(self, message: str, status_code: int, retryable: bool = False):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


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


def uses_internal_workers(query: dict) -> bool:
    """Whether the query runs on Shepherd's in-process ARAX rather than the
    remote ARAX service.

    The query's own ``parameters.arax_internal`` decides when it is a boolean;
    otherwise ``settings.arax_internal_default`` does.
    """
    requested = query_parameters(query).get("arax_internal")
    if isinstance(requested, bool):
        return requested
    return settings.arax_internal_default


def default_submitter() -> str:
    return "infores:shepherd-arax:{maturity}@{location}@{url}".format(
        maturity=settings.server_maturity,
        location=settings.server_location,
        url=settings.server_url,
    )


def run_arax(query: dict, response_id: str) -> tuple[dict, int]:
    """Answer ``query`` the way ARAX's non-streaming ``/query`` does.

    That is ``ARAXQuery().query_return_message(query)``, then ``to_dict()`` of
    the envelope with its ``http_status`` added (ARAX's
    ``_run_query_and_return_json_generator_nonstream``). The response is stored
    under ``response_id``, which becomes its ``envelope.id`` (DEC-3).

    Returns ``(response, http_status)``.
    """
    # Imported here, not at module level: the library is only needed in the
    # pool children that run queries.
    from shepherd_utils.arax.ARAX_query import ARAXQuery

    if "submitter" not in query:
        query["submitter"] = default_submitter()
    envelope = ARAXQuery(response_id=response_id).query_return_message(query)
    envelope_dict = envelope.to_dict()
    http_status = getattr(envelope, "http_status", 200)
    envelope_dict["http_status"] = http_status
    return envelope_dict, http_status


def run_arax_stream(query: dict, response_id: str) -> tuple[dict, int]:
    """Answer a ``stream_progress`` query the way ARAX's streaming ``/query`` does.

    ARAX's ``query_return_stream`` yields NDJSON lines: log entries, the
    ``{pid, authorization}`` token, ``query_plan`` updates and heartbeats, and
    last the response envelope. Every line but the last is relayed to the
    server as it is yielded (``shepherd_utils.arax_progress``); the envelope is
    returned to be saved as the response.

    Returns ``(response, http_status)``. ARAX's stream itself is always HTTP
    200; the status returned is the one its non-streaming ``/query`` would have
    answered with, so the Shepherd query's outcome is the same either way.
    """
    from shepherd_utils.arax.ARAX_query import ARAXQuery

    if "submitter" not in query:
        query["submitter"] = default_submitter()
    araxq = ARAXQuery(response_id=response_id)
    last = None
    for line in araxq.query_return_stream(query):
        if last is not None:
            push_progress(response_id, last)
        last = line
    if last is None:
        # ARAX's stream checks whether the query thread is already done before
        # its loop, so a query that finishes first (an input error, say)
        # streams nothing at all, not even the envelope. The query did run;
        # its envelope is the response, finished as the stream would have.
        response = araxq.response
        response.status = response.status.replace("DONE,", "")
        if response.envelope.status == "OK":
            response.envelope.status = "Success"
        return response.envelope.to_dict(), getattr(response, "http_status", 200)
    envelope = json.loads(last)
    return envelope, getattr(araxq.response, "http_status", 200)


def body_head(response: httpx.Response) -> str:
    """The first ``ERROR_BODY_BYTES`` of a response body, for an error message."""
    try:
        body = response.content[:ERROR_BODY_BYTES]
    except Exception:
        # Body not readable (streamed/closed response) -- the status code is
        # still worth reporting on its own.
        return ""
    if not body:
        return ""
    return f": {body.decode('utf-8', 'replace')}"


def retry_delay(attempt: int, deadline: float | None) -> float | None:
    """Seconds to wait after failed try ``attempt``, or None to give up.

    The wait doubles each time, plus up to half of it again at random, so
    queries that failed together don't all come back together. There is no
    retry once the tries are used up, or when the wait alone would reach the
    query's deadline.
    """
    if attempt >= ARAX_MAX_ATTEMPTS:
        return None
    delay = ARAX_RETRY_DELAY * 2 ** (attempt - 1)
    delay += random.uniform(0, delay / 2)
    if deadline is not None and time.time() + delay >= deadline:
        return None
    return delay


async def call_arax(
    message: dict, logger: logging.Logger, deadline: float | None = None
) -> dict:
    """POST the query to the remote ARAX service and return its TRAPI response.

    Raises ``ARAXServiceError`` -- carrying ARAX's own status code -- for
    anything that isn't a parseable 2xx, so the code reaches the span, the
    query's logs and the response instead of being logged and dropped.

    A gateway error or a dropped connection is retried with backoff (see
    ``retry_delay``), and a retry is cut off at the query's ``deadline``:
    nobody is waiting for its answer after that.
    """
    # The remote call is always non-streaming: Shepherd relays nothing from it,
    # and a streamed body is NDJSON rather than a TRAPI response.
    message = {k: v for k, v in message.items() if k != "stream_progress"}
    if "submitter" not in message:
        message["submitter"] = default_submitter()
    url = settings.arax_url
    span = get_current_span()
    attempt = 1
    while True:
        span.set_attribute("arax.attempts", attempt)
        time_left = None
        if attempt > 1 and deadline is not None:
            time_left = deadline - time.time()
        try:
            async with asyncio.timeout(time_left):
                return await post_to_arax(message, url, logger)
        except TimeoutError as e:
            # post_to_arax turns its own errors into ARAXServiceError, so this
            # is the deadline above
            span.set_attribute("arax.status_code", GATEWAY_TIMEOUT)
            raise ARAXServiceError(
                f"ARAX service at {url} did not respond before the query's "
                f"deadline (gave up after {attempt} attempts)",
                GATEWAY_TIMEOUT,
            ) from e
        except ARAXServiceError as e:
            delay = retry_delay(attempt, deadline) if e.retryable else None
            if delay is None:
                if attempt == 1:
                    raise
                raise ARAXServiceError(
                    f"{e} (gave up after {attempt} attempts)", e.status_code
                ) from e
            logger.warning(
                f"ARAX attempt {attempt} of {ARAX_MAX_ATTEMPTS} failed, "
                f"retrying in {delay:.0f}s: {e}"
            )
        await asyncio.sleep(delay)
        attempt += 1


async def post_to_arax(message: dict, url: str, logger: logging.Logger) -> dict:
    """One try at the remote ARAX service; see ``call_arax``."""
    logger.info(f"Sending the query to the ARAX service at {url}")
    span = get_current_span()
    try:
        async with httpx.AsyncClient(timeout=ARAX_TIMEOUT) as client:
            response = await client.post(url, json=message)
    except httpx.TimeoutException as e:
        span.set_attribute("arax.status_code", GATEWAY_TIMEOUT)
        raise ARAXServiceError(
            f"ARAX service at {url} did not respond within "
            f"{ARAX_TIMEOUT}s: {type(e).__name__}",
            GATEWAY_TIMEOUT,
        ) from e
    except Exception as e:
        # httpx reports connect failures, TLS errors and protocol errors as
        # distinct classes, several of which stringify to an empty message --
        # hence the type name alongside the message.
        span.set_attribute("arax.status_code", BAD_GATEWAY)
        raise ARAXServiceError(
            f"Error occurred calling ARAX service at {url}: "
            f"{type(e).__name__}: {e}",
            BAD_GATEWAY,
            retryable=isinstance(e, ARAX_RETRY_ERRORS),
        ) from e

    status_code = response.status_code
    span.set_attribute("arax.status_code", status_code)
    logger.info(f"Status Code from ARAX response: {status_code}")
    if not response.is_success:
        raise ARAXServiceError(
            f"ARAX service at {url} returned HTTP {status_code}{body_head(response)}",
            status_code,
            retryable=status_code in ARAX_RETRY_STATUS_CODES,
        )
    try:
        result = response.json()
    except Exception as e:
        # A 2xx whose body isn't TRAPI JSON is still a failed lookup, and
        # ARAX's status code is the most useful thing we know about it.
        raise ARAXServiceError(
            f"ARAX service at {url} returned HTTP {status_code} "
            f"with a body that could not be parsed as JSON: {e}",
            status_code,
        ) from e
    if not isinstance(result, dict):
        raise ARAXServiceError(
            f"ARAX service at {url} returned HTTP {status_code} "
            "with a body that is not a TRAPI response",
            BAD_GATEWAY,
        )
    return result


async def run_legacy_arax(
    message: dict,
    response_id: str,
    logger: logging.Logger,
    deadline: float | None = None,
) -> None:
    """The legacy path: answer the query with the remote ARAX service."""
    try:
        try:
            result = await call_arax(message, logger, deadline)
        except ARAXServiceError as e:
            # Leave the caller a TRAPI response that says what happened before
            # letting the failure reach run_task_lifecycle, which routes the
            # query to finish_query with an ERROR status.
            await save_response(response_id, error_response(message, e), logger)
            raise
        await save_arax_logs(response_id, arax_log_entries(result), logger)
        await save_response(
            response_id, add_shepherd_arax_to_edge_sources(result), logger
        )
    finally:
        if message.get("stream_progress"):
            # Nothing is relayed on this path; end the stream so a streaming
            # client gets the response as soon as the query finishes.
            await asyncio.to_thread(finish_progress, response_id)


def error_response(message: dict, error: ARAXServiceError) -> dict:
    """A TRAPI response reporting that ARAX could not return one.

    ``status``/``description`` are TRAPI Response fields, so the status code
    lands somewhere the caller already parses rather than only in the logs. The
    query graph is carried over and the result containers are emptied, so what
    comes back is still a valid TRAPI 2.0 response for the query that was asked
    (no query graph at all rather than an invalid empty one).
    """
    response_message = {
        "knowledge_graph": {"nodes": {}, "edges": {}},
        "results": [],
    }
    query_graph = None
    if isinstance(message.get("message"), dict):
        query_graph = message["message"].get("query_graph")
    if isinstance(query_graph, dict) and query_graph:
        normalize_query_graph(query_graph)
        response_message = {"query_graph": query_graph, **response_message}
    return {
        "message": response_message,
        "status": "Error",
        "description": f"[HTTP {error.status_code}] {error}",
    }


def arax_log_entries(response: dict) -> list:
    """Take ARAX's log off its response, as TRAPI 2.0 LogEntries.

    A stored response carries no ``logs`` (``save_response``): a query's logs
    live in Shepherd's log store and are added when the response is delivered.
    So ARAX's log -- part of its response, and what ARAX's UI shows -- goes
    there too, in ARAX's order. Null members (ARAX's ``code: None``) are
    dropped; 2.0 has no nulls.
    """
    logs = response.pop("logs", None) or []
    return [
        {k: v for k, v in entry.items() if v is not None}
        for entry in logs
        if isinstance(entry, dict)
    ]


def _process_started_ns() -> int | None:
    """When this process started (epoch ns, ~10 ms resolution), from /proc.

    That is when the pool spawned it, so a span from here covers interpreter
    start-up and the spawn's re-import of this module too. None off Linux.
    """
    try:
        with open("/proc/self/stat") as f:
            # field 22, starttime (clock ticks after boot); the command name
            # (field 2) is parenthesized and may contain spaces
            start_ticks = int(f.read().rsplit(")", 1)[1].split()[19])
        with open("/proc/uptime") as f:
            uptime = float(f.read().split()[0])
        age = uptime - start_ticks / os.sysconf("SC_CLK_TCK")
        return time.time_ns() - int(max(0.0, age) * 1e9)
    except (OSError, ValueError, IndexError):
        return None


def prepare_pool_child(prewarmed: bool = False) -> bool:
    """Set up a pool child to run queries: its tracer, and the ARAX library
    (imported by ``instrument_arax``), which takes seconds on a cold start.

    Runs once per process; returns whether this call did the work. The
    timings are kept for the first query's ``arax.pool.child_startup`` span.
    """
    if _child_startup:
        return False
    process_started_ns = _process_started_ns()
    setup_started_ns = time.time_ns()
    setup_pool_child_tracer(STREAM)
    tracer_ready_ns = time.time_ns()
    instrument_arax(http_clients=settings.otel_enabled)
    _child_startup.update(
        process_started_ns=process_started_ns or setup_started_ns,
        setup_started_ns=setup_started_ns,
        tracer_ready_ns=tracer_ready_ns,
        arax_ready_ns=time.time_ns(),
        prewarmed=prewarmed,
    )
    return True


def warm_query_checks() -> None:
    """Load what checking a child's first query otherwise loads: the Biolink
    model's qualifiers (a YAML parse), and the NodeSynonymizer's and xCRG's
    Biolink toolkits (another each, and a download). About two seconds."""
    from types import SimpleNamespace

    from xcrg import Stub_Reporter, biolink

    from shepherd_utils.arax import ARAX_query
    from shepherd_utils.arax.NodeSynonymizer import node_synonymizer

    node_synonymizer.get_bmt_toolkit()
    ARAX_query._get_valid_biolink_predicates()
    ARAX_query._get_valid_biolink_qualifier_types()
    biolink.get_bmt_toolkit(SimpleNamespace(reporter=Stub_Reporter()))
    biolink.get_valid_aspect_qualifiers()


def _warm_pool_child() -> None:
    """Pool prewarm hook (``ProcessPoolManager(warmup=...)``)."""
    try:
        prepare_pool_child(prewarmed=True)
        warm_query_checks()
    except Exception as e:
        # The first query then does the setup, and its trace shows it
        logging.warning(f"arax pool child warmup failed: {type(e).__name__}: {e}")
        return
    startup = _child_startup
    logging.info(
        "arax pool child ready in "
        f"{(startup['arax_ready_ns'] - startup['process_started_ns']) / 1e9:.1f}s "
        f"(ARAX import {(startup['arax_ready_ns'] - startup['tracer_ready_ns']) / 1e9:.1f}s)"
    )


def _record_child_startup(parent_ctx) -> None:
    """A cold child's startup, as a span beside ``arax.query``: it accounts for
    the part of ``arax.pool.wait_ms`` the query spent waiting on the child."""
    startup = _child_startup
    span = tracer.start_span(
        "arax.pool.child_startup",
        context=parent_ctx,
        start_time=startup["process_started_ns"],
    )
    ms = 1e6
    span.set_attribute("arax.pool.child_pid", os.getpid())
    span.set_attribute(
        "arax.pool.spawn_and_import_ms",
        (startup["setup_started_ns"] - startup["process_started_ns"]) / ms,
    )
    span.set_attribute(
        "arax.pool.tracer_setup_ms",
        (startup["tracer_ready_ns"] - startup["setup_started_ns"]) / ms,
    )
    span.set_attribute(
        "arax.pool.arax_import_ms",
        (startup["arax_ready_ns"] - startup["tracer_ready_ns"]) / ms,
    )
    span.add_event("worker module imported", timestamp=startup["setup_started_ns"])
    span.add_event("tracer ready", timestamp=startup["tracer_ready_ns"])
    span.end(end_time=startup["arax_ready_ns"])


def _set_pool_attributes(span, cold: bool) -> None:
    span.set_attribute("arax.pool.child_cold", cold)
    span.set_attribute(
        "arax.pool.child_prewarmed", bool(_child_startup.get("prewarmed"))
    )
    span.set_attribute("arax.pool.child_task_number", _child_tasks)
    span.set_attribute("arax.pool.child_pid", os.getpid())


def arax_query_task(
    query_id: str,
    response_id: str,
    otel_carrier: dict | None = None,
    submitted_at: float | None = None,
) -> dict:
    """Process-pool entrypoint: load the query, run ARAX, save the response.

    Only ids cross the process boundary; the query and the (potentially large)
    response are read and written in the child, which also keeps ARAX's work
    off the parent's event loop. Returns a small summary for the parent.

    ARAX's own error responses (validation errors, a failed action) are saved
    as ARAX returns them -- a TRAPI response with ARAX's status, description
    and log -- and reported with ARAX's HTTP status.

    The response is saved in Shepherd's stored form (``save_response_sync``:
    no delivery envelope, pruned to 2.0's no-null / no-empty rules); ARAX's log
    comes back in the summary (``logs``) for the parent to put in the query's
    log store.

    ``otel_carrier`` is the parent's span context: the query's spans start
    under it. ``submitted_at`` (``time.time()`` in the parent) gives the time
    the task waited for a free pool child.
    """
    global _child_tasks
    cold = prepare_pool_child()
    _child_tasks += 1
    # A spawned pool child, not the worker itself (which runs the task on a
    # thread when it has no pool)
    in_pool_child = multiprocessing.parent_process() is not None
    parent_ctx = extract(otel_carrier) if otel_carrier else None
    if cold and in_pool_child:
        _record_child_startup(parent_ctx)
    with tracer.start_as_current_span("arax.query", context=parent_ctx) as span:
        span.set_attribute("arax.response_id", response_id)
        if in_pool_child:
            _set_pool_attributes(span, cold)
        if submitted_at is not None:
            span.set_attribute(
                "arax.pool.wait_ms", max(0.0, (time.time() - submitted_at) * 1000)
            )
        with tracer.start_as_current_span("arax.load_query"):
            query = get_message_sync(query_id)
        _set_query_attributes(span, query)
        response = None
        arax_xcrg_patches.reset()
        usage = process_usage.snapshot()
        try:
            # A pool child runs one query at a time, so it can go without the
            # cyclic garbage collector until the response is saved
            with gc_paused() if in_pool_child else contextlib.nullcontext():
                with arax_normalization.query_mode(query) as normalization:
                    span.set_attribute("arax.node_normalization", normalization)
                    if not query.get("stream_progress"):
                        response, http_status = run_arax(query, response_id)
                    else:
                        try:
                            response, http_status = run_arax_stream(query, response_id)
                        except BaseException:
                            # So a streaming client stops waiting
                            finish_progress(response_id)
                            raise
                    add_normalization_report(
                        span, response, arax_normalization.report()
                    )
                try:
                    summary = _save_arax_response(
                        query, response_id, response, http_status
                    )
                finally:
                    if query.get("stream_progress"):
                        finish_progress(response_id)
        finally:
            del response
            if in_pool_child:
                span.set_attribute("arax.gc.deferred_collect_ms", collect_garbage())
            for key, value in arax_xcrg_patches.stats().items():
                span.set_attribute(key, value)
            # Computing or waiting: this process's CPU time against the wall
            # time, and what its container was kept waiting for
            for key, value in process_usage.since(usage).items():
                span.set_attribute(f"arax.process.{key}", value)
        _set_summary_attributes(span, summary)
        return summary


def collect_garbage() -> float:
    """Free the cyclic garbage a query left while the collector was off (also
    after a failed query). Returns the milliseconds it took.

    The ARAX objects a query builds are millions of containers, and every
    collection during the query walks them all to find next to nothing:
    reference counting frees them as they go. One collection afterwards, with
    the response gone, takes what cycles there were. What survives it is what
    the child keeps between queries (modules, ARAX's caches), so it is frozen:
    the next collection doesn't walk it again.
    """
    started = time.perf_counter()
    gc.collect()
    gc.freeze()
    return (time.perf_counter() - started) * 1000


def add_normalization_report(span, response: dict, report: dict | None) -> None:
    """Record the query's Node Normalizer lookups when it ran in off or compare
    mode (``shepherd_utils.arax_normalization``): totals on the span, and the
    whole report as an INFO log entry of the response (code
    ``NodeNormalizationComparison``), so it is kept with the answer.
    """
    if report is None:
        return
    for key, value in report["totals"].items():
        span.set_attribute(f"arax.node_normalization.{key}", value)
    if report["mode"] in ("off", "query_nodes"):
        summary = (
            f"Node normalization {report['mode']}: {report['totals']['curies']} "
            f"CURIEs in {report['totals']['calls']} lookups taken as already "
            f"normalized, {report['totals']['asked_curies']} in "
            f"{report['totals']['asked_calls']} asked of the Node Normalizer"
        )
    else:
        summary = (
            "Node normalization compared: where taking CURIEs as already "
            "normalized would differ"
        )
    response.setdefault("logs", []).append(
        {
            "timestamp": datetime.now().astimezone().isoformat(),
            "level": "INFO",
            "code": arax_normalization.LOG_CODE,
            "message": f"{summary}: {json.dumps(report, sort_keys=True)}",
        }
    )


def _set_query_attributes(span, query: dict) -> None:
    """What was asked: the query graph's shape, or the ARAXi / workflow plan."""
    span.set_attribute("arax.stream_progress", bool(query.get("stream_progress")))
    message = query.get("message")
    query_graph = message.get("query_graph") if isinstance(message, dict) else None
    if isinstance(query_graph, dict):
        span.set_attribute("arax.qgraph.nodes", len(query_graph.get("nodes") or {}))
        span.set_attribute("arax.qgraph.edges", len(query_graph.get("edges") or {}))
        knowledge_types = sorted(
            {
                str(qedge.get("knowledge_type") or "lookup")
                for qedge in (query_graph.get("edges") or {}).values()
                if isinstance(qedge, dict)
            }
        )
        if knowledge_types:
            span.set_attribute("arax.qgraph.knowledge_types", knowledge_types)
    operations = query.get("operations")
    if isinstance(operations, dict) and operations.get("actions"):
        span.set_attribute("arax.araxi.n_commands", len(operations["actions"]))
    workflow = query.get("workflow")
    if isinstance(workflow, list) and workflow:
        span.set_attribute(
            "arax.workflow",
            [str(op.get("id")) for op in workflow if isinstance(op, dict)],
        )
    if query.get("submitter"):
        span.set_attribute("arax.submitter", str(query["submitter"]))


def _set_summary_attributes(span, summary: dict) -> None:
    """How it went: ARAX's status and the size of what was saved."""
    http_status = summary["http_status"]
    span.set_attribute("arax.status_code", http_status)
    for key in ("status", "n_results"):
        if summary.get(key) is not None:
            span.set_attribute(f"arax.{key}", summary[key])
    if not 200 <= http_status < 300:
        span.set_status(
            Status(
                StatusCode.ERROR,
                str(summary.get("error") or summary.get("description") or ""),
            )
        )


def _save_arax_response(
    query: dict, response_id: str, response: dict, http_status: int
) -> dict:
    """Save ARAX's response (or an error response) and summarize it."""
    with tracer.start_as_current_span("arax.save_response") as span:
        summary = _save_and_summarize(query, response_id, response, http_status)
        for key in ("n_results", "n_kg_nodes", "n_kg_edges", "response_bytes"):
            if summary.get(key) is not None:
                span.set_attribute(f"arax.{key}", summary[key])
        return summary


# How a null in serialized JSON starts (a string may hold one of these too)
_JSON_NULLS = (b":null", b",null", b"[null")


def encode_fast(response: dict, http_status: int):
    """EXPERIMENT ``fast_save``: (the response's stored blob, its size before
    compression, ARAX's log entries) from one pass of orjson, or None when
    ARAX's own serialization has to decide.

    orjson writes numpy numbers as json does, and NaN as null. TRAPI 2.0 has
    no nulls, so a response without one had no NaN. ``query_options`` isn't
    TRAPI: its query plan has nulls, so json checks that (small) part for NaN,
    and only the nulls it has are allowed.
    """
    allowed = 0
    if response.get("query_options") is not None:
        try:
            options = json.dumps(
                response["query_options"], allow_nan=False, separators=(",", ":")
            ).encode()
        except (ValueError, TypeError):
            return None
        allowed = sum(map(options.count, _JSON_NULLS))
    logs = arax_log_entries(response)
    if 200 <= http_status < 300:
        response = add_shepherd_arax_to_edge_sources(response)
    prepare_stored_response(response)
    to_store = response
    if response.get("query_options") is not None:
        to_store = {**response, "query_options": orjson.Fragment(options)}
    try:
        data = orjson.dumps(
            to_store, option=orjson.OPT_SERIALIZE_NUMPY | orjson.OPT_NON_STR_KEYS
        )
    except TypeError:
        data = None
    if data is None or sum(map(data.count, _JSON_NULLS)) != allowed:
        response["logs"] = logs
        return None
    return compress_blob(data), len(data), logs


def _save_and_summarize(
    query: dict, response_id: str, response: dict, http_status: int
) -> dict:
    if arax_experiments.on("fast_save"):
        status, description = response.get("status"), response.get("description")
        encoded = encode_fast(response, http_status)
        if encoded is not None:
            blob, size, logs = encoded
            _set_unless_sealed_sync(response_id, blob)
            message = response.get("message") or {}
            graph = message.get("knowledge_graph") or {}
            return {
                "http_status": http_status,
                "status": status,
                "description": description,
                "n_results": len(message.get("results") or []),
                "n_kg_nodes": len(graph.get("nodes") or {}),
                "n_kg_edges": len(graph.get("edges") or {}),
                "response_bytes": size,
                "logs": logs,
            }
    try:
        # ARAX serializes with the stdlib json and allow_nan=False, and fails
        # the request on NaN. Saving what that produces also turns the numpy
        # floats some actions put in attributes (e.g. Infer's pandas scores;
        # json writes them as floats) into plain floats, which Shepherd's
        # store (orjson) would otherwise reject.
        serialized = json.dumps(response, allow_nan=False)
        response = json.loads(serialized)
    except (ValueError, TypeError) as e:
        error = ARAXServiceError(
            f"ARAX's response could not be serialized to JSON: {e}", INTERNAL_ERROR
        )
        save_response_sync(response_id, error_response(query, error))
        return {"http_status": INTERNAL_ERROR, "error": str(error), "logs": []}
    logs = arax_log_entries(response)
    if 200 <= http_status < 300:
        response = add_shepherd_arax_to_edge_sources(response)
    save_response_sync(response_id, response)
    response_message = response.get("message") or {}
    knowledge_graph = response_message.get("knowledge_graph") or {}
    return {
        "http_status": http_status,
        "status": response.get("status"),
        "description": response.get("description"),
        "n_results": len(response_message.get("results") or []),
        "n_kg_nodes": len(knowledge_graph.get("nodes") or {}),
        "n_kg_edges": len(knowledge_graph.get("edges") or {}),
        "response_bytes": len(serialized),
        "logs": logs,
    }


async def save_arax_logs(
    response_id: str, entries: list, logger: logging.Logger
) -> None:
    """Put ARAX's log entries in the query's log store, now.

    They join the task logger's queue (as a pool child's records do) and are
    flushed straight away rather than when the task wraps up: the next
    operation is queued before that flush, and the response is delivered with
    whatever the store holds by then.
    """
    handler = get_query_handler(logger)
    # The query's parameters.log_level is the task logger's level; ARAX's own
    # entries honour it as Shepherd's records do (TRAPI 2.0: the least critical
    # level of logs to return)
    level = logger.getEffectiveLevel()
    entries = [entry for entry in entries if log_entry_level(entry) >= level]
    if not entries or handler is None:
        return
    handler.ingest(entries)
    await save_logs(response_id, logger)


def log_entry_level(entry: dict) -> int:
    """A LogEntry's level as a logging level number (an unknown level is kept)."""
    level = logging.getLevelName(str(entry.get("level") or "").upper())
    return level if isinstance(level, int) else logging.CRITICAL


async def arax(task, logger: logging.Logger, loop=None, pool=None):
    query_id = task[1]["query_id"]
    logger.info(f"Getting message from db for query id {query_id}")
    message = await get_message(query_id, logger)
    span = get_current_span()
    if is_pathfinder_query(message):
        span.set_attribute("arax.routed_to", "arax.pathfinder")
        task[1]["workflow"] = json.dumps([{"id": "arax.pathfinder"}])
        return
    response_id = task[1]["response_id"]
    if not uses_internal_workers(message):
        span.set_attribute("arax.path", "legacy")
        await run_legacy_arax(message, response_id, logger, get_deadline(task[1]))
        task[1]["workflow"] = json.dumps([{"id": "arax"}])
        return
    span.set_attribute("arax.path", "internal")
    loop = loop or asyncio.get_running_loop()
    # The pool child continues this trace under the current task span
    carrier: dict = {}
    inject(carrier)
    args = (query_id, response_id, carrier, time.time())
    if pool is None:
        summary = await loop.run_in_executor(None, arax_query_task, *args)
    else:
        # Held no longer than the query can use the answer (#245).
        summary = await pool.run_within_budget(
            loop, task[1], "ARAX", arax_query_task, *args
        )
    http_status = summary["http_status"]
    span.set_attribute("arax.status_code", http_status)
    if summary.get("n_results") is not None:
        span.set_attribute("arax.n_results", summary["n_results"])
    await save_arax_logs(response_id, summary.get("logs") or [], logger)
    if "error" in summary:
        raise ARAXServiceError(summary["error"], http_status)
    logger.info(
        f"ARAX finished with HTTP {http_status}, status {summary['status']}: "
        f"{summary['description']} ({summary['n_results']} results)"
    )
    if not 200 <= http_status < 300:
        # Let run_task_lifecycle record it and route the query to finish_query
        # with an ERROR status; ARAX's own response (with its log) is saved.
        raise ARAXServiceError(
            f"ARAX returned HTTP {http_status} ({summary['status']}): "
            f"{summary['description']}",
            http_status,
        )
    task[1]["workflow"] = json.dumps([{"id": "arax"}])


async def process_task(task, parent_ctx, logger: logging.Logger, limiter, loop, pool):
    """Process a given task and ACK in redis."""

    async def _run(task, logger):
        await arax(task, logger, loop, pool)

    await run_task_lifecycle(STREAM, GROUP, task, parent_ctx, logger, limiter, _run)


def warm_biolink_cache(logger: logging.Logger) -> None:
    """Build ARAX's Biolink lookup map before the first query does.

    BiolinkHelper caches the map in ``arax_biolink_cache_path()`` (on the
    mounted ``arax_dbs`` volume by default, so it survives restarts)
    (downloading the Biolink model YAML on a cold cache) and builds it on first
    use, which otherwise lands on the first query after each container start.
    The pool children read the same cached files. A failure only logs: the
    first query then builds it, as before.
    """
    started = time.monotonic()
    try:
        from shepherd_utils.arax.BiolinkHelper.biolink_helper import (
            get_biolink_helper,
        )

        get_biolink_helper()
    except Exception as e:
        logger.warning(
            f"Could not warm the Biolink cache ({type(e).__name__}: {e}); "
            "the first query will build it"
        )
        return
    logger.info(
        f"Biolink lookup map ready in {arax_biolink_cache_path()} "
        f"({time.monotonic() - started:.1f}s)"
    )


# One KP-cache refresh pass runs at a time across every arax worker replica
KP_CACHE_REFRESH_LOCK_KEY = "arax_kp_cache:refresh_lock"
# A pass stops starting queries after 60 s (REFRESH_TIME_LIMIT_SECONDS), and each
# refresh query times out after 30 s
KP_CACHE_REFRESH_LOCK_TTL_SEC = 120
BACKGROUND_TASKS: set = set()


def refresh_kp_cache_once(logger: logging.Logger) -> bool:
    """One pass of ARAX's KP-cache refresh (KPQueryCacher.refresh_cache), unless
    another replica is running one. Returns whether this call ran it."""
    from shepherd_utils.arax.Expand.trapi_query_cacher import KPQueryCacher

    db = _get_sync_data_db()
    token = uuid.uuid4().hex
    if not db.set(
        KP_CACHE_REFRESH_LOCK_KEY, token, nx=True, ex=KP_CACHE_REFRESH_LOCK_TTL_SEC
    ):
        return False
    try:
        KPQueryCacher().refresh_cache()
    except Exception as e:
        logger.warning(f"KP cache refresh failed: {type(e).__name__}: {e}")
    finally:
        if db.get(KP_CACHE_REFRESH_LOCK_KEY) == token.encode():
            db.delete(KP_CACHE_REFRESH_LOCK_KEY)
    return True


async def kp_cache_refresh_loop(loop, logger: logging.Logger) -> None:
    """ARAX's background tasker's KP-cache refresh: a pass every
    ``arax_kp_cache_refresh_interval_sec`` (a minute by default, as in ARAX)."""
    interval = settings.arax_kp_cache_refresh_interval_sec
    if not settings.arax_kp_cache_enabled or interval <= 0:
        return
    while True:
        started = time.monotonic()
        try:
            await loop.run_in_executor(None, refresh_kp_cache_once, logger)
        except Exception as e:
            logger.warning(f"KP cache refresh failed: {type(e).__name__}: {e}")
        await asyncio.sleep(max(1.0, interval - (time.monotonic() - started)))


def ensure_tf_edges(logger: logging.Logger) -> None:
    """Fetch xCRG's TF edge file when it is in use. MVP2 is slower without it,
    not wrong, so a release that doesn't have one doesn't stop the worker.

    Then copy it to the container's own disk, where the queries look first. A
    query reads up to 29,000 scattered pieces of it, which took over two
    minutes from a Windows drive mounted in WSL2, where nothing stays cached.
    And read it through once, which leaves it in the system's page cache: from
    a disk that had gone cold, the first query waited over 4 s for 26 MB."""
    if not arax_experiments.on("xcrg_tf_store") or arax_experiments.TF_STORE:
        return
    try:
        ensure_arax_dbs([ARAX_XCRG_TF_EDGES], logger)
        path = arax_db_path(ARAX_XCRG_TF_EDGES)
        try:
            started = time.monotonic()
            path = copy_to_local_disk(ARAX_XCRG_TF_EDGES)
            logger.info(
                f"xCRG's TF edge file is ready at {path} "
                f"({time.monotonic() - started:.1f}s)"
            )
        except OSError as e:
            logger.warning(
                f"xCRG's TF edge file could not be copied to local disk, so "
                f"queries read it from {path}: {e}"
            )
        with open(path, "rb", buffering=0) as f:
            while f.read(1 << 22):
                pass
    except Exception as e:
        logger.warning(
            f"xCRG's TF edge file could not be fetched, so MVP2 queries ask "
            f"Retriever for those edges: {type(e).__name__}: {e}"
        )


async def poll_for_tasks():
    """On initialization, poll indefinitely for available tasks."""
    # First run: fetch the data files ARAX's actions read (DEC-6). No-ops once
    # they are on the mounted volumes. Only the internal path reads them: the
    # legacy path POSTs to arax_url and pathfinder queries go to the
    # arax.pathfinder worker, so skip the downloads unless internal is the
    # default. A query that opts in with arax_internal=true still needs the
    # files present.
    ensure_arax_pathfinder_dbs(LOGGER)
    if settings.arax_internal_default:
        ensure_arax_dbs(ARAX_WORKER_DBS, LOGGER)
        ensure_tf_edges(LOGGER)
    else:
        LOGGER.info(
            "ARAX_INTERNAL_DEFAULT is false; skipping the in-process ARAX data "
            "downloads."
        )
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, warm_biolink_cache, LOGGER)
    # held so the task isn't garbage-collected
    BACKGROUND_TASKS.add(asyncio.create_task(kp_cache_refresh_loop(loop, LOGGER)))
    # ARAX's plan is CPU-heavy (Resultify, the ranker, overlays) and starts its
    # own event loops (Expand, FET), so each query runs in a pool child. Size the
    # pool by the pod's CPU allocation; POOL_MAX_WORKERS overrides.
    max_workers = resolve_pool_workers(TASK_LIMIT, LOGGER)
    LOGGER.info(f"{STREAM}: process pool sized to {max_workers} worker(s).")
    pool = ProcessPoolManager(
        max_workers,
        max_tasks_per_child=settings.pool_max_tasks_per_child,
        name="arax process pool",
        task_timeout=settings.pool_task_timeout_sec,
        # Each child imports ARAX (seconds, cold) before the first query needs it
        warmup=_warm_pool_child if settings.pool_prewarm else None,
    )
    await run_poll_loop(
        STREAM,
        GROUP,
        CONSUMER,
        max_workers,
        lambda *task_args: process_task(*task_args, loop, pool),
        on_stop=pool.shutdown,
    )


if __name__ == "__main__":
    asyncio.run(poll_for_tasks())
