"""Shared Shepherd Utility Functions."""

import asyncio
import inspect
import json
import logging
import os
import signal
import sys
import threading
import time
from typing import AsyncGenerator, Dict, List, Optional, Set, Tuple

import orjson
from opentelemetry import trace
from opentelemetry.context.context import Context
from opentelemetry.propagate import extract, inject
from opentelemetry.trace import Status, StatusCode

from .broker import (
    add_task,
    broker_health,
    get_task,
    mark_task_as_complete,
)
from .config import settings
from .db import (
    ResponseSealedError,
    ResponseTooLargeError,
    enforce_response_size_limit,
    initialize_db,
    is_response_sealed,
    save_logs,
)
from .heartbeat import Heartbeat
from .logger import (
    attach_query_handler,
    resolve_log_level,
    setup_logging,
    transient_logger,
)
from .reclaim import reclaim_orphaned
from .query_errors import QueryError, error_status
from .response_limit import fail_response_too_large, get_too_large_reason
from .trapi import binding_ids, edge_support_graphs
from .task_deadline import (
    TIMEOUT_STATUS,
    carry_deadline,
    seconds_overdue,
)

setup_logging()


# ---------------------------------------------------------------------------
# Graceful shutdown / in-flight drain
#
# Kubernetes sends SIGTERM on every rollout, scale-down and node drain. Without
# handling it the worker is killed mid-task and the work is only recovered later
# via Redis reclaim. Here we install asyncio-aware signal handlers that flip a
# shutdown flag; ``get_tasks`` then stops pulling new work and drains anything
# in flight before the process exits.
#
# Draining piggybacks on the concurrency semaphore that ``get_tasks`` already
# owns: every worker acquires a permit before a task starts and releases it when
# the task finishes (in run_task_lifecycle / each worker's process_task finally).
# So "all permits acquired" is equivalent to "no task in flight" -- we don't need
# the workers to register their background tasks with us.
# ---------------------------------------------------------------------------

_shutdown = asyncio.Event()
_active_heartbeat: "Heartbeat | None" = None
_signal_handlers_installed = False
_loop_watchdog: "LoopWatchdog | None" = None


def is_shutting_down() -> bool:
    return _shutdown.is_set()


# Coroutine functions run by the graceful drain just before the process exits,
# after the in-flight tasks drained (or the drain timed out). For a worker that
# has to settle state belonging to work it is about to abandon.
_shutdown_hooks: list = []


def on_graceful_shutdown(hook) -> None:
    """Register ``hook`` (an argument-less coroutine function) to run when the
    worker exits through the graceful drain. Not run on a hard exit."""
    _shutdown_hooks.append(hook)


def _request_shutdown() -> None:
    _shutdown.set()


def _hard_exit(code: int) -> None:
    """Terminate the process immediately, bypassing atexit handlers.

    ``os._exit`` skips the interpreter-shutdown atexit join of the process pool,
    which could otherwise block a self-heal restart if a pool child is wedged
    mid-task. Used for the involuntary exits (broker wedge, loop watchdog) where
    getting the pod recycled promptly matters more than clean teardown. Wrapped
    so tests can substitute it instead of actually killing the test process.
    """
    os._exit(code)


class LoopWatchdog:
    """Force-exits the process if the asyncio event loop stops ticking.

    An asyncio task bumps ``_last_tick`` every ``tick_interval`` seconds. A
    separate daemon *thread* -- deliberately off the loop, so it keeps running
    even when the loop is wedged -- checks how long it's been since the last
    tick. If the loop has been blocked longer than ``stall_timeout`` the process
    is hard-exited (``os._exit``, bypassing atexit so a stuck pool can't block
    the exit) and Kubernetes restarts it. This turns any loop wedge into a
    restart instead of an indefinite hang whose heartbeat has silently died.

    Skips firing while a shutdown is in progress -- the drain path owns that exit
    and a slow drain must not be mistaken for a wedge.
    """

    def __init__(
        self, stall_timeout_sec: float, tick_interval_sec: float = 1.0, on_stall=None
    ):
        self._stall_timeout = stall_timeout_sec
        self._tick_interval = tick_interval_sec
        self._on_stall = on_stall or self._force_exit
        self._last_tick = time.monotonic()
        self._tick_task: "asyncio.Task | None" = None
        self._thread: "threading.Thread | None" = None

    def _stalled_for(self) -> float:
        return time.monotonic() - self._last_tick

    def _should_fire(self) -> bool:
        if is_shutting_down():
            return False
        return self._stalled_for() >= self._stall_timeout

    def _force_exit(self, stalled: float) -> None:
        try:
            sys.stderr.write(
                f"[loop-watchdog] event loop stalled {stalled:.0f}s "
                f">= {self._stall_timeout:.0f}s threshold; force-exiting for a "
                "clean restart.\n"
            )
            sys.stderr.flush()
        except Exception:
            pass
        os._exit(1)

    async def _tick_loop(self) -> None:
        while True:
            self._last_tick = time.monotonic()
            await asyncio.sleep(self._tick_interval)

    def _watch(self) -> None:
        while True:
            time.sleep(self._tick_interval)
            if self._should_fire():
                self._on_stall(self._stalled_for())
                return

    def start(self) -> "LoopWatchdog":
        self._last_tick = time.monotonic()
        self._tick_task = asyncio.create_task(self._tick_loop())
        self._thread = threading.Thread(
            target=self._watch, name="loop-watchdog", daemon=True
        )
        self._thread.start()
        return self


def install_shutdown_handlers(heartbeat: "Heartbeat | None" = None) -> None:
    """Install asyncio-aware SIGTERM/SIGINT handlers (idempotent).

    ``loop.add_signal_handler`` is the safe way to react to a signal from inside
    a running event loop: the callback runs between awaits rather than in the
    interrupt context, so it can flip an ``asyncio.Event`` the drain loop awaits.
    """
    global _signal_handlers_installed, _active_heartbeat, _loop_watchdog
    # Always update the heartbeat reference so the marker is written for the
    # currently-active worker even if get_tasks is re-entered after an error.
    _active_heartbeat = heartbeat
    if _signal_handlers_installed:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_shutdown)
        except (NotImplementedError, RuntimeError, ValueError):
            # Platforms without loop signal support fall back to signal.signal.
            try:
                signal.signal(sig, lambda *_: _request_shutdown())
            except (ValueError, OSError):
                pass
    # Loop-liveness watchdog: force-exit (for a Kubernetes restart) if the event
    # loop ever wedges, instead of hanging forever with a silently-dead
    # heartbeat. Installed alongside the shutdown handlers so it covers every
    # worker; a stall_limit of 0 disables it.
    stall_limit = float(settings.worker_loop_stall_exit_sec)
    if stall_limit > 0 and _loop_watchdog is None:
        _loop_watchdog = LoopWatchdog(stall_limit).start()
    _signal_handlers_installed = True


async def _drain_and_exit(
    limiter: asyncio.Semaphore,
    task_limit: int,
    logger: logging.Logger,
) -> None:
    """Wait for in-flight tasks to finish, mark a clean shutdown, then exit.

    Acquiring all ``task_limit`` permits means every in-flight task has released
    its permit -- i.e. completed. Bounded by ``worker_drain_timeout_sec``;
    stragglers are left in the stream for Redis reclaim to retry.
    """
    logger.info("Shutdown signal received; draining in-flight tasks.")
    acquired = 0

    async def _acquire_all() -> None:
        nonlocal acquired
        for _ in range(task_limit):
            await limiter.acquire()
            acquired += 1

    try:
        await asyncio.wait_for(
            _acquire_all(), timeout=float(settings.worker_drain_timeout_sec)
        )
        logger.info("All in-flight tasks drained cleanly.")
    except asyncio.TimeoutError:
        logger.warning(
            f"Drain timed out with ~{task_limit - acquired} task(s) still "
            "running; leaving them in the stream for Redis reclaim."
        )

    for hook in list(_shutdown_hooks):
        try:
            await hook()
        except Exception as e:
            logger.warning(f"Shutdown hook {hook} failed: {e}")

    hb = _active_heartbeat
    if hb is not None:
        try:
            await hb.mark_clean_shutdown()
        except Exception as e:
            logger.debug(f"Failed to write clean shutdown marker: {e}")
        try:
            await hb.stop()
        except Exception:
            pass
    logger.info("Exiting after graceful drain.")
    sys.exit(0)


def _exit_if_broker_wedged(stream: str, logger: logging.Logger) -> None:
    """Self-heal: exit so Kubernetes replaces a worker wedged off the broker.

    A single worker can lose its broker connection (half-open socket, stale
    conntrack entry, a broker endpoint that moved) while every peer stays
    healthy. Its own retry loop can't recover because each reconnect traverses
    the same broken path -- but a rescheduled pod gets a fresh network setup.
    ``get_task`` keeps ``broker_health`` current; once we've gone longer than the
    configured window without a single successful read we exit non-zero.

    The window (``broker_unhealthy_exit_sec``) is generous on purpose so a real
    broker outage recycles the fleet slowly instead of crash-looping: every pod
    runs the full window before exiting, and the health clock starts fresh on
    boot. 0 disables the self-exit.
    """
    limit = float(settings.broker_unhealthy_exit_sec)
    if limit <= 0:
        return
    stale = broker_health.seconds_since_success()
    if stale >= limit:
        logger.error(
            f"Broker unreachable for {stale:.0f}s (>= {limit:.0f}s threshold) "
            f"after {broker_health.consecutive_failures} consecutive failures; "
            f"exiting so this {stream} worker is rescheduled with a fresh "
            "broker connection."
        )
        # Hard exit: the broker is unreachable, so there's nothing to flush, and
        # os._exit avoids blocking on the pool's atexit join if a child is busy.
        _hard_exit(1)


def _resolve_task_limit(stream: str, default: int, logger: logging.Logger) -> int:
    """Allow ops to override a worker's concurrency via the TASK_LIMIT env var.

    Each worker runs as its own container/Deployment, so a single ``TASK_LIMIT``
    env per Deployment unambiguously tunes that worker without a code change or
    rebuild. Falls back to the value the worker passed in.
    """
    raw = os.getenv("TASK_LIMIT")
    if raw is None:
        return default
    try:
        value = int(raw)
        if value < 1:
            raise ValueError
    except ValueError:
        logger.warning(f"Ignoring invalid TASK_LIMIT={raw!r} for {stream}.")
        return default
    if value != default:
        logger.info(f"TASK_LIMIT for {stream} overridden to {value} via env.")
    return value


def get_next_operation(
    workflow: List[Dict[str, str]],
) -> Tuple[Dict[str, str], List[Dict[str, str]]]:
    """
    Get the next workflow operation from the list.

    Args:
        workflow (List[Dict[str, str]]): TRAPI workflow operation list
    """
    next_op = workflow[0]
    return next_op, workflow


def lookup_wait_seconds(parameters: Dict) -> float:
    """How long a lookup waits for its callbacks.

    The query's ``parameters.timeout``, or ``lookup_timeout`` when it has
    none. TRAPI reads a negative timeout as "drop the server's default", which
    a lookup can't do -- it has to stop waiting some time -- so that gets the
    default too, rather than being taken as a wait of less than nothing (which
    abandoned every callback at once). ``/query`` treats it the same way.
    """
    timeout = parameters.get("timeout")
    if timeout is None or isinstance(timeout, bool):
        return float(settings.lookup_timeout)
    try:
        timeout = float(timeout)
    except (TypeError, ValueError):
        return float(settings.lookup_timeout)
    if timeout != timeout or timeout < 0:  # NaN or negative
        return float(settings.lookup_timeout)
    return timeout


def _build_task_context(
    stream: str,
    consumer: str,
    ara_task,
    level_number: int,
) -> Tuple[Context, logging.Logger]:
    """Build the per-task logger and otel context for a fetched/reclaimed task."""
    # One logger per task, unregistered so it is freed with the task: named
    # loggers live for the whole process, one per query (#216). Each task
    # flushes its own handler, so concurrent tasks for one query each store
    # just their own records.
    task_logger = transient_logger(
        f"shepherd.{stream}.{consumer}.{ara_task[1]['query_id']}",
        logging.getLogger(f"shepherd.{stream}.{consumer}"),
    )
    task_log_level = int(ara_task[1].get("log_level", level_number))
    task_logger.setLevel(task_log_level)
    attach_query_handler(task_logger)
    task_logger.debug(f"Doing task {ara_task}")
    ctx = extract(json.loads(ara_task[1].get("otel", "{}")))
    # Stamp the task payload with our delivery time so wrap_up_task /
    # handle_task_failure can compute the per-task latency without touching
    # every individual worker. Only set if not already present so a reclaimed
    # task keeps its original start time.
    if "_started_at" not in ara_task[1]:
        ara_task[1]["_started_at"] = str(time.time())
    return ctx, task_logger


async def _terminate_task(
    stream: str,
    group: str,
    ara_task: Tuple[str, dict],
    logger: logging.Logger,
    reason: str,
    status: str = "ERROR",
) -> None:
    """Terminally clear a message: ack+delete it and end its query.

    Making a message terminal: ack + delete it (``mark_task_as_complete`` does
    ``XACK`` then ``XDEL``) so it leaves the PEL and the stream, and -- when we
    can still identify the parent query -- route it to ``finish_query`` so the
    query ends cleanly instead of hanging, mirroring ``handle_task_failure``.
    Shared by the "unprocessable message", "poison-pill / over-delivered" and
    "past its deadline" paths; ``status`` is what ``finish_query`` records in
    ``shepherd_brain`` and is what tells those cases apart afterwards.
    """
    msg_id = ara_task[0]
    fields = ara_task[1] if len(ara_task) > 1 and isinstance(ara_task[1], dict) else {}
    logger.error(f"Terminating task {msg_id} on {stream}: {reason}")
    query_id = fields.get("query_id")
    response_id = fields.get("response_id")
    if query_id and response_id:
        try:
            await add_task(
                "finish_query",
                {
                    "query_id": query_id,
                    "response_id": response_id,
                    "workflow": "[]",
                    "log_level": fields.get("log_level", 20),
                    "otel": fields.get("otel", "{}"),
                    "status": status,
                    "metadata": fields.get("metadata", "{}"),
                    **carry_deadline(fields),
                },
                logger,
            )
        except Exception as e:
            logger.error(
                f"Failed to route terminated task {msg_id} to finish_query: {e}"
            )
    # Remove it from the PEL + stream so it stops re-tripping stuck_pending and
    # can never be re-stranded under a live consumer.
    await mark_task_as_complete(stream, group, msg_id, logger)


async def _discard_unprocessable_task(
    stream: str,
    group: str,
    ara_task: Tuple[str, dict],
    logger: logging.Logger,
    reason: str,
) -> None:
    """Terminally clear a message we can't even build a task context for.

    Such a message is a poison pill. ``get_task`` reads with the ``>`` cursor,
    which never re-delivers a PEL entry, and ``reclaim_orphaned`` deliberately
    skips messages owned by a live/self consumer (``owner == consumer`` and
    ``owner in alive``). So if we merely dropped it from the poll loop it would
    sit in *this* (live) consumer's PEL forever -- invisible to reclaim and to
    the janitor, which only touches dead consumers. That is exactly the
    "very old unacked tasks on a still-running worker" leak.
    """
    fields = ara_task[1] if len(ara_task) > 1 and isinstance(ara_task[1], dict) else {}
    await _terminate_task(
        stream,
        group,
        ara_task,
        logger,
        f"unprocessable: {reason}. Payload fields: {sorted(fields.keys())}",
    )


# Streams whose tasks are never expired, however old their query is.
#
# ``finish_query`` *is* the wrap-up: expiring it would leave unset exactly the
# state expiring is meant to settle, and a query would never end.
# ``merge_message`` sits off the workflow chain -- its tasks are enqueued by the
# /callback endpoint for work an upstream service has already done and paid for,
# and dropping one would strand that callback in the ready index rather than
# saving anything. It has its own notion of "nobody is waiting for this": a
# callback whose row is gone from the callbacks table (the lookup timed out or
# the query finished) is dropped by the merge worker itself.
_DEADLINE_EXEMPT_STREAMS = frozenset({"finish_query", "merge_message"})


async def _expire_task(
    stream: str,
    group: str,
    ara_task: Tuple[str, dict],
    logger: logging.Logger,
    overdue: float,
) -> None:
    """Wrap a query up instead of running an operation nobody is waiting for.

    The caller stopped waiting when the query passed its budget (see
    ``shepherd_utils.task_deadline``), so running this operation would spend a
    worker slot on an answer that can't be delivered -- and every operation
    after it would do the same. Instead the query finishes the ordinary way:
    ``finish_query`` sets its terminal state in Postgres, reaps its callback
    rows, saves its logs and POSTs whatever was gathered to the callback URL, so
    the databases end up exactly as they do for any completed query, with a
    ``TIMEOUT`` status recording why the response is partial.

    The explanation is logged and flushed to the query's own log list *before*
    the wrap-up is enqueued: ``finish_query`` reads those logs into the response
    it delivers, and it may well pick the task up before this coroutine returns.
    """
    fields = ara_task[1] if len(ara_task) > 1 and isinstance(ara_task[1], dict) else {}
    response_id = fields.get("response_id")
    reason = (
        f"query exceeded its time budget {overdue:.1f}s ago; skipping the "
        f"{stream} operation and returning what has been gathered so far"
    )

    async def _flush_logs() -> None:
        if not response_id:
            return
        try:
            await save_logs(response_id, logger)
        except Exception as e:
            logger.error(f"Failed to save logs for timed-out query: {e}")

    logger.warning(f"Query timed out: {reason}.")
    await _flush_logs()
    await _terminate_task(stream, group, ara_task, logger, reason, TIMEOUT_STATUS)
    # ``logger`` is this query's own logger, and what _terminate_task logged is
    # still sitting in its handler. Nothing else will run for this query, so
    # flush again rather than leaving the entry queued for a flush that never
    # comes.
    await _flush_logs()


async def _handled_as_expired(
    stream: str,
    group: str,
    ara_task: Tuple[str, dict],
    logger: logging.Logger,
) -> bool:
    """Whether this task's query is past its deadline (and has been wrapped up).

    Tasks with no deadline -- an exempt stream, a payload from a server that
    predates the field, or a deployment with the budget disabled -- are never
    expired, so this is a no-op unless a deadline says otherwise.
    """
    if stream in _DEADLINE_EXEMPT_STREAMS:
        return False
    overdue = seconds_overdue(ara_task[1] if len(ara_task) > 1 else None)
    if overdue <= 0:
        return False
    await _expire_task(stream, group, ara_task, logger, overdue)
    return True


class TaskSlots:
    """Concurrency limiter that also tracks how many tasks are *actively running*.

    ``get_tasks`` reserves a slot *before* it polls the broker for the next task
    -- the poll is a blocking read (a 5s ``XREADGROUP``). If the monitor counted
    every reserved slot as a running task, an idle worker that is only *waiting*
    for work would report a task in flight (the "shows one running even when it's
    just checking for a task" bug). So slot reservation (backpressure) is kept
    separate from dispatch (a task actually handed to a worker):

    * ``acquire`` / ``release_slot`` -- reserve/free a concurrency slot; used by
      ``get_tasks`` around the poll. These do **not** change the in-flight count.
    * ``dispatch`` -- called immediately before a task is yielded to a worker;
      marks one task as actively running.
    * ``release`` -- called by the worker's ``finally`` when the task finishes;
      frees the slot *and* clears the in-flight mark. Every worker already calls
      ``limiter.release()`` exactly once per task, so this is covered uniformly
      without touching each worker.

    ``in_flight`` is what the heartbeat surfaces as "Running". A plain
    :class:`asyncio.Semaphore` interface (``acquire``/``release``) is preserved
    so the drain path and workers keep working unchanged.

    ``dispatch(msg_id)`` also records which message is running and returns a
    :class:`_TaskPermit` whose ``release`` clears it. ``in_flight_ids`` is what
    lets reclaim tell this consumer's running messages apart from ones it left
    pending and will never come back to (#213).
    """

    def __init__(self, task_limit: int):
        self._sem = asyncio.Semaphore(task_limit)
        self._in_flight = 0
        self._ids: Dict[str, int] = {}

    async def acquire(self) -> None:
        await self._sem.acquire()

    def release_slot(self) -> None:
        """Free a slot reserved for polling but never dispatched to a worker."""
        self._sem.release()

    def dispatch(self, msg_id: Optional[str] = None) -> "_TaskPermit | None":
        """Mark a reserved slot as an actively-running task (about to be yielded).

        Given the message id, returns the permit to hand the worker in place of
        this limiter, so the id is cleared when the worker releases it.
        """
        self._in_flight += 1
        if msg_id is None:
            return None
        self._ids[msg_id] = self._ids.get(msg_id, 0) + 1
        return _TaskPermit(self, msg_id)

    def release(self) -> None:
        """A dispatched task finished: clear its in-flight mark and free its slot."""
        if self._in_flight > 0:
            self._in_flight -= 1
        self._sem.release()

    def _finish(self, msg_id: str) -> None:
        count = self._ids.get(msg_id, 0) - 1
        if count > 0:
            self._ids[msg_id] = count
        else:
            self._ids.pop(msg_id, None)
        self.release()

    @property
    def in_flight(self) -> int:
        return self._in_flight

    @property
    def in_flight_ids(self) -> Set[str]:
        """Ids of the messages this consumer is running right now."""
        return set(self._ids)


class _TaskPermit:
    """One dispatched task's hold on a :class:`TaskSlots` slot.

    Workers only ever call ``release()`` on what ``get_tasks`` hands them, once,
    in their ``finally``; a second call is ignored so it can't free a slot that
    belongs to another task.
    """

    def __init__(self, slots: TaskSlots, msg_id: str):
        self._slots = slots
        self.msg_id = msg_id
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._slots._finish(self.msg_id)


async def get_tasks(
    stream: str,
    group: str,
    consumer: str,
    task_limit: int,
    reclaim_min_idle_sec: int = None,
) -> AsyncGenerator[
    Tuple[Tuple[str, str], Context, logging.Logger, "_TaskPermit"], None
]:
    """Continually monitor the ara queue for tasks.

    ``reclaim_min_idle_sec`` overrides the per-stream default for how long a
    message must be idle before another consumer can XCLAIM it. Pass an
    explicit value when the worker knows its worst-case task duration; leave
    it ``None`` to fall back to ``PER_STREAM_MIN_IDLE_SEC`` / settings.
    """
    # Set up logger
    level_number = resolve_log_level(settings.log_level)
    worker_logger = logging.getLogger(f"shepherd.{stream}.{consumer}")
    worker_logger.setLevel(level_number)
    # Deliberately NO query log handler on this logger. The per-task loggers
    # built in _build_task_context are its children, and logging propagates
    # every record they emit up to the handlers of every ancestor -- so a
    # handler here received a copy of every record of every task this worker
    # ever ran, and nothing ever drained it (save_logs only drains the task
    # logger's own handler). That was an unbounded per-pod leak, formatted
    # dicts and all; in a retry loop that logged a traceback per iteration it
    # was gigabytes in the merge_message parent. What this logger emits itself
    # is operational (reclaim sweeps, poison pills, shutdown) and only needs
    # the console, which it still reaches via root.
    # allow ops to tune concurrency per Deployment without a code change
    task_limit = _resolve_task_limit(stream, task_limit, worker_logger)
    # initialize opens the db connection
    await initialize_db()
    # TaskSlots bounds concurrency like a Semaphore but distinguishes a slot
    # reserved for the blocking poll from a task actually dispatched to a worker,
    # so the heartbeat's "Running" count reflects real work, not idle polling.
    task_limiter = TaskSlots(task_limit)
    # register this worker with the monitor via a Redis heartbeat key. The
    # heartbeat does not install its own (immediate-exit) signal handlers --
    # install_shutdown_handlers below installs asyncio-aware ones that drain.
    heartbeat = Heartbeat(
        stream, consumer, task_limit, manage_signals=False, limiter=task_limiter
    ).start()
    install_shutdown_handlers(heartbeat)
    # periodic orphan-task reclaim so a worker crash doesn't strand its PEL
    reclaim_interval = max(5.0, float(settings.reclaim_interval_sec))
    last_reclaim = 0.0
    # after this many un-acked (re)deliveries a reclaimed message is treated as a
    # poison pill and dead-lettered rather than retried; 0 disables the breaker.
    max_task_deliveries = int(settings.max_task_deliveries)
    # continuously poll the broker for new tasks
    while True:
        # On shutdown, stop taking new work and drain anything in flight.
        if is_shutting_down():
            await _drain_and_exit(task_limiter, task_limit, worker_logger)
            return
        # Self-heal: if this worker has been unable to reach the broker for the
        # whole configured window, exit so Kubernetes reschedules it with a
        # fresh connection (its peers stay up; a wedged connection won't recover
        # on its own).
        _exit_if_broker_wedged(stream, worker_logger)
        # Before fetching new work, check whether any pending messages on this
        # stream belong to a dead consumer and claim them. Heartbeat + idle
        # filtering inside ``reclaim_orphaned`` keep live consumers safe.
        now = time.time()
        if now - last_reclaim >= reclaim_interval:
            last_reclaim = now
            delivery_counts: Dict[str, int] = {}
            try:
                reclaimed = await reclaim_orphaned(
                    stream,
                    group,
                    consumer,
                    worker_logger,
                    min_idle_sec=reclaim_min_idle_sec,
                    delivery_counts=delivery_counts,
                    in_flight_ids=task_limiter.in_flight_ids,
                )
            except Exception as e:
                worker_logger.error(f"Reclaim sweep failed for {stream}: {e}")
                reclaimed = []
            for ara_task in reclaimed:
                # Poison-pill circuit breaker: a message that has been reclaimed
                # this many times without ever completing is almost certainly
                # crashing whatever worker takes it (e.g. an OOM SIGKILL no
                # in-process handler can catch). Dead-letter it instead of
                # spending another slot -- and another crash -- on it. Checked
                # before acquiring a permit so the terminal path needs no release.
                delivered = delivery_counts.get(ara_task[0], 0)
                if 0 < max_task_deliveries <= delivered:
                    await _terminate_task(
                        stream,
                        group,
                        ara_task,
                        worker_logger,
                        f"reclaimed {delivered} times without completing "
                        f"(>= max_task_deliveries={max_task_deliveries}); "
                        "treating as a poison pill",
                    )
                    continue
                await task_limiter.acquire()
                try:
                    ctx, task_logger = _build_task_context(
                        stream, consumer, ara_task, level_number
                    )
                except Exception as e:
                    # Poison pill: reclaim_orphaned has already XCLAIM'd this
                    # message into our (live) consumer's PEL, where nothing
                    # would ever reclaim it again. Make it terminal instead of
                    # leaking it back into the PEL.
                    await _discard_unprocessable_task(
                        stream,
                        group,
                        ara_task,
                        worker_logger,
                        f"could not build context for reclaimed task: {e}",
                    )
                    task_limiter.release_slot()
                    continue
                # Reclaim can hand back a message that has been sitting in a
                # dead consumer's PEL for a while, so this is exactly where a
                # query is most likely to have outlived its budget.
                if await _handled_as_expired(stream, group, ara_task, task_logger):
                    task_limiter.release_slot()
                    continue
                # Dispatching real work: count it as in-flight until the worker
                # releases the slot in its finally.
                permit = task_limiter.dispatch(ara_task[0])
                yield ara_task, ctx, task_logger, permit

        # check if we can take another task
        await task_limiter.acquire()
        # A shutdown may have arrived while we waited for a free slot; don't
        # fetch new work in that case -- release and drain.
        if is_shutting_down():
            task_limiter.release_slot()
            await _drain_and_exit(task_limiter, task_limit, worker_logger)
            return
        # get a new task for the given target
        ara_task = await get_task(stream, group, consumer, worker_logger)
        if ara_task is not None:
            try:
                ctx, task_logger = _build_task_context(
                    stream, consumer, ara_task, level_number
                )
            except Exception as e:
                # A message we can't build a context for was just delivered into
                # this consumer's PEL via '>'. It will never be re-read ('>'
                # only returns new messages) nor reclaimed (owned by us, a live
                # consumer), so terminate it here instead of leaking it.
                await _discard_unprocessable_task(
                    stream,
                    group,
                    ara_task,
                    worker_logger,
                    f"could not build context for delivered task: {e}",
                )
                task_limiter.release_slot()
                continue
            # The query may have run out of budget while this task waited its
            # turn in the stream (or while an earlier operation ran long). Wrap
            # it up rather than starting work whose answer arrives too late.
            if await _handled_as_expired(stream, group, ara_task, task_logger):
                task_limiter.release_slot()
                continue
            # send the task to a async background task
            # this could be async, multi-threaded, etc.
            permit = task_limiter.dispatch(ara_task[0])
            yield ara_task, ctx, task_logger, permit
        else:
            # Poll returned nothing (idle): free the reserved slot. Nothing was
            # dispatched, so the in-flight count is untouched.
            task_limiter.release_slot()


async def run_poll_loop(
    stream: str,
    group: str,
    consumer: str,
    task_limit: int,
    handler,
    on_stop=None,
) -> None:
    """Every worker's poll loop: dispatch each task to ``handler`` until cancelled.

    ``handler(task, parent_ctx, logger, limiter)`` returns the coroutine that
    runs one task; each runs as its own asyncio task, referenced here until it
    finishes. The loops this replaces (#223, C5-4) were copied into every
    worker, and two things were wrong with the copies:

    - they called ``asyncio.create_task`` without keeping the task, and the
      event loop holds only a weak reference to a running task, so one could
      be garbage-collected part way through;
    - ``except CancelledError`` fell through into ``while True``, so the loop
      could never be cancelled.

    On cancellation the in-flight tasks are cancelled, ``on_stop`` runs (a
    plain or async callable: shutting down a process pool, flushing pending
    deliveries) and the loop returns. Any other error is logged and the loop
    resumes after a short back-off. A graceful shutdown (SIGTERM) still ends
    inside ``get_tasks``, which drains the in-flight tasks and exits.
    """
    poll_logger = logging.getLogger(f"shepherd.{stream}")
    inflight: set = set()
    # The time before the first poll is not a broker outage: a worker that first
    # downloads its data files can need longer than broker_unhealthy_exit_sec.
    # Not in get_tasks, where each restart of the loop below would hide an outage.
    broker_health.record_success()
    while True:
        try:
            async for task, parent_ctx, logger, limiter in get_tasks(
                stream, group, consumer, task_limit
            ):
                running = asyncio.create_task(
                    handler(task, parent_ctx, logger, limiter)
                )
                inflight.add(running)
                running.add_done_callback(inflight.discard)
        except asyncio.CancelledError:
            poll_logger.info("Poll loop cancelled, shutting down.")
            for running in list(inflight):
                running.cancel()
            if on_stop is not None:
                stopped = on_stop()
                if inspect.isawaitable(stopped):
                    await stopped
            return
        except Exception as e:
            poll_logger.error(f"Error in task polling loop: {e}", exc_info=True)
            await asyncio.sleep(5)  # back off before retrying


# Task field set once a query's entry worker has handed on its span, so the
# operations after it pass that carrier along instead of replacing it.
TRACE_ROOTED_FIELD = "otel_rooted"


def _operation_trace_fields(fields: dict) -> dict:
    """The trace fields a task hands the query's next operation.

    Every operation in a workflow is handed the same carrier, so they all show
    up as siblings under one span. That carrier used to be whatever the query
    arrived with -- the intake span. Fine while one request ran one ARA, but
    under the ARS one intake span fans out to several ARAs, and their
    operations all landed under it, interleaved, with nothing tying an
    operation to its ARA: each ARA's own span was an empty leaf beside them.

    So the first worker to hand a query on -- its entry worker (``aragorn``,
    ``bte``, ``arax``, ...) -- hands on *its own* span's context, and marks
    the task so everything after passes that along: the ARA's operations nest
    under the ARA. "First" rather than "not in the workflow", because an entry
    worker can do the whole job itself and name itself as the one operation
    (``arax``), and its finish_query belongs under it all the same. With no
    span to hand on (tracing off) the carrier is kept as it came.
    """
    otel = fields.get("otel", "{}")
    if not fields.get(TRACE_ROOTED_FIELD):
        carrier: dict = {}
        inject(carrier)
        if carrier:
            otel = json.dumps(carrier)
    return {"otel": otel, TRACE_ROOTED_FIELD: "1"}


async def wrap_up_task(
    stream: str,
    group: str,
    task: tuple[str, dict],
    logger: logging.Logger,
):
    """Call the next task and mark this one as complete."""
    workflow = json.loads(task[1]["workflow"])
    # remove the operation we just did
    if stream == workflow[0]["id"]:
        # make sure the worker is in the workflow
        # for entry workers, they won't match and we'll do the first operation
        workflow.pop(0)
    # grab the next operation in the list
    if len(workflow) > 0:
        next_op = workflow[0]["id"]
    else:
        next_op = "finish_query"
    logger.debug(f"Sending task to {next_op}")
    await add_task(
        next_op,
        {
            "query_id": task[1]["query_id"],
            "response_id": task[1]["response_id"],
            "workflow": json.dumps(workflow),
            "log_level": task[1].get("log_level", 20),
            **_operation_trace_fields(task[1]),
            "metadata": task[1]["metadata"],
            # The budget is measured from intake, so it travels with the query
            # rather than restarting at each operation.
            **carry_deadline(task[1]),
        },
        logger,
        # Strict: ACKing this task after a failed hand-off would leave the
        # query with no next step. On failure this raises before the ACK, so
        # the message stays pending instead of being dropped.
        raise_on_failure=True,
    )

    await mark_task_as_complete(
        stream, group, task[0], logger, started_at=task[1].get("_started_at", "")
    )
    await save_logs(task[1]["response_id"], logger)


async def handle_task_failure(
    stream: str,
    group: str,
    task: Tuple[str, dict],
    logger: logging.Logger,
    error: "BaseException | None" = None,
) -> None:
    """Handle any full query failures.

    ``error`` is what the operation failed with. A ``QueryError`` names the
    HTTP code and client-safe description the query should end with (BTE
    refusing Pathfinder is a 501, not a 500), and both ride on to
    ``finish_query``; any other exception fails the query as a plain
    ``ERROR`` (500), as before.
    """
    failure = {"status": error_status()}
    if isinstance(error, QueryError):
        failure["status"] = getattr(error, "query_status", None) or error_status(
            error.status_code
        )
        failure["description"] = error.description
    logger.error("Sending task straight to finish_query.")
    # Enqueue the wrap-up before ACKing, strictly: ACKing first and then
    # failing to enqueue would drop the query with nobody told. If the
    # hand-off can't be made, the task is left un-ACKed rather than lost.
    try:
        await add_task(
            "finish_query",
            {
                "query_id": task[1]["query_id"],
                "response_id": task[1]["response_id"],
                "workflow": "[]",
                "log_level": task[1].get("log_level", 20),
                **_operation_trace_fields(task[1]),
                **failure,
                "metadata": task[1]["metadata"],
                **carry_deadline(task[1]),
            },
            logger,
            raise_on_failure=True,
        )
    except Exception as e:
        logger.error(
            f"Task {task[0]}: could not hand the failed query to finish_query; "
            f"leaving the task un-ACKed: {e}"
        )
        await save_logs(task[1]["response_id"], logger)
        return
    await mark_task_as_complete(
        stream, group, task[0], logger, started_at=task[1].get("_started_at", "")
    )
    await save_logs(task[1]["response_id"], logger)


# Proxy tracer: resolves to whatever provider the worker process set up via
# setup_tracer(STREAM) at the time a span is created, so the outer task span
# inherits the worker's service.name without shared.py needing to know it.
_tracer = trace.get_tracer(__name__)


async def _guard_response_size(
    stream: str,
    task: Tuple[str, dict],
    logger: logging.Logger,
) -> None:
    """Refuse to run an operation on a response too large to load.

    Every standard worker begins by loading the query's response and parsing
    it into a Python object tree several times the size of its JSON; one big
    enough is OOM-killed mid-load, an uncatchable SIGKILL that no worker-level
    try/except can turn into a clean failure. So the size is checked here,
    once for all of them, from the zstd frame header (no load, no decompress)
    before ``worker_fn`` is called. A response over ``max_response_size`` is
    discarded outright (``fail_response_too_large``: empty message, marker,
    callbacks cleared, CRITICAL log) and the error re-raised so the lifecycle
    routes the task to ``finish_query``, which records ``RESPONSE_TOO_LARGE``.

    A response already discarded is stopped here too, by its marker rather
    than its size. The discard leaves a small tombstone in the big response's
    place, which sails through the size check below, so every operation left
    in the workflow used to run its whole job over an empty message -- a
    too-large query's logs showed omnicorp, scoring, sorting and filtering all
    running after the discard, as though the error had been shrugged off.
    There is nothing left for them to do: the marker is permanent, and
    ``finish_query`` ends the query with ``RESPONSE_TOO_LARGE`` whatever status
    this failure carries. ``finish_query`` and ``merge_message`` have their own
    lifecycles and never reach this guard, so nothing that still has work to do
    is stopped by the marker.

    A cap of 0 disables both checks without touching the datastore: nothing
    can have been discarded under a cap that was never set.
    """
    if settings.max_response_size_bytes <= 0:
        return
    fields = task[1] if len(task) > 1 and isinstance(task[1], dict) else {}
    response_id = fields.get("response_id")
    query_id = fields.get("query_id")
    if not response_id or not query_id:
        return
    discarded = await get_too_large_reason(response_id)
    if discarded is not None:
        logger.warning(
            f"Response {response_id} was discarded as too large ({discarded}); "
            f"skipping {stream} and finishing the query."
        )
        raise ResponseTooLargeError(
            f"{stream}: response {response_id} was already discarded as too "
            f"large ({discarded})"
        )
    try:
        await enforce_response_size_limit(response_id, logger)
    except ResponseTooLargeError as e:
        await fail_response_too_large(query_id, response_id, f"{stream}: {e}", logger)
        raise


async def _stop_if_finished(task: Tuple[str, dict], logger: logging.Logger) -> None:
    """Raise ``ResponseSealedError`` if this task's query has already finished.

    A redelivered or reclaimed task, or one queued behind a query that was
    finished another way (failed, timed out, recovered), would otherwise run
    its whole operation only to have the save refused at the end. Checking the
    seal first saves that work. Best-effort: if the check itself fails the
    task runs, and the seal check every save makes still keeps the response
    as it was delivered.
    """
    fields = task[1] if len(task) > 1 and isinstance(task[1], dict) else {}
    response_id = fields.get("response_id")
    if not response_id:
        return
    try:
        sealed = await is_response_sealed(response_id)
    except Exception as e:
        logger.debug(f"Could not check whether {response_id} is sealed: {e}")
        return
    if sealed:
        raise ResponseSealedError(response_id)


async def stop_task_for_finished_query(
    stream: str,
    group: str,
    task: Tuple[str, dict],
    logger: logging.Logger,
    error: ResponseSealedError,
) -> None:
    """End a task whose query finished while (or before) it ran.

    The query's response is sealed (``shepherd_utils.db.seal_response``), so
    whatever this task produced is refused and the response stays as it was
    delivered. Nothing is left to do for the query: the task is ACKed, and the
    query is not handed on, neither to its next operation (which would only
    be refused in turn) nor to ``finish_query`` (which already ran; its claim
    would refuse a second delivery, but only after this read as an ERROR).

    One WARNING, in this worker's output. It is deliberately not flushed to
    the query's log list: that list was delivered and archived with the
    response, and appending to it would reset the TTL ``release_hot_copies``
    shortened.
    """
    fields = task[1] if len(task) > 1 and isinstance(task[1], dict) else {}
    logger.warning(
        f"{stream}: query {fields.get('query_id')} has already finished; "
        f"stopping task {task[0]} without handing the query on ({error})."
    )
    await mark_task_as_complete(
        stream, group, task[0], logger, started_at=fields.get("_started_at", "")
    )


async def run_task_lifecycle(
    stream: str,
    group: str,
    task: Tuple[str, dict],
    parent_ctx: Context,
    logger: logging.Logger,
    limiter: asyncio.Semaphore,
    worker_fn,
) -> None:
    """Span-wrapped task lifecycle shared by the standard workers.

    Activates the per-task span as current so auto-instrumented (httpx) and
    manual child spans nest under it, records exceptions + ERROR status on the
    span, runs ``worker_fn(task, logger)`` then ``wrap_up_task`` on success or
    ``handle_task_failure`` on an unhandled error, and always releases the
    limiter. A task whose query has already finished -- found before it runs,
    or when its save is refused -- is stopped instead
    (``stop_task_for_finished_query``).

    ``worker_fn`` is an async callable ``(task, logger) -> None`` holding the
    per-worker logic (or a closure for workers that dispatch to a process pool).
    """
    start = time.time()
    with _tracer.start_as_current_span(stream, context=parent_ctx) as span:
        try:
            await _stop_if_finished(task, logger)
            await _guard_response_size(stream, task, logger)
            await worker_fn(task, logger)
        except ResponseSealedError as e:
            # Not a failure: the query finished and was delivered without
            # this task. Ahead of the catch-all so it never reaches
            # handle_task_failure.
            span.set_attribute("query.already_finished", True)
            await stop_task_for_finished_query(stream, group, task, logger, e)
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                # This task itself is being cancelled: the worker is going
                # down. Leave the message pending -- once this consumer's
                # heartbeat stops, a peer reclaims and reruns it -- and let
                # the cancellation propagate.
                logger.warning(f"Task {task[0]} was cancelled")
                raise
            # A cancellation from something the operation awaited, not from
            # this task being cancelled (e.g. a pool future cancelled when its
            # executor was replaced). Swallowing it left the message pending
            # under this live consumer, where nothing would ever retry it.
            span.set_status(Status(StatusCode.ERROR, "cancelled"))
            logger.error(
                f"Task {task[0]} failed: an operation it awaited was cancelled"
            )
            await handle_task_failure(stream, group, task, logger)
        except QueryError as e:
            # A failure the worker raised on purpose, naming how the query
            # should end (e.g. 501 for a query the ARA doesn't implement).
            # Not a crash, so no traceback.
            span.record_exception(e)
            span.set_status(Status(StatusCode.ERROR, str(e)))
            logger.error(f"Task {task[0]} failed ({e.status_code}): {e.description}")
            await handle_task_failure(stream, group, task, logger, error=e)
        except Exception as e:
            span.record_exception(e)
            span.set_status(Status(StatusCode.ERROR, str(e)))
            logger.error(
                f"Task {task[0]} failed with unhandled error: {e}", exc_info=True
            )
            await handle_task_failure(stream, group, task, logger, error=e)
        else:
            # Hand the query on to its next operation and ACK this task.
            # wrap_up_task only raises before the hand-off is made (the strict
            # add_task, or fields it can't read); everything after it logs
            # and carries on. So a raise here means nothing downstream has the
            # query: end it rather than leave the message pending under this
            # live consumer, where it used to sit until the query timed out.
            try:
                await wrap_up_task(stream, group, task, logger)
            except Exception as e:
                span.record_exception(e)
                span.set_status(Status(StatusCode.ERROR, str(e)))
                logger.error(f"Task {task[0]}: Failed to wrap up task: {e}")
                await handle_task_failure(stream, group, task, logger, error=e)
        finally:
            limiter.release()
            logger.debug(f"Finished task {task[0]} in {time.time() - start}")


def recursive_get_edge_support_graphs(
    edge: str,
    edges: set,
    auxgraphs: set,
    message_edges: dict,
    message_auxgraphs: dict,
    nodes: set,
):
    """Recursive method to find auxiliary graphs to keep when filtering. Each auxiliary
    graph then has its edges filterd."""
    if edge in edges:
        # Already visited; short-circuit to avoid exponential re-traversal
        # when many edges/aux graphs share the same support structure.
        return edges, auxgraphs, nodes
    edges.add(edge)
    edge_data = message_edges[edge]
    nodes.add(edge_data["subject"])
    nodes.add(edge_data["object"])
    for auxgraph in edge_support_graphs(edge_data):
        if auxgraph not in message_auxgraphs:
            raise KeyError(f"auxgraph {auxgraph} not in auxiliary_graphs")
        edges, auxgraphs, nodes = recursive_get_auxgraph_edges(
            auxgraph,
            edges,
            auxgraphs,
            message_edges,
            message_auxgraphs,
            nodes,
        )
    return edges, auxgraphs, nodes


def recursive_get_auxgraph_edges(
    auxgraph: str,
    edges: set,
    auxgraphs: set,
    message_edges: dict,
    message_auxgraphs: dict,
    nodes: set,
):
    """Recursive method to find edges to keep when filtering. Each edge then
    has support graphs filtered."""
    if auxgraph in auxgraphs:
        return edges, auxgraphs, nodes
    auxgraphs.add(auxgraph)
    aux_edges = (message_auxgraphs.get(auxgraph) or {}).get("edges") or []
    for aux_edge in aux_edges:
        if aux_edge not in message_edges:
            raise KeyError(f"aux_edge {aux_edge} not in knowledge_graph.edges")
        edges, auxgraphs, nodes = recursive_get_edge_support_graphs(
            aux_edge, edges, auxgraphs, message_edges, message_auxgraphs, nodes
        )
    return edges, auxgraphs, nodes


def is_support_edge(edge) -> bool:
    """Checks if a given edge is a support edge."""
    return bool(edge_support_graphs(edge))


def validate_message(message, logger):
    """Validate a given message for missing nodes."""
    valid = True
    for edge_id, edge in message["message"]["knowledge_graph"]["edges"].items():
        try:
            # print(f"Checking {edge_id}")
            assert edge["subject"] in message["message"]["knowledge_graph"]["nodes"]
            assert edge["object"] in message["message"]["knowledge_graph"]["nodes"]
            for value in edge_support_graphs(edge):
                if value not in (message["message"].get("auxiliary_graphs") or {}):
                    raise AssertionError(f"Aux graph {value} is not in the aux graphs.")
        except AssertionError as e:
            valid = False
            logger.error(f"Edge {edge_id} has issues: {e}")
    if not valid:
        with open("invalid_message.json", "w", encoding="utf-8") as f:
            json.dump(message, f, indent=2)


_SIGNATURE_OPTIONS = orjson.OPT_SORT_KEYS | orjson.OPT_NON_STR_KEYS


def _dict_signature(d) -> bytes:
    """A stable signature for ``d``: its JSON with sorted keys.

    orjson is several times faster than the stdlib's ``json.dumps``, which
    was most of ``merge_kgraph``'s time on large merges. ``default=str``
    keeps it forgiving of the rare non-JSON value (a set, a datetime); what
    orjson still refuses (an integer over 64 bits) gets the stdlib's
    signature instead.
    """
    try:
        return orjson.dumps(d, default=str, option=_SIGNATURE_OPTIONS)
    except TypeError:
        return json.dumps(d, sort_keys=True, default=str).encode()


def combine_unique_dicts(list1, list2, logger: logging.Logger):
    """Combine two lists of dicts, keeping only unique dictionaries.

    Two dicts are the same when their sorted-keys JSON is (``_dict_signature``),
    so key order doesn't matter.
    """
    seen = set()
    result = []
    for d in (*list1, *list2):
        try:
            sig = _dict_signature(d)
        except (TypeError, ValueError):
            logger.error(f"Failed to hash this: {d}")
            continue
        if sig not in seen:
            seen.add(sig)
            result.append(d)
    return result


def merge_kgraph(og_message, new_message, source, logger: logging.Logger):
    """Merge ``new_message`` into ``og_message`` in place and return it.

    Previously this allocated a deep copy of ``og_message`` and mutated that.
    The deep copy dominated runtime on large kgraphs (thousands of edges,
    each with attribute lists). The accumulator-style call sites
    (``acc = merge_kgraph(acc, kg, ...)``) discard ``og_message`` after
    each call, so mutating it directly is safe and dramatically faster.
    Newly adopted nodes/edges are not copied either -- ``new_message``
    is also discarded by the caller after merging.
    """
    aggregator_source = {
        "resource_id": source,
        "resource_role": "aggregator_knowledge_source",
        "upstream_resource_ids": ["infores:retriever"],
    }
    og_nodes = og_message["nodes"]
    og_edges = og_message["edges"]

    for key, value in new_message["nodes"].items():
        existing = og_nodes.get(key)
        if existing is None:
            og_nodes[key] = value
            continue
        # Overlapping node: merge fields onto the existing entry. ``name``,
        # ``categories`` and ``attributes`` are all optional in TRAPI, and a
        # subservice is free to omit one entirely or send it as null. Read
        # every field with .get() so a node that leaves one out merges as an
        # absent value instead of raising KeyError -- a single such node used
        # to abort the whole batch merge and, because the failure path
        # re-enqueues the wake task, wedged the query in a retry loop.
        new_name = value.get("name")
        if new_name:
            existing["name"] = new_name
        new_categories = value.get("categories")
        if new_categories:
            existing_categories = existing.get("categories")
            if existing_categories:
                existing["categories"] = list(
                    set(existing_categories) | set(new_categories)
                )
            else:
                existing["categories"] = new_categories
        new_attrs = value.get("attributes")
        if new_attrs:
            existing_attrs = existing.get("attributes")
            if existing_attrs:
                existing["attributes"] = combine_unique_dicts(
                    existing_attrs, new_attrs, logger
                )
            else:
                existing["attributes"] = new_attrs

    for key, value in new_message["edges"].items():
        existing = og_edges.get(key)
        if existing is None:
            og_edges[key] = value
            sources = value.get("sources")
            # Append the aggregator source if it isn't already present.
            # Avoids the heavy combine_unique_dicts hashing for what is
            # almost always a 3-element list. The presence check goes first:
            # it is the cheap one, and it settles every edge of a graph
            # being re-adopted (merge_message re-adopts its accumulated graph
            # each pass), so the attribute scan in is_support_edge only runs
            # for edges that may need the source.
            if (
                sources
                and aggregator_source not in sources
                and not is_support_edge(value)
            ):
                sources.append(aggregator_source)
            continue
        # Overlapping edge: merge attributes and sources. Same as for nodes,
        # read optional fields with .get() rather than subscripting. The
        # edge's own statement -- predicate, qualifiers and TRAPI 2.0's
        # knowledge_level / agent_type -- stays as first seen: an overlapping
        # edge is the same statement, and a later copy with a different
        # knowledge level is not grounds to relabel the one already bound.
        new_attrs = value.get("attributes")
        if new_attrs:
            existing_attrs = existing.get("attributes")
            if existing_attrs:
                existing["attributes"] = combine_unique_dicts(
                    existing_attrs, new_attrs, logger
                )
            else:
                existing["attributes"] = new_attrs

        new_sources = value.get("sources")
        if new_sources:
            existing_sources = existing.get("sources")
            if existing_sources:
                # TODO: there might need to be some sort of upstream resource id merging to do past this?
                existing["sources"] = combine_unique_dicts(
                    existing_sources, new_sources, logger
                )
            else:
                existing["sources"] = new_sources

    return og_message


def filter_kgraph_orphans(message, logger: logging.Logger):
    """Given a result-pruned message, filter out orphaned kgraph nodes and edges."""
    try:
        results = message.get("message", {}).get("results", [])
        message_auxgraphs = message.get("message", {}).get("auxiliary_graphs", {})
        kg_edges = (
            message.get("message", {}).get("knowledge_graph", {}).get("edges", {})
        )
        nodes = set()
        edges = set()
        auxgraphs = set()
        temp_auxgraphs = set()
        temp_edges = set()
        # 1. Result node bindings
        for result in results:
            for binding in (result.get("node_bindings") or {}).values():
                nodes.update(binding_ids(binding))
        # 2. Result.Analysis edge bindings
        for result in results:
            for analysis in result.get("analyses") or []:
                for binding in (analysis.get("edge_bindings") or {}).values():
                    temp_edges.update(binding_ids(binding))
                for binding in (analysis.get("path_bindings") or {}).values():
                    temp_auxgraphs.update(binding_ids(binding))
        # 3. Result.Analysis support graphs
        for result in results:
            for analysis in result.get("analyses") or []:
                for auxgraph in analysis.get("support_graphs") or []:
                    temp_auxgraphs.add(auxgraph)
        # 4. Support graphs from edges in 2
        for edge in temp_edges:
            try:
                edges, auxgraphs, nodes = recursive_get_edge_support_graphs(
                    edge,
                    edges,
                    auxgraphs,
                    kg_edges,
                    message_auxgraphs,
                    nodes,
                )
            except KeyError as e:
                logger.warning(f"Failed to get edge support graph {edge}: {e}")
                continue
        # 5. For all the auxgraphs collect their edges and nodes
        for auxgraph in temp_auxgraphs:
            try:
                edges, auxgraphs, nodes = recursive_get_auxgraph_edges(
                    auxgraph,
                    edges,
                    auxgraphs,
                    kg_edges,
                    message_auxgraphs,
                    nodes,
                )
            except KeyError as e:
                logger.warning(f"Failed to get auxgraph edges {auxgraph}: {e}")
                continue

        # make sure message and knowledge graph exist
        message["message"] = message.get("message") or {}
        message["message"]["knowledge_graph"] = message["message"].get(
            "knowledge_graph"
        ) or {
            "nodes": {},
            "edges": {},
        }
        # Now remove all knowledge_graph nodes/edges (and auxiliary graphs) that
        # aren't in our keep-sets. Delete in place rather than rebuilding each
        # dict with a comprehension: the knowledge graph is usually the largest
        # part of the response, and a comprehension would hold the full original
        # dict and the filtered copy at the same time -- doubling the dict
        # overhead for the biggest structure right before we re-encode it.
        # Deleting the orphans drops them (and everything they reference) now.
        kg_nodes = (
            message.get("message", {}).get("knowledge_graph", {}).get("nodes", {})
        )
        for nid in [nid for nid in kg_nodes if nid not in nodes]:
            del kg_nodes[nid]
        kg_edges = (
            message.get("message", {}).get("knowledge_graph", {}).get("edges", {})
        )
        for eid in [eid for eid in kg_edges if eid not in edges]:
            del kg_edges[eid]
        # validate_message(message)
        kg_auxgraphs = message["message"].get("auxiliary_graphs")
        if kg_auxgraphs:
            for auxgraph in [a for a in kg_auxgraphs if a not in auxgraphs]:
                del kg_auxgraphs[auxgraph]
        if not kg_auxgraphs:
            # TRAPI 2.0 gives auxiliary_graphs a minProperties of 1, so a
            # message left with none has no auxiliary_graphs at all.
            message["message"].pop("auxiliary_graphs", None)
        # is_invalid = validate_message(message)
        # if is_invalid:
        #     before_is_invalid = validate_message(initial_message)
        #     if not before_is_invalid:
        #         with open("before_filtering_message.json", "w") as f:
        #             json.dump(initial_message, f, indent=2)
        #         with open("invalid_after_message.json", "w") as f:
        #             json.dump(message, f, indent=2)
        #     else:
        #         print("this message was bad to begin with")
        #         with open("invalid_before_message.json", "w") as f:
        #             json.dump(initial_message, f, indent=2)
    except KeyError as e:
        # can't find the right structure of message
        logger.error(f"Error filtering kgraph orphans: {e}")
        # return message, 400


def is_set_input_query(query_graph) -> bool:
    """Whether ``query_graph`` is a set-input query (an MCQ): one hop from a
    query node with ``set_interpretation: MANY`` and ``member_ids``."""
    query_graph = query_graph or {}
    nodes = query_graph.get("nodes") or {}
    edges = query_graph.get("edges") or {}
    if len(nodes) != 2 or len(edges) != 1:
        return False
    return any(
        (qnode or {}).get("set_interpretation") == "MANY"
        and bool((qnode or {}).get("member_ids"))
        for qnode in nodes.values()
    )


def examine_query(message):
    """Decides whether the input is an infer. Returns the grouping node"""
    # Currently, we support:
    # queries that are any shape with all lookup edges
    # OR
    # A 1-hop infer query.
    # OR
    # Pathfinder query
    try:
        # this can still fail if the input looks like e.g.:
        #  "query_graph": None
        qedges = message.get("message", {}).get("query_graph", {}).get("edges", {})
    except KeyError:
        qedges = {}
    try:
        # this can still fail if the input looks like e.g.:
        #  "query_graph": None
        qpaths = message.get("message", {}).get("query_graph", {}).get("paths", {})
    except KeyError:
        qpaths = {}
    if len(qpaths) > 1:
        raise Exception("Only a single path is supported")
    if (len(qpaths) > 0) and (len(qedges) > 0):
        raise Exception("Mixed mode pathfinder queries are not supported")
    pathfinder = len(qpaths) == 1
    n_infer_edges = 0
    for edge_id in qedges:
        if qedges.get(edge_id, {}).get("knowledge_type", "lookup") == "inferred":
            n_infer_edges += 1
    if n_infer_edges > 1 and n_infer_edges:
        raise Exception("Only a single infer edge is supported")
    if (n_infer_edges > 0) and (n_infer_edges < len(qedges)):
        raise Exception("Mixed infer and lookup queries not supported")
    infer = n_infer_edges == 1
    if not infer:
        return infer, None, None, pathfinder
    qnodes = message.get("message", {}).get("query_graph", {}).get("nodes", {})
    question_node = None
    answer_node = None
    for qnode_id, qnode in qnodes.items():
        if qnode.get("ids", None) is None:
            answer_node = qnode_id
        else:
            question_node = qnode_id
    if answer_node is None:
        raise Exception("Both nodes of creative edge pinned")
    if question_node is None:
        raise Exception("No nodes of creative edge pinned")
    return infer, question_node, answer_node, pathfinder
