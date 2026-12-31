"""Set up logging."""

import logging
import logging.config
import multiprocessing
import os
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any

from .config import settings


def trapi_log_level(levelno: int) -> str:
    """The TRAPI LogLevel for a ``logging`` level number.

    TRAPI's enum is ERROR/WARNING/INFO/DEBUG, so CRITICAL reports as ERROR and
    anything below DEBUG as DEBUG.
    """
    if levelno >= logging.ERROR:
        return "ERROR"
    if levelno >= logging.WARNING:
        return "WARNING"
    if levelno >= logging.INFO:
        return "INFO"
    return "DEBUG"


class ReasonerLogEntryFormatter(logging.Formatter):
    """Format to match Reasoner API LogEntry"""

    def format(self, record):
        log_entry = {}

        # If given a string use that as the message
        if isinstance(record.msg, str):
            log_entry["message"] = record.msg

        # If given a dict, just use that as the log entry
        # Make sure everything is serializeable
        if isinstance(record.msg, dict):
            log_entry |= record.msg

        # Add timestamp
        iso_timestamp = datetime.fromtimestamp(
            record.created, tz=timezone.utc
        ).isoformat()
        log_entry["timestamp"] = iso_timestamp

        # Add level. TRAPI's LogLevel has no CRITICAL, so the loudest records
        # are reported as ERROR (their text still says why, e.g. the
        # RESPONSE_TOO_LARGE marker).
        log_entry["level"] = trapi_log_level(record.levelno)

        return log_entry


class QueryLogHandler(logging.Handler):
    """Log Handler."""

    def __init__(self, log_queue):
        logging.Handler.__init__(self)
        self.log_queue = log_queue
        self.name = "query_log_handler"

    def emit(self, record):
        # put newer messages in front
        self.log_queue.appendleft(self.format(record))

    def contents(self):
        """Get stored logs from handler."""
        return self.log_queue

    def ingest(self, entries):
        """Merge already-formatted log entries into the queue.

        Used to fold in log records produced somewhere the handler couldn't be
        attached directly -- e.g. a ProcessPoolExecutor child that formats its
        own records and hands them back across the process boundary. ``entries``
        must be oldest-first; each is placed at the front so the queue stays
        newest-first, matching ``emit``.
        """
        for entry in entries:
            self.log_queue.appendleft(entry)

    def drain(self):
        """Pop everything queued and return it oldest-first.

        Reading is destructive on purpose. These handlers hang off loggers that
        ``logging.getLogger`` hands back as process-wide singletons, so the same
        queue is flushed repeatedly -- once per task a worker runs for the same
        query. Leaving entries behind meant every flush re-persisted every
        record the queue had accumulated since the process started, which is how
        one log line ended up in a query's logs several times over. Callers that
        fail to persist what they drained put it back with ``ingest``.
        """
        entries = list(self.log_queue)
        entries.reverse()
        self.log_queue.clear()
        return entries


# Create unique logger for each query
# https://stackoverflow.com/a/37967421
class QueryLogger(object):
    """Query-specific logger."""

    def __init__(self, maxlen=None):
        self._log_queue = deque(maxlen=maxlen)
        self._log_handler = QueryLogHandler(self._log_queue)
        self._log_handler.setFormatter(ReasonerLogEntryFormatter())

    @property
    def log_handler(self):
        """Return the internal log handler."""
        return self._log_handler


# TRAPI's LogLevel enum (plus CRITICAL), mapped to the ``logging`` levels the
# pipeline filters against. The one place level names are understood, so the
# server, the workers and the log entries subservices send back all agree.
LOG_LEVELS = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}


def resolve_log_level(name, default: int = logging.INFO) -> int:
    """Turn a TRAPI log level name into a ``logging`` level number.

    Anything unusable -- absent, empty, or a name we don't know -- falls back to
    ``default`` rather than raising: a query asking for a level we can't parse
    should still run.
    """
    if not name:
        return default
    return LOG_LEVELS.get(str(name).upper(), default)


def transient_logger(name: str, parent: logging.Logger) -> logging.Logger:
    """A logger for one task or request, freed once nothing references it.

    ``logging.getLogger`` registers every name it is given with the logging
    manager for the life of the process. Named per query, task or callback,
    those loggers -- and the query log handler and its queue hanging off each
    -- were never freed, so a pod's memory grew with every query it served
    (#216). This one is built directly and never registered: records still
    propagate to ``parent`` (and from there to the console), and the logger
    goes away with the task or request that holds it.
    """
    logger = _TransientLogger(name)
    logger.parent = parent
    return logger


class _TransientLogger(logging.Logger):
    """A logger the logging manager doesn't track (see ``transient_logger``)."""

    def setLevel(self, level):
        super().setLevel(level)
        # The manager clears the level caches of the loggers it tracks, which
        # don't include this one: clear ours, or a level raised or lowered
        # after the first record would be ignored.
        self._cache.clear()


def get_query_handler(logger: logging.Logger):
    """Return the query log handler attached to ``logger``, or None."""
    return next(
        (h for h in logger.handlers if getattr(h, "name", None) == "query_log_handler"),
        None,
    )


def attach_query_handler(logger: logging.Logger) -> QueryLogHandler:
    """Give ``logger`` a query log handler, reusing one it already has.

    ``logging.getLogger`` returns the same object for a given name for the life
    of the process, so callers that build "a logger per task" or "per request"
    keep landing on one shared logger. Adding a fresh handler each time stacked
    them up: every record was then queued once per attached handler, the list
    grew without bound, and ``save_logs`` -- which flushes whichever handler
    comes first -- kept re-reading the oldest queue. One handler per logger,
    drained on flush, stores each record exactly once.
    """
    handler = get_query_handler(logger)
    if handler is None:
        handler = QueryLogger().log_handler
        logger.addHandler(handler)
    return handler


@contextmanager
def pool_task_logger(stream: str, log_level: int):
    """The logger for one task run in a process-pool child, and its handler.

    A task's own logger can't be handed to a pool child: it is unregistered
    (see ``transient_logger``), so it can't be pickled, and its query log
    handler lives in the parent anyway. A pool entrypoint takes the task's log
    *level* instead, logs through this, and returns ``handler.drain()`` for the
    parent to fold into the query's logs with ``ingest_query_logs``.

    ``logging.getLogger`` hands back the same object for the whole life of the
    child, so the handler is call-scoped and removed on exit -- otherwise
    handlers would accumulate across the child's successive tasks and one
    query's logs would leak into the next.
    """
    handler = QueryLogger().log_handler
    logger = get_worker_logger(f"{stream}.worker.{os.getpid()}")
    logger.setLevel(log_level)
    logger.addHandler(handler)
    try:
        yield logger, handler
    finally:
        logger.removeHandler(handler)


def ingest_query_logs(logger: logging.Logger, entries) -> None:
    """Fold a pool child's drained log entries into ``logger``'s query logs."""
    handler = get_query_handler(logger)
    if handler is not None and entries:
        handler.ingest(entries)


def take_callback_logs(
    callback_response: dict[str, Any],
    callback_id: str,
    log_level: int,
    logger: logging.Logger,
) -> list[dict]:
    """Take the log entries a subservice returned with its callback message.

    The KG retrieval services report what they did -- which KPs they called,
    what timed out, why an edge came back empty -- in the TRAPI ``logs`` list of
    the response they post back to ``/callback``. Merging only ever builds a
    fresh message, so those entries used to be dropped on the floor and never
    reached the query's log list. Lift them out here so the caller can fold them
    in alongside the merge's own records.

    Each entry is tagged with the callback id it arrived under, the same
    ``[callback_id]`` prefix the lookup worker and the callback handler use.
    One query fans out into many retrievals whose logs all land in one list, so
    the tag is what ties a line back to the retrieval that emitted it -- and
    joins it to the dispatch and merge lines on either side.

    The field is removed from the callback message itself: the merged
    response's logs are added from the log store when the query finishes, so a
    leftover list here would show up twice in that payload (the direct-lookup
    path returns the callback message as the accumulator verbatim).

    Entries below the query's requested ``log_level`` are dropped, matching what
    the rest of the pipeline persists.
    """
    logs = callback_response.pop("logs", None)
    if not logs:
        return []
    if not isinstance(logs, list):
        logger.warning(
            f"Callback {callback_id} returned a non-list 'logs' field; ignoring it."
        )
        return []
    entries = []
    for log in logs:
        if not isinstance(log, dict):
            # Not a TRAPI LogEntry, but there's still something a human wrote in
            # there -- keep it rather than silently dropping it.
            entries.append({"message": f"[{callback_id}] {log}", "level": "INFO"})
            continue
        # An entry whose level we don't recognize (or that has none) isn't
        # filtered -- we can't tell how loud it is, so we keep it.
        level = LOG_LEVELS.get(str(log.get("level", "")).upper())
        if level is not None and level < log_level:
            continue
        message = log.get("message")
        log["message"] = f"[{callback_id}] {message}" if message else f"[{callback_id}]"
        entries.append(log)
    max_logs = settings.merge_max_callback_logs
    if max_logs > 0 and len(entries) > max_logs:
        dropped = len(entries) - max_logs
        entries = entries[:max_logs]
        logger.warning(
            f"Callback {callback_id} returned {dropped} log entries beyond the "
            f"{max_logs}-entry cap; the rest were dropped."
        )
    return entries


def get_logging_config():
    """
    Returns logging configuration.
    File handler is only included when running locally (not in Kubernetes).
    """
    # Check if running in Kubernetes
    is_kubernetes = bool(os.getenv("KUBERNETES_SERVICE_HOST"))
    # Only the main process writes the rotating log file. A spawned process-pool
    # child re-runs this on import; if every child also attached the file
    # handler, many processes would drive one RotatingFileHandler on the same
    # (locally bind-mounted) file -- and that handler isn't multiprocess-safe.
    # Children log to console, which the container/collector already captures.
    is_main = multiprocessing.current_process().name == "MainProcess"
    use_file = (not is_kubernetes) and is_main

    # Base handlers that are always included
    handlers = {
        "console": {
            "class": "logging.StreamHandler",
            "level": "DEBUG",
            "formatter": "default",
        }
    }

    # Add file handler only for local development in the main process
    if use_file:
        # create the logs folder
        os.makedirs("logs", exist_ok=True)
        handlers["file"] = {
            "class": "logging.handlers.RotatingFileHandler",
            "level": "DEBUG",
            "formatter": "default",
            "filename": "./logs/shepherd.log",
            "mode": "a",
            "encoding": "utf-8",
            "maxBytes": 100000000,
            "backupCount": 9,
        }

    # Determine which handlers to use for the logger
    logger_handlers = ["console", "file"] if use_file else ["console"]

    logging_config = {
        "version": 1,
        "formatters": {
            "default": {"format": "[%(asctime)s: %(levelname)s/%(name)s]: %(message)s"}
        },
        "handlers": handlers,
        # The output handlers live on root, and root alone. Previously they were
        # attached to ``shepherd`` and root was left unconfigured, so any record
        # logged outside that namespace -- a stray ``logging.info``, a
        # third-party library, a logger named for its module or its Redis stream
        # -- reached a handler-less root and was dropped by logging's
        # ``lastResort`` fallback, which only emits WARNING+ and ignores our
        # formatter. That silently swallowed every worker's entire startup
        # phase; see ``get_worker_logger``.
        #
        # Root's level applies only to records logged directly on root, not to
        # ones propagated up from a child (those are level-checked at the
        # originating logger). So WARNING here means third-party libraries are
        # quiet below WARNING -- httpx logs a line per request at INFO, which
        # would bury our own output -- while ``shepherd.*`` still emits at DEBUG
        # via the entry below. Everything then reaches these handlers by
        # propagation, which also keeps pytest's ``caplog`` working.
        "root": {
            "level": "WARNING",
            "handlers": logger_handlers,
        },
        "loggers": {
            # No handlers: records propagate to root's. Only the level is set
            # here, which is what lets our own logging through at DEBUG while
            # leaving third-party loggers at root's WARNING.
            "shepherd": {
                "level": "DEBUG",
            },
            # psycopg's pool retries to keep min_size connections warm and logs
            # a WARNING on every failed attempt. When the DB is down that floods
            # the logs from every service; raise the threshold so only genuine
            # pool errors surface (our own code already logs the outage once).
            "psycopg.pool": {
                "level": "ERROR",
                "handlers": logger_handlers,
                "propagate": False,
            },
        },
        "incremental": False,
        "disable_existing_loggers": False,
    }

    return logging_config


def get_worker_logger(name: str) -> logging.Logger:
    """Return a logger under the configured ``shepherd`` namespace.

    ``setup_logging`` only attaches handlers to ``shepherd`` (and, as a
    WARNING-level backstop, root), so a logger named for the stream alone
    (``logging.getLogger("arax.pathfinder")``) inherits no handler at INFO and
    its records vanish. Every worker's startup phase -- dataset downloads, pool
    sizing, poll-loop errors -- logged through exactly such a logger, so a
    worker that hung before reaching ``get_tasks`` produced no output at all
    and looked identical to a healthy idle one.

    Passing a name that is already namespaced is a no-op, so this is safe to
    apply to existing ``shepherd.``-prefixed names.
    """
    if name == "shepherd" or name.startswith("shepherd."):
        return logging.getLogger(name)
    return logging.getLogger(f"shepherd.{name}")


def setup_logging():
    """Set up logging."""
    config = get_logging_config()
    logging.config.dictConfig(config)
