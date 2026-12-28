"""Postgres DB Manager."""

import asyncio
import io
import logging
import threading
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Tuple, Union

import orjson
import redis
import redis.asyncio as aioredis
import zstandard
from psycopg import OperationalError
from psycopg_pool import AsyncConnectionPool

from . import completion, redis_clients
from .cpu import available_cpu_count
from .config import settings
from .logger import get_query_handler, resolve_log_level
from .trapi import (
    empty_message,
    prepare_stored_response,
    query_log_level,
    query_parameters,
)

PG_RETRIES = 5
# Retries for the handful of Redis writes that are correctness-critical
# (e.g. the ready-callback index): 3 attempts with 0.1s/0.2s backoff rides
# out a slow-command blip without stalling an HTTP handler for long.
REDIS_RETRIES = 3

# Postgres SQLSTATE 53100 is ``disk_full``. A full data volume surfaces as
# psycopg.errors.DiskFull, which subclasses OperationalError -- so it lands in
# the OperationalError branches of the retry loops below, where retrying can
# never help. We detect it explicitly and emit one stable, greppable marker so
# a cluster-wide outage caused by a full disk is obvious in every worker's logs
# instead of hiding behind generic "connection error" noise.
PG_DISK_FULL_SQLSTATE = "53100"


def new_id() -> str:
    """A fresh query, response or callback id.

    These all key the same data store (Redis db 1) and live there for
    ``redis_ttl``. They used to be the first 8 hex characters of a UUID --
    32 bits, which at Shepherd's volumes makes a collision likely, and a
    collision silently overwrote another query's stored query, response or
    callback. A full random UUID (122 bits) makes that negligible.
    """
    return str(uuid.uuid4())


def is_disk_full_error(exc: BaseException) -> bool:
    """True if *exc* is a Postgres error caused by a full data volume."""
    return getattr(exc, "sqlstate", None) == PG_DISK_FULL_SQLSTATE


class DatabaseUnavailableError(Exception):
    """Postgres couldn't be reached (or refused the write) after the retries.

    Raised instead of returning a default the caller can't tell from a real
    answer -- an empty list read as "no callbacks outstanding", ``None`` read
    as "no such query" -- which turned a Postgres outage of more than a few
    seconds into silently wrong behavior.
    """


def log_pg_disk_full(
    logger: logging.Logger, operation: str, exc: BaseException
) -> None:
    logger.critical(
        f"PG_DISK_FULL operation={operation} sqlstate={getattr(exc, 'sqlstate', None)}: "
        f"{exc} -- Postgres is rejecting writes because its data volume is full"
    )


CONNINFO = (
    f"postgresql://postgres:{settings.postgres_password}@"
    f"{settings.postgres_host}:{settings.postgres_port}/"
    f"postgres"  # Add database name
    f"?keepalives_idle=120"  # Start keepalive after 2 minutes
    f"&keepalives_interval=30"  # Send keepalive every 30 seconds
    f"&keepalives_count=3"  # Mark dead after 3 failed keepalives
    f"&connect_timeout=10"  # Connection timeout
)
if settings.postgres_statement_timeout_ms > 0:
    # Session default for every pooled connection; see the setting's comment.
    CONNINFO += (
        f"&options=-c%20statement_timeout%3D{settings.postgres_statement_timeout_ms}"
    )


def pool_sizes(config=settings) -> Tuple[int, int]:
    """This process's (min, max) Postgres pool size.

    With a fleet connection budget (#223 C11-3) the max is this process's
    share of it, ``budget x pool_shares // fleet_shares`` (at least 1), and
    the min is capped at that max. Otherwise the explicit sizes.
    """
    budget = config.postgres_connection_budget
    fleet = config.postgres_fleet_shares
    if budget <= 0:
        return config.postgres_pool_min_size, config.postgres_pool_max_size
    if fleet <= 0:
        raise ValueError(
            "POSTGRES_CONNECTION_BUDGET is set but POSTGRES_FLEET_SHARES is not: "
            "the budget can't be divided without the fleet's total shares"
        )
    if config.postgres_pool_shares > fleet:
        raise ValueError(
            f"POSTGRES_POOL_SHARES ({config.postgres_pool_shares}) exceeds "
            f"POSTGRES_FLEET_SHARES ({fleet})"
        )
    max_size = max(1, budget * config.postgres_pool_shares // fleet)
    return min(config.postgres_pool_min_size, max_size), max_size


POOL_MIN_SIZE, POOL_MAX_SIZE = pool_sizes()

# When a pooled connection last went idle: set when it is opened and each
# time it goes back to the pool (``_mark_idle``).
_IDLE_SINCE = "_shepherd_idle_since"


async def _mark_idle(conn) -> None:
    """Pool ``configure`` and ``reset`` hook: remember when the connection
    went idle (opened, or back from use)."""
    setattr(conn, _IDLE_SINCE, time.monotonic())


async def check_idle_connection(conn) -> None:
    """Pool ``check`` hook: ping a connection only if it sat idle.

    A connection back from use moments ago is very likely alive, so it skips
    the round trip; one idle ``postgres_pool_check_idle_sec`` or longer
    (including one opened at startup and never used since) is pinged, and
    the pool replaces it if the ping fails.
    """
    idle_since = getattr(conn, _IDLE_SINCE, None)
    if (
        idle_since is not None
        and time.monotonic() - idle_since < settings.postgres_pool_check_idle_sec
    ):
        return
    # an empty query outside any transaction: one round trip, and nothing
    # left open for the caller
    await AsyncConnectionPool.check_connection(conn)


pool = AsyncConnectionPool(
    conninfo=CONNINFO,
    timeout=settings.postgres_pool_timeout,
    min_size=POOL_MIN_SIZE,
    max_size=POOL_MAX_SIZE,
    max_idle=300,
    max_lifetime=3600,
    # Ping on checkout only after an idle spell (check_idle_connection): an
    # unconditional SELECT 1 was a quarter of every pooled use's round trips
    # (BEGIN/SELECT 1/query/COMMIT), while what it guards against -- a
    # connection that died while pooled -- is one that sat idle.
    check=check_idle_connection,
    configure=_mark_idle,
    reset=_mark_idle,
    # initialize with the connection closed
    open=False,
)


async def lift_statement_timeout(conn) -> None:
    """Exempt the rest of *conn*'s current transaction from the statement cap.

    For maintenance statements whose run time grows with table size (schema
    upgrades waiting on the fleet-wide advisory lock, retention purges), which
    must not be cancelled by a cap sized for the request paths. ``SET LOCAL``
    ends with the transaction, so the connection goes back to the pool capped.
    """
    if settings.postgres_statement_timeout_ms > 0:
        await conn.execute("SET LOCAL statement_timeout = 0")


@asynccontextmanager
async def timed_connection(operation: str, logger: logging.Logger):
    """``pool.connection()`` that reports how long it waited for and held one.

    Logs ``PG_SLOW`` when either time passes ``postgres_slow_ms``, so a
    pool-exhaustion incident shows which side is slow: a long ``held_ms``
    alongside ``EVENT_LOOP_LAG`` lines is this process not getting back to the
    connection; a long ``held_ms`` without them is Postgres itself.
    """
    start = time.monotonic()
    async with pool.connection(settings.postgres_pool_timeout) as conn:
        acquired = time.monotonic()
        try:
            yield conn
        finally:
            threshold = settings.postgres_slow_ms / 1000
            waited = acquired - start
            held = time.monotonic() - acquired
            if threshold > 0 and (waited >= threshold or held >= threshold):
                logger.warning(
                    f"PG_SLOW op={operation} wait_ms={waited * 1000:.0f} "
                    f"held_ms={held * 1000:.0f} pool_available="
                    f"{pool.get_stats().get('pool_available')}"
                )


async def monitor_event_loop_lag(logger: logging.Logger) -> None:
    """Warn whenever this process's event loop runs late.

    Sleeps a fixed interval and measures how much later than asked it woke up:
    that overshoot is how long something held the loop without yielding (CPU
    work done inline). While the loop is held, every coroutine holding a pooled
    connection is stuck holding it, so this is the other half of ``PG_SLOW``.
    Runs until cancelled.
    """
    threshold = settings.event_loop_lag_warn_ms / 1000
    if threshold <= 0:
        return
    interval = 0.5
    while True:
        before = time.monotonic()
        await asyncio.sleep(interval)
        lag = time.monotonic() - before - interval
        if lag >= threshold:
            logger.warning(f"EVENT_LOOP_LAG lag_ms={lag * 1000:.0f}")


# Which Redis each of these talks to is decided in
# shepherd_utils/redis_clients.py (one shared server by default).
data_db_pool = redis_clients.async_pool(
    redis_clients.DATA,
    max_connections=10,
    timeout=30,
    socket_timeout=5,
    socket_connect_timeout=10,
    socket_keepalive_options={},
    health_check_interval=30,
    retry_on_timeout=True,
)

logs_db_pool = redis_clients.async_pool(
    redis_clients.LOGS,
    max_connections=10,
    timeout=30,
    socket_timeout=5,
    socket_connect_timeout=10,
    socket_keepalive_options={},
    health_check_interval=30,
    retry_on_timeout=True,
)

data_db_client = aioredis.Redis(connection_pool=data_db_pool)
logs_db_client = aioredis.Redis(connection_pool=logs_db_pool)


# ---------------------------------------------------------------------------
# Sync Redis client (for use inside ProcessPoolExecutor workers)
#
# Lazily constructed so that importing this module in a freshly spawned worker
# does not open a connection unless the worker actually performs DB work. The
# client is reused for the lifetime of the worker process.
# ---------------------------------------------------------------------------

_sync_data_db_client: Union[redis.Redis, None] = None


def _get_sync_data_db() -> redis.Redis:
    """Return a process-local sync Redis client for the data db."""
    global _sync_data_db_client
    if _sync_data_db_client is None:
        _sync_data_db_client = redis_clients.sync_client(
            redis_clients.DATA,
            socket_timeout=5,
            socket_connect_timeout=10,
            socket_keepalive=True,
            health_check_interval=30,
        )
    return _sync_data_db_client


# ---------------------------------------------------------------------------
# Codecs
#
# Pure functions, no I/O. Shared by both the async and sync code paths so the
# wire format stays consistent across the process boundary.
# ---------------------------------------------------------------------------


_compressors = threading.local()


def _zstd_threads() -> int:
    threads = int(settings.zstd_threads)
    if threads < 0:
        threads = available_cpu_count()
    # One CPU: worker threads would only add the hand-off.
    return 0 if threads <= 1 else threads


def compress_blob(data: bytes) -> bytes:
    """zstd-compress ``data`` into one frame that records its content size,
    at ``settings.zstd_level`` with ``settings.zstd_threads`` worker threads.

    Every blob Shepherd stores goes through here, so the codec is set in one
    place. A ``ZstdCompressor`` is not safe to share between threads (the
    save paths compress in ``asyncio.to_thread``), so each thread keeps its
    own; it holds the worker-thread pool, which is why it is kept at all.
    """
    compressor = getattr(_compressors, "compressor", None)
    if compressor is None:
        compressor = zstandard.ZstdCompressor(
            level=int(settings.zstd_level), threads=_zstd_threads()
        )
        _compressors.compressor = compressor
    return compressor.compress(data)


def encode_message(obj: Any) -> bytes:
    """Serialize a message to compressed bytes for storage in Redis."""
    return compress_blob(orjson.dumps(obj))


def decompress_frame(blob: bytes) -> bytes:
    """Decompress a stored blob. A frame that omits its content size (a
    streaming one, as a callback's sender may post) can't be decompressed in
    one shot, so it is streamed instead."""
    if zstandard.frame_content_size(blob) == -1:
        return decompress_zstd(blob)
    return zstandard.decompress(blob)


# Compressed size over which ``get_message`` decompresses in a thread. Below
# it, the thread hop costs more than the decompression it moves.
OFF_LOOP_DECOMPRESS_BYTES = 1 << 20


def decode_message(blob: bytes) -> Any:
    """Deserialize a stored message blob back into a Python object."""
    return orjson.loads(decompress_frame(blob))


class DecompressedTooLargeError(Exception):
    """Raised by ``decompress_zstd`` when a frame's output exceeds the cap."""


# Chunk size for the bounded streaming decompress below.
_DECOMPRESS_CHUNK_BYTES = 1 << 20


def decompress_zstd(blob: bytes, max_bytes: int = 0) -> bytes:
    """Decompress a zstd frame into raw bytes.

    Uses a streaming reader so it handles both frames with an embedded content
    size and streaming frames that omit it (unlike the one-shot
    ``zstandard.decompress``).

    ``max_bytes`` bounds the *decompressed* output: zstd routinely packs TRAPI
    JSON 10-20x, so a body cap measured on the wire says little about what a
    compressed body will expand to in memory. The frame header's content size
    is checked first so an honest frame is rejected before any output is
    produced; the stream is then read in chunks and abandoned the moment the
    running total crosses the cap, so a frame that omits (or lies about) its
    content size can't expand unboundedly either. Raises
    ``DecompressedTooLargeError`` when the cap is exceeded; 0 disables it.
    """
    reader = zstandard.ZstdDecompressor().stream_reader(io.BytesIO(blob))
    if max_bytes <= 0:
        return reader.read()
    try:
        declared = zstandard.frame_content_size(blob)
    except zstandard.ZstdError:
        declared = -1
    if declared is not None and declared > max_bytes:
        raise DecompressedTooLargeError(
            f"zstd frame declares {declared} decompressed bytes, over the "
            f"{max_bytes}-byte limit"
        )
    chunks = []
    total = 0
    while True:
        chunk = reader.read(_DECOMPRESS_CHUNK_BYTES)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise DecompressedTooLargeError(
                f"zstd frame decompresses past the {max_bytes}-byte limit"
            )
        chunks.append(chunk)
    return b"".join(chunks)


class NotAJSONObjectError(ValueError):
    """Raised by ``encode_callback_body`` for a body that can't be a TRAPI
    message: it doesn't start like a JSON object."""


def _starts_like_json_object(head: bytes) -> bool:
    return head.lstrip()[:1] == b"{"


def encode_callback_body(
    body: bytes, zstd_encoded: bool, max_bytes: int = 0
) -> tuple[bytes, int]:
    """A callback body as a stored blob, without parsing it.

    Returns ``(blob, decompressed size)``. Parsing a large TRAPI message holds
    the GIL for seconds, long enough for the server's process supervisor to
    take a worker for hung and kill it, so the callback route stores the body
    as it came and leaves parsing to merge_message. A zstd body whose frame
    carries its content size already is a stored blob; any other body is
    (re)compressed into one, so ``get_response_size`` can still read its size
    from the header. zstd releases the GIL throughout, so run this in a thread.

    ``max_bytes`` bounds the decompressed size (0 disables it), raising
    ``DecompressedTooLargeError``. A body that doesn't start like a JSON
    object raises ``NotAJSONObjectError``, and a bad zstd frame
    ``zstandard.ZstdError``; anything wrong further in is merge_message's to
    find.
    """
    if not zstd_encoded:
        if not _starts_like_json_object(body[:64]):
            raise NotAJSONObjectError("request body is not a JSON object")
        return compress_blob(body), len(body)
    size = zstandard.frame_content_size(body)
    if size == -1:
        data = decompress_zstd(body, max_bytes)
        if not _starts_like_json_object(data[:64]):
            raise NotAJSONObjectError("request body is not a JSON object")
        return compress_blob(data), len(data)
    if max_bytes > 0 and size > max_bytes:
        raise DecompressedTooLargeError(
            f"zstd frame declares {size} decompressed bytes, over the "
            f"{max_bytes}-byte limit"
        )
    head = zstandard.ZstdDecompressor().stream_reader(io.BytesIO(body)).read(64)
    if not _starts_like_json_object(head):
        raise NotAJSONObjectError("request body is not a JSON object")
    return body, size


# Idempotent DDL applied on every startup. The image's init_db.sql only runs
# when the Postgres data volume is brand new, so deployments whose volume
# predates a schema addition never pick it up from there; re-running these
# here upgrades them in place. Everything in this list must be safe to re-run
# and effectively free once already applied.
# ``(index name, DDL)``. The name is what the pre-flight check below looks for
# in the catalog, so it must match the index the DDL creates.
_SCHEMA_UPGRADES = (
    (
        "idx_callbacks_callback_id",
        "CREATE INDEX IF NOT EXISTS idx_callbacks_callback_id ON callbacks (callback_id)",
    ),
    (
        "idx_callbacks_query_id",
        "CREATE INDEX IF NOT EXISTS idx_callbacks_query_id ON callbacks (query_id)",
    ),
    # GET /response/{id} maps a response back to its query (to repeat the
    # query's TRAPI 2.0 parameters); see get_response_query_parameters.
    (
        "idx_shepherd_brain_response_id",
        "CREATE INDEX IF NOT EXISTS idx_shepherd_brain_response_id "
        "ON shepherd_brain (response_id)",
    ),
    # The monitor's recent-query counts (last 1h/24h, per ARA) are time
    # windows; without this each one was a scan of the whole retention window.
    # Carrying ``domain`` lets the per-ARA count be an index-only scan.
    (
        "idx_shepherd_brain_start_time",
        "CREATE INDEX IF NOT EXISTS idx_shepherd_brain_start_time "
        "ON shepherd_brain (start_time) INCLUDE (domain)",
    ),
    # Just the unfinished queries, which are a sliver of the table: what the
    # abandoned-query reaper and the post-Redis-restart sweep look for. Their
    # predicate must match this one for the planner to use it.
    (
        "idx_shepherd_brain_unfinished",
        "CREATE INDEX IF NOT EXISTS idx_shepherd_brain_unfinished "
        "ON shepherd_brain (start_time) "
        "WHERE state NOT IN ('COMPLETED', 'ABANDONED')",
    ),
)


def _ars_schema_statements():
    """The ARS table DDL bundled with shepherd_utils (see ars/schema.sql).

    Statements are split on the blank-line-then-CREATE boundary so each
    executes separately; all are IF NOT EXISTS and safe to re-run. The
    ``idx_ars_message_ref`` index doubles as the pre-flight marker for
    whether this block has been applied.
    """
    import pathlib

    sql = (pathlib.Path(__file__).resolve().parent / "ars" / "schema.sql").read_text()
    # Drop comment lines FIRST: a ';' inside a comment must not split.
    sql = "\n".join(
        line for line in sql.splitlines() if not line.strip().startswith("--")
    )
    return [s.strip() for s in sql.split(";") if s.strip()]


ARS_SCHEMA_MARKER_INDEX = "idx_ars_message_ref"
# The response-cache tables landed after the first ARS release; their own
# marker keeps volumes that already carry the ars_* block from skipping them.
ARS_CACHE_SCHEMA_MARKER_INDEX = "idx_ars_response_cache_source"
# The de-federated ARS keys messages by agent name instead of an actor row;
# this marker is what makes a volume still carrying the registry tables run
# ``_migrate_ars_registry`` below.
ARS_AGENT_SCHEMA_MARKER_INDEX = "idx_ars_message_agent"
# ars_message.data_size (durable payloads off Postgres, size-based retention).
ARS_PAYLOAD_SCHEMA_MARKER_INDEX = "idx_ars_message_stored"
# Partial index on retained rows (retention.retained_bytes).
ARS_RETAINED_SCHEMA_MARKER_INDEX = "idx_ars_message_retained"


async def _migrate_ars_registry(conn) -> None:
    """Retire the ARS registry tables on a volume that predates de-federation.

    The ARS used to mirror upstream's Agent/Channel/Actor tables and point
    ``ars_message.actor`` at an actor row; it now records the agent name on
    the message itself (``ars_message.agent``) and keeps the roster of ARAs it
    talks to in code (shepherd_utils.ars.aras). On such a volume this adds
    the column, backfills it from the old join so every existing tree keeps
    its agent names (trace, completion, and merge bookkeeping all read
    them), drops the FK column, and drops the three tables. A volume that
    never had them -- fresh, or pre-ARS -- passes straight through, and the
    bundled DDL then creates ``ars_message`` in its current shape.
    """
    cursor = await conn.execute("""
        SELECT EXISTS (
          SELECT 1 FROM information_schema.columns
          WHERE table_name = 'ars_message' AND column_name = 'actor'
        )
        """)
    row = await cursor.fetchone()
    if row is not None and row[0]:
        await conn.execute(
            "ALTER TABLE ars_message ADD COLUMN IF NOT EXISTS agent TEXT"
        )
        cursor = await conn.execute(
            "SELECT to_regclass('ars_actor') IS NOT NULL "
            "AND to_regclass('ars_agent') IS NOT NULL"
        )
        row = await cursor.fetchone()
        if row is not None and row[0]:
            await conn.execute("""
                UPDATE ars_message m SET agent = g.name
                FROM ars_actor a JOIN ars_agent g ON g.id = a.agent
                WHERE a.id = m.actor AND m.agent IS NULL
                """)
        await conn.execute("UPDATE ars_message SET agent = '' WHERE agent IS NULL")
        await conn.execute("ALTER TABLE ars_message ALTER COLUMN agent SET NOT NULL")
        await conn.execute("ALTER TABLE ars_message ALTER COLUMN agent SET DEFAULT ''")
        await conn.execute("ALTER TABLE ars_message DROP COLUMN actor")
    # the column (and its FK) is gone, so the registry tables can follow
    await conn.execute("DROP TABLE IF EXISTS ars_actor")
    await conn.execute("DROP TABLE IF EXISTS ars_channel")
    await conn.execute("DROP TABLE IF EXISTS ars_agent")


# Arbitrary-but-fixed advisory lock id serializing the upgrades across the
# whole fleet booting at once: IF NOT EXISTS alone still races when two
# sessions both pass the existence check and try to create the same index.
_SCHEMA_UPGRADE_LOCK_ID = 762_297_531


async def apply_schema_upgrades() -> None:
    """Bring an existing database up to date with init_db.sql additions."""
    async with pool.connection(settings.postgres_pool_timeout) as conn:
        # Pre-flight catalog check, deliberately OUTSIDE the advisory lock.
        # Every container in the stack runs this at boot, and they all boot the
        # instant Postgres reports healthy, so taking the lock unconditionally
        # made ~23 containers queue up on a single lock for work that is a
        # no-op on any volume created since these indexes landed in
        # init_db.sql. Whoever lost that queue blew ``postgres_pool_timeout``
        # and logged a PoolTimeout traceback on an otherwise healthy startup.
        # The check is a single indexed catalog read and does not serialize, so
        # the common "already applied" case now costs one query and no lock.
        marker_names = [name for name, _ in _SCHEMA_UPGRADES] + [
            ARS_SCHEMA_MARKER_INDEX,
            ARS_CACHE_SCHEMA_MARKER_INDEX,
            ARS_AGENT_SCHEMA_MARKER_INDEX,
            ARS_PAYLOAD_SCHEMA_MARKER_INDEX,
            ARS_RETAINED_SCHEMA_MARKER_INDEX,
        ]
        cursor = await conn.execute(
            "SELECT count(*) FROM pg_class WHERE relkind = 'i' AND relname = ANY(%s)",
            (marker_names,),
        )
        row = await cursor.fetchone()
        if row is not None and row[0] == len(marker_names):
            return
        # Waiting on the lock and building indexes both scale with the fleet and
        # the tables, not with the request-path cap.
        await lift_statement_timeout(conn)
        await conn.execute(
            "SELECT pg_advisory_xact_lock(%s)", (_SCHEMA_UPGRADE_LOCK_ID,)
        )
        for _, ddl in _SCHEMA_UPGRADES:
            await conn.execute(ddl)
        # Retire the ARS registry tables on a volume that still has them
        # (before the DDL below, which describes the current shape only).
        await _migrate_ars_registry(conn)
        # Bring pre-ARS volumes up to date with the ars_* tables. Everything
        # in the bundled DDL is IF NOT EXISTS, so this is free once applied.
        for ddl in _ars_schema_statements():
            await conn.execute(ddl)
        await conn.commit()


async def check_connection_budget() -> None:
    """Log loudly when the fleet budget can't fit the server (#223 C11-3).

    A budget over what Postgres accepts means the fleet can still exhaust
    max_connections, which is the failure the budget exists to prevent.
    """
    logger = logging.getLogger("shepherd.db")
    budget = settings.postgres_connection_budget
    if budget <= 0:
        return
    try:
        async with pool.connection(settings.postgres_pool_timeout) as conn:
            cur = await conn.execute(
                "SELECT current_setting('max_connections')::int, "
                "current_setting('superuser_reserved_connections')::int"
            )
            max_connections, reserved = await cur.fetchone()
    except Exception as e:
        logger.warning(f"Could not check the Postgres connection budget: {e}")
        return
    usable = max_connections - reserved
    if budget > usable:
        logger.error(
            f"POSTGRES_CONNECTION_BUDGET ({budget}) exceeds what Postgres "
            f"accepts ({max_connections} max_connections - {reserved} reserved "
            f"= {usable}); the fleet can still run it out of connections"
        )
    else:
        logger.info(
            f"Postgres pool {POOL_MIN_SIZE}-{POOL_MAX_SIZE}: "
            f"{settings.postgres_pool_shares}/{settings.postgres_fleet_shares} "
            f"of a {budget}-connection budget ({usable} usable)"
        )


async def initialize_db() -> None:
    """Open connection and create db."""
    await pool.open()
    await check_connection_budget()
    for attempt in range(PG_RETRIES):
        try:
            await apply_schema_upgrades()
            return
        except Exception:
            # Retry with the same backoff the query paths use. Workers boot the
            # moment the DB reports healthy, so a Postgres crash-restart (or
            # any blip in the first seconds) otherwise burned the single
            # attempt and every container logged a traceback at once.
            if attempt == PG_RETRIES - 1:
                break
            await asyncio.sleep(0.1 * (2**attempt))
    # A failed upgrade must never keep a worker from starting: the schema
    # additions are performance aids, and the janitor/next boot retries.
    logging.getLogger("shepherd.db").warning(
        "Failed to apply startup schema upgrades", exc_info=True
    )


async def shutdown_db() -> None:
    """Close the connection to the db."""
    await pool.close()


async def add_query(
    query_id: str,
    response_id: str,
    query: dict[str, Any],
    callback_url: Union[str, None],
    logger: logging.Logger,
    target: Union[str, None] = None,
):
    """
    Add an initial query to the db.

    Args:
        query (Dict): TRAPI query graph
        target: The ARA the query was routed to (stored in ``domain`` for
            per-ARA dashboards).

    Returns:
        query_id: str
    """
    start = time.time()
    try:
        await data_db_client.set(query_id, encode_message(query), ex=settings.redis_ttl)
        # The response starts as the query's message; the query-level members
        # stay on the query only (see prepare_stored_response). It gets an
        # empty knowledge graph and results if the query has none, so every
        # operation sees a complete message even when nothing is ever merged
        # into it (e.g. a lookup that gets no answers back).
        message = dict(query.get("message") or {})
        for key, value in empty_message().items():
            if message.get(key) is None:
                message[key] = value
        response = prepare_stored_response(
            {k: v for k, v in query.items() if k != "message"} | {"message": message}
        )
        await data_db_client.set(
            response_id, encode_message(response), ex=settings.redis_ttl
        )
    except Exception as e:
        # failed to put message in db
        # TODO: do something more severe
        logger.error(f"Failed to save initial query or response: {e}")
        raise Exception("Failed to save initial query or response.")
    try:
        async with timed_connection("add_query", logger) as conn:
            await conn.execute(
                """
            INSERT INTO shepherd_brain (qid, start_time, response_id, callback_url, state, status, domain) VALUES (
                %s, NOW(), %s, %s, %s, %s, %s
            )
            """,
                (query_id, response_id, callback_url, "QUEUED", "OK", target),
            )
            # await conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(query_id)))
            await conn.commit()
    except Exception as e:
        if is_disk_full_error(e):
            log_pg_disk_full(logger, "add_query", e)
        else:
            logger.error(f"Failed to save initial query state to db: {e}")
        raise Exception("Failed to save initial query state.")
    logger.debug(f"Adding query took {time.time() - start} seconds")


# ---------------------------------------------------------------------------
# Response seal
#
# Once finish_query has claimed a query (``claim_query_finish``) its response
# is final: it is about to be POSTed to a callback, handed to the ARS, read by
# a sync caller and archived. Nothing else kept it that way. Delivery is at
# least once, so a redelivered or reclaimed task, a merge pass already in
# flight, a late callback or a slow operation could all still save over it.
# finish_query therefore seals the response right after its own last write,
# and every write of a message blob from then on checks the seal and is
# refused (``ResponseSealedError``) instead of landing.
#
# The check and the write are one optimistic transaction (WATCH the seal,
# check it, MULTI/SET/EXEC, retry on WatchError), so a writer that checked
# just before the seal went on cannot slip its write in after it: setting the
# seal changes the watched key, its EXEC is aborted, and the retry sees the
# seal. Not a Lua script, which would be one round trip fewer but which the
# fakeredis the tests run on cannot execute.
#
# The guard is in the lowest-level writers (``save_encoded_message`` and
# ``save_message_sync``), not just ``save_response``, so no path that stores a
# blob by a sealed id gets around it. An id that is never sealed -- a query, a
# callback payload, an ARS message -- costs one EXISTS on top of the SET.
# ``add_query`` writes the initial response with a plain SET: nothing can be
# sealed before the query exists.
# ---------------------------------------------------------------------------

_SEALED_PREFIX = "response_sealed:"
# WatchError retries before giving up on a write. The seal is set once per
# query, so a second abort is already unlikely; this only bounds a pathological
# churn of the seal key. A give-up raises the WatchError, which the callers'
# ordinary failure handling (retries, then raise or log) deals with.
SEAL_WATCH_ATTEMPTS = 5


def sealed_key(response_id: str) -> str:
    return f"{_SEALED_PREFIX}{response_id}"


class ResponseSealedError(Exception):
    """A write to a response whose query has already finished was refused.

    Its own type, rather than a plain failure, because it is not one: the
    query is done and its response is exactly what was delivered, so the
    writer has nothing to retry and nothing to report to the caller. Treated
    as a failure it would be retried, and then sent to ``finish_query`` as an
    ERROR -- which is refused by the claim anyway, but only after logging an
    error with a traceback for a query that went fine. The task lifecycle
    (``run_task_lifecycle``) and the merge worker catch it, log it once at
    WARNING, ACK the task and stop, without handing the query on to its next
    operation. It always propagates out of the save functions, whatever
    ``raise_on_failure`` says: that flag is about losing a write to a storage
    failure, and here there is nothing lost.

    Built from the id alone so it pickles: process-pool children raise it to
    their parent.
    """

    def __init__(self, response_id: str):
        super().__init__(response_id)
        self.response_id = response_id

    def __str__(self) -> str:
        return (
            f"response {self.response_id} is sealed: its query has already "
            "finished, so the write was refused"
        )


async def seal_response(response_id: str, logger: logging.Logger) -> bool:
    """Seal ``response_id``: from now on every write of it is refused.

    Lives ``redis_ttl`` from now. The response's own TTL was set by its last
    write, which came before this (later ones are refused), and is only ever
    shortened after that (``release_hot_copies``), so the seal always outlives
    the response it protects. Idempotent: a finish_query that takes over a
    crashed finisher's claim seals again, which only pushes the seal's expiry
    further out.

    True once sealed. A Redis failure is retried and then logged, not raised:
    the seal protects the delivery, and losing it must not cost the caller
    their response.
    """
    for attempt in range(REDIS_RETRIES):
        try:
            await data_db_client.set(
                sealed_key(response_id), b"1", ex=settings.redis_ttl
            )
            return True
        except Exception as e:
            if attempt == REDIS_RETRIES - 1:
                logger.error(
                    f"Could not seal response {response_id}; a late task could "
                    f"still overwrite it: {e}"
                )
                return False
            await asyncio.sleep(0.1 * (2**attempt))
    return False


async def is_response_sealed(response_id: str) -> bool:
    """Whether ``response_id``'s query has finished (``seal_response``)."""
    return bool(await data_db_client.exists(sealed_key(response_id)))


async def _set_unless_sealed(message_id: str, blob: bytes) -> None:
    """SET ``message_id`` for ``redis_ttl``, atomically with a check that it
    is not sealed. Raises ``ResponseSealedError`` if it is."""
    seal = sealed_key(message_id)
    async with data_db_client.pipeline(transaction=True) as pipe:
        for attempt in range(SEAL_WATCH_ATTEMPTS):
            try:
                await pipe.watch(seal)
                if await pipe.exists(seal):
                    raise ResponseSealedError(message_id)
                pipe.multi()
                pipe.set(message_id, blob, ex=settings.redis_ttl)
                await pipe.execute()
                return
            except redis.WatchError:
                # The seal changed between the check and the EXEC; nothing
                # was written. Look again.
                if attempt == SEAL_WATCH_ATTEMPTS - 1:
                    raise


def _set_unless_sealed_sync(message_id: str, blob: bytes) -> None:
    """``_set_unless_sealed`` for the process-pool workers."""
    seal = sealed_key(message_id)
    with _get_sync_data_db().pipeline(transaction=True) as pipe:
        for attempt in range(SEAL_WATCH_ATTEMPTS):
            try:
                pipe.watch(seal)
                if pipe.exists(seal):
                    raise ResponseSealedError(message_id)
                pipe.multi()
                pipe.set(message_id, blob, ex=settings.redis_ttl)
                pipe.execute()
                return
            except redis.WatchError:
                if attempt == SEAL_WATCH_ATTEMPTS - 1:
                    raise


async def save_message(
    callback_id: str,
    response: dict[str, Any],
    logger: logging.Logger,
    num_tries: int = 0,
    raise_on_failure: bool = False,
):
    """
    Add a callback response to the db.

    Args:
        callback_id (str): UID for a callback response
        response (dict[str, Any]): A TRAPI message
        raise_on_failure: re-raise after the retries are exhausted, for
            callers whose success response promises the payload is stored
            (e.g. ARS submit); default keeps the historical swallow-and-log.
    """
    start_comp = time.time()
    # a thread: orjson+zstd over a multi-MB message is pure CPU
    try:
        compressed = await asyncio.to_thread(encode_message, response)
    except Exception as e:
        logger.error(f"Failed to encode a message for redis: {e}")
        if raise_on_failure:
            raise
        return
    logger.info(f"Compression took {time.time() - start_comp}")
    await save_encoded_message(
        callback_id, compressed, logger, num_tries, raise_on_failure
    )


async def save_encoded_message(
    message_id: str,
    blob: bytes,
    logger: logging.Logger,
    num_tries: int = 0,
    raise_on_failure: bool = False,
):
    """Store an already-encoded message blob, retrying as ``save_message``
    does. Raises ``ResponseSealedError``, without retrying, for a sealed
    response (``seal_response``)."""
    start = time.time()
    try:
        await _set_unless_sealed(message_id, blob)
        logger.debug(f"Saving message took {time.time() - start} seconds")
    except ResponseSealedError:
        raise
    except Exception as e:
        # failed to put message in db
        if num_tries < 4:
            num_tries += 1
            logger.warning(f"Failed to save message {num_tries} times. Trying again...")
            await asyncio.sleep(0.5)
            await save_encoded_message(
                message_id, blob, logger, num_tries, raise_on_failure
            )
        else:
            logger.error(f"Failed to save a message into redis: {e}")
            if raise_on_failure:
                raise


async def get_response_query_parameters(
    response_id: str, logger: logging.Logger
) -> dict:
    """The TRAPI ``parameters`` of the query whose response is ``response_id``.

    TRAPI 2.0 says a Response repeats its query's ``parameters``, and a stored
    response carries none (``save_response``), so a route serving a stored
    response by its id looks the query up: ``shepherd_brain`` maps the response
    id to the query id, and the query is in the data store. ``{}`` when either
    is gone (the query expired, or the id was never a query's response).
    """
    try:
        async with pool.connection(settings.postgres_pool_timeout) as conn:
            cursor = await conn.execute(
                "SELECT qid FROM shepherd_brain WHERE response_id = %s LIMIT 1",
                (response_id,),
            )
            row = await cursor.fetchone()
    except Exception as e:
        logger.warning(f"Could not look up the query of response {response_id}: {e}")
        return {}
    if row is None:
        return {}
    try:
        query = await get_message(row[0], logger)
    except KeyError:
        return {}
    return dict(query_parameters(query if isinstance(query, dict) else None))


async def save_response(
    response_id: str,
    response: dict[str, Any],
    logger: logging.Logger,
    **kwargs: Any,
):
    """Store a query's response, in its stored form (see
    ``shepherd_utils.trapi.prepare_stored_response``).

    Every write of a response goes through here (or ``save_response_sync``):
    it is what guarantees a stored response carries no delivery envelope, so
    ``finish_query`` can add one to the stored bytes without decoding them.

    Raises once ``save_message``'s retries are spent, unless the caller passes
    ``raise_on_failure=False``. A response that silently fails to save lets
    the workflow carry on from the previous one, as if the operation had
    produced nothing; raising sends the query to ``finish_query`` as an error
    instead.

    Once the query has finished its response is sealed, and this raises
    ``ResponseSealedError`` (whatever ``raise_on_failure`` says) and leaves
    the stored response as it was delivered.
    """
    kwargs.setdefault("raise_on_failure", True)
    await save_message(response_id, prepare_stored_response(response), logger, **kwargs)


async def delete_messages(message_ids: List[str], logger: logging.Logger) -> None:
    """Delete stored payloads that nothing will read again (a query's
    callback payloads, once folded into its response). Best-effort: one this
    misses simply lives out its TTL."""
    if not message_ids:
        return
    try:
        await data_db_client.delete(*message_ids)
    except Exception as e:
        logger.warning(f"Failed to delete {len(message_ids)} stored payloads: {e}")


class ResponseTooLargeError(Exception):
    """Raised when a stored response is too large to safely load into memory.

    A plain ``Exception`` on purpose: the shared task lifecycle
    (``run_task_lifecycle``) already catches any ``Exception`` from a worker and
    routes the task to ``finish_query`` with an ERROR status, so raising this
    *before* the memory-expanding load converts what would otherwise be an
    uncatchable OOM SIGKILL into a clean, accounted-for task failure.
    """


async def get_blob_size(message_id: str) -> int:
    """Return the stored (compressed) size of a data-db blob in bytes.

    ``STRLEN`` is an O(1) server-side read that never transfers the payload.
    Returns 0 when the key is missing.
    """
    return int(await data_db_client.strlen(message_id))


async def message_exists(message_id: str) -> bool:
    """True if a data-db blob exists, via a cheap ``EXISTS``.

    Use this for a presence check instead of ``get_message`` when the payload
    itself isn't needed: ``EXISTS`` never transfers, decompresses or parses the
    blob, so it avoids materializing a potentially large message just to learn
    whether it is there.
    """
    return bool(await data_db_client.exists(message_id))


# The zstd frame header (magic + descriptors + content size) is at most 18
# bytes; a small prefix is enough to read the embedded uncompressed size.
_ZSTD_HEADER_PROBE_BYTES = 64


async def get_response_size(message_id: str) -> int:
    """Best-effort *uncompressed* size of a stored response, read cheaply.

    Every blob we store is a one-shot zstd frame (``encode_message``), which
    embeds the original uncompressed content size in its header. We fetch just
    the first few header bytes with ``GETRANGE`` and decode that size -- no full
    fetch, no decompress. Uncompressed size is what actually drives a worker's
    peak memory: decoding parses the JSON into a Python object tree several times
    larger again (~5-6x for TRAPI-shaped data), and that tree briefly coexists
    with the decompressed bytes. Falls back to the compressed ``STRLEN`` if the
    header carries no content size (e.g. a streaming frame); returns 0 when the
    key is missing.
    """
    header = await data_db_client.getrange(message_id, 0, _ZSTD_HEADER_PROBE_BYTES - 1)
    if not header:
        return 0
    if isinstance(header, str):
        header = header.encode("latin-1")
    try:
        size = zstandard.frame_content_size(header)
    except zstandard.ZstdError:
        size = -1
    if size and size > 0:
        return int(size)
    # Unknown content size -> fall back to the compressed length as a proxy.
    return int(await data_db_client.strlen(message_id))


async def get_response_sizes(message_ids: List[str]) -> List[int]:
    """``get_response_size`` for many blobs in one round trip.

    The header probes go out in one pipeline rather than one request per
    blob (#218, C4-8); only a blob whose header carries no content size
    costs a second request, for its ``STRLEN``.
    """
    if not message_ids:
        return []
    async with data_db_client.pipeline(transaction=False) as pipe:
        for message_id in message_ids:
            pipe.getrange(message_id, 0, _ZSTD_HEADER_PROBE_BYTES - 1)
        headers = await pipe.execute()
    sizes = []
    for message_id, header in zip(message_ids, headers):
        if not header:
            sizes.append(0)
            continue
        if isinstance(header, str):
            header = header.encode("latin-1")
        try:
            size = zstandard.frame_content_size(header)
        except zstandard.ZstdError:
            size = -1
        if size and size > 0:
            sizes.append(int(size))
        else:
            sizes.append(int(await data_db_client.strlen(message_id)))
    return sizes


async def enforce_response_size_limit(
    response_id: str,
    logger: logging.Logger,
) -> None:
    """Raise ``ResponseTooLargeError`` if a response exceeds the configured cap.

    The cap (``settings.max_response_size``) is compared against the response's
    *uncompressed* size -- the number you'd see fetching it from ``/response`` --
    read cheaply from the zstd frame header without loading the blob. Decoding
    expands that several-fold in memory, so set the limit well below the pod's
    memory limit (see the config comment for sizing). A cap of 0 disables the
    guard, leaving the delivery-count circuit breaker as the backstop. Called at
    the top of a worker, before ``get_message``.
    """
    max_bytes = settings.max_response_size_bytes
    if max_bytes <= 0:
        return
    size = await get_response_size(response_id)
    if size > max_bytes:
        raise ResponseTooLargeError(
            f"Response {response_id} is {size} uncompressed bytes, over the "
            f"{max_bytes}-byte limit (max_response_size={settings.max_response_size}); "
            "refusing to load it: parsing it into memory would risk an "
            "out-of-memory kill."
        )


async def get_message(
    message_id: str,
    logger: logging.Logger,
    raw: bool = False,
) -> Union[Dict, bytes]:
    """Get the message from db.

    When *raw* is True, return the decompressed JSON bytes without parsing
    into a Python object — useful when the caller will forward the payload
    without inspecting it.
    """
    start = time.time()
    blob = await data_db_client.get(message_id)
    if blob is None:
        raise KeyError(f"Failed to get {message_id} from db")

    start_decomp = time.time()
    if len(blob) > OFF_LOOP_DECOMPRESS_BYTES:
        # zstd releases the GIL, so a big blob decompresses in a thread while
        # the loop keeps serving heartbeats, db connections and other tasks.
        # On the loop, a multi-hundred-MB response stalled all of them.
        data = await asyncio.to_thread(decompress_frame, blob)
    else:
        data = decompress_frame(blob)
    del blob
    if raw:
        logger.debug(f"Getting raw message took {time.time() - start} seconds")
        return data

    # orjson holds the GIL for the whole parse, so moving it to a thread would
    # stall the loop all the same; callers that only forward the payload
    # should ask for ``raw`` instead.
    message = orjson.loads(data)
    logger.debug(f"Decompression took {time.time() - start_decomp}")
    logger.debug(f"Getting message took {time.time() - start} seconds")
    return message


async def get_query_log_level(
    query_id: str,
    logger: logging.Logger,
    default: Union[int, None] = None,
) -> int:
    """The log level the client asked for, read back from the stored query.

    The stored query is the only record of the requested level once a request
    has been handed off (TRAPI 2.0 carries it in ``parameters.log_level``).
    What a subservice posts back to ``/callback`` is the subservice's own
    response, so
    nothing a subservice posts back to ``/callback`` carries it -- everything
    hanging off a callback (the handler's own logs, the merge task it enqueues,
    the retrieval logs that merge folds into the query's log list) has to come
    back here for it.

    Falls back to the server default when the query didn't ask for a level, or
    when it can no longer be read.
    """
    if default is None:
        default = resolve_log_level(settings.log_level)
    try:
        query = await get_message(query_id, logger)
    except Exception as e:
        logger.warning(f"Couldn't read the log level for query {query_id}: {e}")
        return default
    return resolve_log_level(query_log_level(query), default)


# ---------------------------------------------------------------------------
# Per-query "ready callback" index
#
# The merge_message worker coalesces all of a query's arrived-but-unmerged
# callbacks into a single locked merge. So that one worker can find every ready
# callback for a query without draining (and thus hoarding) the shared merge
# stream, each arriving callback is recorded in a Redis set keyed by the query's
# response_id. The merge worker drains this set under the response_id lock; the
# per-callback stream message is only a wake signal. Set membership implies the
# callback payload is already saved (add_ready_callback is called after
# save_message), and a callback leaves the set only after it has been merged.
# ---------------------------------------------------------------------------

READY_CALLBACKS_PREFIX = "merge_ready:"


def _ready_callbacks_key(response_id: str) -> str:
    return f"{READY_CALLBACKS_PREFIX}{response_id}"


async def add_ready_callback(
    response_id: str,
    callback_id: str,
    logger: logging.Logger,
) -> None:
    """Record an arrived callback as ready to merge into ``response_id``.

    The ready set is the merge workers' only source of work: a callback
    missing from it is never merged and its results silently vanish from
    the final answer. So this write retries through transient Redis
    pressure (SADD is idempotent, retrying is always safe) and, if it still
    cannot land, RAISES so the HTTP callback handler can tell the sender
    delivery failed instead of acknowledging results it will drop.
    """
    key = _ready_callbacks_key(response_id)
    last_error: Optional[Exception] = None
    for attempt in range(REDIS_RETRIES):
        if attempt:
            await asyncio.sleep(0.1 * (2**attempt))
        try:
            async with data_db_client.pipeline(transaction=True) as pipe:
                pipe.sadd(key, callback_id)
                pipe.expire(key, settings.redis_ttl)
                await pipe.execute()
            return
        except Exception as e:
            last_error = e
            logger.error(
                f"Failed to record ready callback {callback_id} "
                f"(attempt {attempt}): {e}"
            )
    raise last_error


async def get_ready_callbacks(
    response_id: str,
    logger: logging.Logger,
) -> List[str]:
    """Return the callback ids currently ready to merge for ``response_id``."""
    key = _ready_callbacks_key(response_id)
    try:
        members = await data_db_client.smembers(key)
    except Exception as e:
        logger.error(f"Failed to get ready callbacks for {response_id}: {e}")
        return []
    return [m.decode() if isinstance(m, bytes) else m for m in members]


async def is_ready_callback(
    response_id: str,
    callback_id: str,
    logger: logging.Logger,
) -> bool:
    """True if ``callback_id`` is still an unmerged ready callback.

    On error we assume it is still pending so the caller re-enqueues the wake
    task rather than silently dropping a callback.
    """
    key = _ready_callbacks_key(response_id)
    try:
        return bool(await data_db_client.sismember(key, callback_id))
    except Exception as e:
        logger.error(f"Failed to check ready callback {callback_id}: {e}")
        return True


async def clear_ready_callback(
    response_id: str,
    callback_id: str,
    logger: logging.Logger,
) -> None:
    """Remove a merged callback from the ready index.

    Redis deletes the set automatically once its last member is removed, so no
    explicit key cleanup is needed; the TTL covers abandoned queries.
    """
    key = _ready_callbacks_key(response_id)
    try:
        await data_db_client.srem(key, callback_id)
    except Exception as e:
        logger.error(f"Failed to clear ready callback {callback_id}: {e}")


async def clear_ready_callbacks(
    response_id: str,
    logger: logging.Logger,
) -> None:
    """Drop every ready callback for ``response_id`` in one go.

    Used when a query is being failed outright (see
    ``shepherd_utils.response_limit``): nothing that has arrived for it will be
    merged, so the whole index goes rather than one member at a time.
    """
    key = _ready_callbacks_key(response_id)
    try:
        await data_db_client.delete(key)
    except Exception as e:
        logger.error(f"Failed to clear ready callbacks for {response_id}: {e}")


# ---------------------------------------------------------------------------
# Per-query merge crash counter
#
# The merge_message worker's in-process retry counter rides in the wake task's
# fields, and the Redis Streams delivery count the reclaim breaker reads is per
# stream message -- but a query has one wake message per callback, and every
# one of them re-drains the same ready set. So neither survives the failure
# mode that matters: a merge so large the *whole container* is OOM-killed.
# The count of times a merge for this response was started and never came
# back has to live outside the process, in Redis, keyed by the response.
# ---------------------------------------------------------------------------

MERGE_CRASHES_PREFIX = "merge_crashes:"


def _merge_crashes_key(response_id: str) -> str:
    return f"{MERGE_CRASHES_PREFIX}{response_id}"


async def bump_merge_crashes(response_id: str) -> int:
    """Record that a merge pass for ``response_id`` is starting; returns the
    number of passes started without finishing, this one included."""
    key = _merge_crashes_key(response_id)
    async with data_db_client.pipeline(transaction=True) as pipe:
        pipe.incr(key)
        pipe.expire(key, settings.redis_ttl)
        count, _ = await pipe.execute()
    return int(count)


async def get_merge_crashes(response_id: str) -> int:
    """How many merge passes for ``response_id`` started and never finished."""
    raw = await data_db_client.get(_merge_crashes_key(response_id))
    if raw is None:
        return 0
    try:
        return int(raw)
    except (TypeError, ValueError):
        return 0


async def clear_merge_crashes(response_id: str) -> None:
    """A merge pass for ``response_id`` came back (success or a Python error),
    so it didn't crash the process: forget the count."""
    await data_db_client.delete(_merge_crashes_key(response_id))


# ---------------------------------------------------------------------------
# Sync variants of get_message / save_message
#
# Intended for use inside ProcessPoolExecutor workers, which cannot drive an
# async event loop without significant overhead. These deliberately do not
# accept a logger argument: loggers do not pickle cleanly across processes,
# and worker logging should be configured via the executor's `initializer=`.
# ---------------------------------------------------------------------------


def get_message_sync(message_id: str) -> Dict:
    """Synchronously fetch and decode a message from the data db."""
    return decode_message(get_blob_sync(message_id))


def get_message_with_null_hint_sync(message_id: str) -> Tuple[Any, bool]:
    """``get_message_sync``, plus whether the stored JSON may hold an explicit
    null: False only when the bytes ``null`` appear nowhere in it, which a
    memchr-speed scan of the decompressed text settles -- far cheaper than
    walking the decoded message to find out (a string merely containing
    "null" just answers True)."""
    raw = decompress_frame(get_blob_sync(message_id))
    return orjson.loads(raw), b"null" in raw


def get_blob_sync(message_id: str) -> bytes:
    """Synchronously fetch a message from the data db as stored (a zstd
    frame of JSON), without decoding it. For code that decodes it itself, such
    as the Rust scorer."""
    blob = _get_sync_data_db().get(message_id)
    if blob is None:
        raise KeyError(f"Failed to get {message_id} from db")
    return blob


def save_blob_sync(message_id: str, blob: bytes) -> None:
    """Store an already-encoded message (``encode_message``'s format: a zstd
    frame of JSON) in the data db. Raises ``ResponseSealedError`` for a sealed
    response, as ``save_message_sync`` does. The caller is responsible for the
    content being in stored form (``prepare_stored_response``)."""
    _set_unless_sealed_sync(message_id, blob)


def save_message_sync(message_id: str, message: dict[str, Any]) -> None:
    """Synchronously encode and store a message in the data db. Raises
    ``ResponseSealedError`` for a sealed response (``seal_response``)."""
    _set_unless_sealed_sync(message_id, encode_message(message))


def save_response_sync(response_id: str, response: dict[str, Any]) -> None:
    """``save_response`` for the process-pool workers. Raises
    ``ResponseSealedError`` once the query has finished."""
    save_message_sync(response_id, prepare_stored_response(response))


async def _append_logs(response_id: str, entries: List[dict]) -> None:
    """Append log entries to a query's list, cap it, and (re)set the TTL.

    All in one round trip, so a crash can't leave the key without an
    expiration. The cap (``settings.query_max_log_entries``) keeps the newest
    entries: ``LTRIM -N -1`` drops from the head, so however many times a
    stage re-runs and re-logs, the list can never outgrow what every reader
    of it can afford to load, and the last thing logged is always there.
    """
    pipe = logs_db_client.pipeline()
    pipe.rpush(response_id, *(orjson.dumps(entry) for entry in entries))
    max_entries = int(settings.query_max_log_entries)
    if max_entries > 0:
        pipe.ltrim(response_id, -max_entries, -1)
    pipe.expire(response_id, settings.redis_ttl)
    await pipe.execute()


async def _convert_legacy_logs(response_id: str) -> None:
    """Rewrite a pre-list logs key as a list of entries.

    Logs used to be stored as one JSON array under this key, rewritten whole on
    every flush. Appending to a list instead is atomic, so concurrent flushes
    no longer clobber each other -- but a query mid-flight across the version
    change still has the old blob. Replace it with the equivalent list; both
    reads and writes fall back here on the type error and then carry on.

    ``GETDEL`` so that concurrent flushes can't each read the blob and push its
    contents back a second time: exactly one of them comes away with it.
    """
    blob = await logs_db_client.getdel(response_id)
    entries = orjson.loads(blob) if blob else []
    if entries:
        await _append_logs(response_id, entries)


async def save_logs(
    response_id: str,
    logger: logging.Logger,
):
    """
    Save logs from a worker to the db.

    The query's logs are a Redis list that every flush appends to. Appending is
    atomic, so the several producers a single query has -- the callback handler,
    each worker stage, one merge task per callback -- can flush concurrently
    without the read-modify-write of a whole-list rewrite dropping or doubling
    anyone's entries.

    Draining the handler is what keeps each record to a single copy: the logger
    behind it is a process-wide singleton shared by every task for this query,
    so anything left in the queue would be written again by the next flush.

    Args:
        response_id (str): UID for a query response
    """
    # Drain before the first await: another flush for this query may interleave
    # here, and each must come away with a disjoint set of records.
    handler = get_query_handler(logger)
    new_logs = handler.drain() if handler is not None else []
    if not new_logs:
        return
    try:
        try:
            await _append_logs(response_id, new_logs)
        except redis.ResponseError:
            # Key still holds the single-JSON-blob format this used to write --
            # a query that was already in flight when this version rolled out.
            # Convert it in place so its earlier logs survive.
            await _convert_legacy_logs(response_id)
            await _append_logs(response_id, new_logs)
    except Exception as e:
        # Put them back so the next flush retries rather than dropping them --
        # they're no longer anywhere else now that the queue has been drained.
        handler.ingest(new_logs)
        logger.error(f"Failed to save logs for response {response_id}: {e}")


async def get_logs(
    response_id: str,
    logger: logging.Logger,
):
    """
    Get the log messages for a given query.

    Args:
        response_id (str): UID for a query response
    """
    try:
        try:
            entries = await logs_db_client.lrange(response_id, 0, -1)
        except redis.ResponseError:
            # Pre-list format (see ``_convert_legacy_logs``).
            await _convert_legacy_logs(response_id)
            entries = await logs_db_client.lrange(response_id, 0, -1)
        if not entries:
            logger.error(f"Failed to get logs for response {response_id}")
            return []
        logs = [orjson.loads(entry) for entry in entries]
        # The stored list reflects the order in which workers *flushed*
        # their logs, not the order events happened: a callback can arrive
        # and be merged (and flushed) before the lookup that dispatched the
        # query finishes and flushes its own logs. Every entry carries an
        # ISO8601 UTC timestamp, so sort by it to present the logs in
        # chronological order. Stable sort keeps same-timestamp entries in
        # their original relative order.
        logs.sort(key=lambda entry: entry.get("timestamp", ""))
        return logs
    except Exception as e:
        logger.error(f"Failed to get logs from query: {e}")
        return []


async def add_callback_id(
    query_id: str,
    callback_id: str,
    otel_trace: str,
    logger: logging.Logger,
):
    """Add a callback->query mapping.

    Raises ``DatabaseUnavailableError`` if the row can't be written: a lookup
    sent out with an unregistered callback id has its results rejected when
    they come back (nothing maps them to a query), so the caller must not
    send it.
    """
    last_error: Optional[Exception] = None
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("add_callback_id", logger) as conn:
                await conn.execute(
                    """
                INSERT INTO callbacks (query_id, callback_id, otel_trace) VALUES (
                    %s, %s, %s
                )
                """,
                    (
                        query_id,
                        callback_id,
                        otel_trace,
                    ),
                )
                await conn.commit()
            return
        except OperationalError as e:
            last_error = e
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "add_callback_id", e)
                break
            logger.error(f"Connection error on attempt {attempt}: {e}")
            logger.info(f"Pool stats: {pool.get_stats()}")
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to save callback: {e}")
            raise
    raise DatabaseUnavailableError(
        f"Couldn't register callback {callback_id}: {last_error}"
    ) from last_error


async def remove_callback_id(
    callback_id: str,
    logger: logging.Logger,
):
    """Once a callback has been processed, remove it."""
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("remove_callback_id", logger) as conn:
                cursor = await conn.execute(
                    """
                DELETE FROM callbacks WHERE callback_id = %s RETURNING query_id
                """,
                    (callback_id,),
                )
                row = await cursor.fetchone()
                await conn.commit()
            if row is not None:
                # Wake the lookup worker waiting on this query's callbacks.
                await completion.signal(completion.CALLBACKS, row[0])
            break
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "remove_callback_id", e)
                break
            logger.error(
                f"Connection error removing callback id after attempt {attempt}: {e}"
            )
            logger.info(f"Pool stats: {pool.get_stats()}")
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to remove callback after processing: {e}")
            break


async def get_running_callbacks(
    query_id: str,
    logger: logging.Logger,
) -> List[str]:
    """Get all currently running callbacks for a single query.

    Raises ``DatabaseUnavailableError`` when Postgres can't be read: an empty
    list here means every lookup is back, and the lookup workers would move
    the query on with partial results.
    """
    last_error: Optional[Exception] = None
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("get_running_callbacks", logger) as conn:
                cursor = await conn.execute(
                    """
                SELECT callback_id FROM callbacks WHERE query_id = %s
                """,
                    (query_id,),
                )
                return await cursor.fetchall()
        except OperationalError as e:
            last_error = e
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "get_running_callbacks", e)
                break
            logger.error(
                f"Connection error getting running callbacks after attempt {attempt}: {e}"
            )
            logger.info(f"Pool stats: {pool.get_stats()}")
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to get running lookups: {e}")
            raise
    raise DatabaseUnavailableError(
        f"Couldn't read the running callbacks of {query_id}: {last_error}"
    ) from last_error


async def get_existing_callback_ids(
    callback_ids: List[str],
    logger: logging.Logger,
) -> Union[set, None]:
    """Which of ``callback_ids`` still have a row in the callbacks table.

    A callback's row is what says the query is still waiting for it: the
    lookup worker deletes every row for the query when it gives up waiting,
    ``finish_query`` deletes them when the query ends, and a merge deletes a
    callback's row once it is folded in. So a ready callback with no row is one
    nobody wants any more, and the merge worker uses this to drop it instead of
    merging it into a response that has already moved on. Returns ``None`` if
    the table couldn't be read, so a datastore blip fails open (callers keep
    everything) rather than dropping callbacks.
    """
    if not callback_ids:
        return set()
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("get_existing_callback_ids", logger) as conn:
                cursor = await conn.execute(
                    """
                SELECT callback_id FROM callbacks WHERE callback_id = ANY(%s)
                """,
                    (list(callback_ids),),
                )
                rows = await cursor.fetchall()
            return {row[0] for row in rows}
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "get_existing_callback_ids", e)
                break
            logger.error(
                f"Connection error checking callbacks after attempt {attempt}: {e}"
            )
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to check which callbacks still exist: {e}")
            break
    return None


async def cleanup_callbacks(
    query_id: str,
    logger: logging.Logger,
):
    """Remove any current running callbacks."""
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("cleanup_callbacks", logger) as conn:
                await conn.execute(
                    """
                DELETE FROM callbacks WHERE query_id = %s
                """,
                    (query_id,),
                )
                await conn.commit()
            await completion.signal(completion.CALLBACKS, query_id)
            break
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "cleanup_callbacks", e)
                break
            logger.error(
                f"Connection error deleting callbacks after attempt {attempt}: {e}"
            )
            logger.info(f"Pool stats: {pool.get_stats()}")
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to remove running lookups: {e}")
            break


class QueryDataLostError(KeyError):
    """A running query's query or response blob is gone from the data db."""


async def wait_for_lookups(
    query_id: str,
    response_id: str,
    max_wait: float,
    logger: logging.Logger,
    get_running=None,
    abandon=None,
) -> List[str]:
    """Wait for every lookup callback of ``query_id`` to be merged.

    Returns the callbacks still running: empty once all are back, else what
    was outstanding when ``max_wait`` ran out. ``abandon_lookup_if_data_lost``
    runs on every check, and its ``QueryDataLostError`` propagates.

    Woken by ``completion.CALLBACKS`` whenever a callback row is removed, so
    a lookup moves on as soon as its last callback is merged rather than on
    the next one-second poll; it still re-checks on its own, backing off to
    every few seconds (#221). The lookup workers pass their own module's
    ``get_running_callbacks`` / ``abandon_lookup_if_data_lost``.
    """
    get_running = get_running or get_running_callbacks
    abandon = abandon or abandon_lookup_if_data_lost
    running: List[str] = [""]

    async def _check():
        nonlocal running
        try:
            running = await get_running(query_id, logger)
        except Exception:
            # Try again on the next check rather than giving up.
            return None
        # fail now if the query data the callbacks merge into is gone
        await abandon(query_id, response_id, running, logger)
        return True if len(running) == 0 else None

    if await completion.wait_for(completion.CALLBACKS, query_id, _check, max_wait):
        logger.debug("Got all lookups back. Continuing...")
        return []
    return running


async def abandon_lookup_if_data_lost(
    query_id: str,
    response_id: str,
    running_callback_ids: List[str],
    logger: logging.Logger,
) -> None:
    """Fail a lookup's callback wait whose query data has been lost.

    The lookup workers wait for their callbacks' rows to clear, which happens
    once merge_message has merged each one into the query's response. If the
    query or response blob is gone (e.g. Redis restarted and reloaded an older
    snapshot), those callbacks can never be merged and their rows never
    cleared, so waiting out the lookup timeout only delays the failure. Clears
    the query's callback rows and raises ``QueryDataLostError`` so the task
    goes straight to ``finish_query`` as an error.

    Only checked while callbacks are outstanding. An error from the check
    itself (Redis down or still loading) is not data loss: it is logged and
    the wait carries on.
    """
    if not running_callback_ids:
        return
    try:
        lost = [
            message_id
            for message_id in (query_id, response_id)
            if not await message_exists(message_id)
        ]
    except Exception as e:
        logger.warning(f"Couldn't check that query {query_id}'s data is intact: {e}")
        return
    if not lost:
        return
    logger.error(
        f"Query data {lost} is gone from the db; abandoning "
        f"{len(running_callback_ids)} outstanding lookup(s)."
    )
    await cleanup_callbacks(query_id, logger)
    raise QueryDataLostError(f"Failed to get {', '.join(lost)} from db")


async def reap_completed_callbacks(logger: logging.Logger) -> int:
    """Delete callback rows whose parent query is already COMPLETED.

    Used by the monitor's janitor to clean up rows orphaned by code paths that
    finished without calling ``cleanup_callbacks``. Returns the number of rows
    deleted on this call.
    """
    deleted = 0
    for attempt in range(PG_RETRIES):
        try:
            async with pool.connection(settings.postgres_pool_timeout) as conn:
                cur = await conn.execute("""
                    DELETE FROM callbacks
                    WHERE query_id IN (
                        SELECT qid FROM shepherd_brain WHERE state = 'COMPLETED'
                    )
                    """)
                deleted = cur.rowcount or 0
                await conn.commit()
            break
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "reap_completed_callbacks", e)
                break
            logger.warning(
                f"Connection error reaping completed callbacks (attempt {attempt}): {e}"
            )
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to reap completed callbacks: {e}")
            break
    return deleted


async def reap_abandoned_queries(
    max_age_sec: float, logger: logging.Logger
) -> List[Dict[str, Any]]:
    """Fail-and-clean queries stuck in a non-terminal state past the budget.

    A query that hasn't reached COMPLETED long after the whole-query upstream
    budget (~5 min) has elapsed is considered abandoned -- usually because the
    worker driving it crashed. We mark it ABANDONED, clear its pending callback
    rows (the rows that otherwise keep ``oldest_callback_age_sec`` climbing and
    re-firing the callback-age alert every cooldown), and return one record per
    query so the caller can alert on it exactly once. The state flip means a
    query is reaped a single time and never rediscovered.
    """
    abandoned: List[Dict[str, Any]] = []
    for attempt in range(PG_RETRIES):
        try:
            async with pool.connection(settings.postgres_pool_timeout) as conn:
                cur = await conn.execute(
                    """
                    SELECT b.qid,
                           EXTRACT(EPOCH FROM (NOW() - b.start_time)) AS age_sec,
                           COUNT(c.callback_id) AS callbacks
                    FROM shepherd_brain b
                    LEFT JOIN callbacks c ON c.query_id = b.qid
                    WHERE b.state NOT IN ('COMPLETED', 'ABANDONED')
                      AND b.start_time < NOW() - make_interval(secs => %s)
                    GROUP BY b.qid, b.start_time
                    """,
                    (float(max_age_sec),),
                )
                rows = await cur.fetchall()
                if not rows:
                    return []
                qids = [r[0] for r in rows]
                # Clear callbacks first (FK references shepherd_brain), then
                # move the parent query to a terminal ABANDONED state.
                await conn.execute(
                    "DELETE FROM callbacks WHERE query_id = ANY(%s)", (qids,)
                )
                await conn.execute(
                    """
                    UPDATE shepherd_brain
                    SET state = 'ABANDONED', stop_time = NOW(),
                        status = 'Abandoned: no completion within budget'
                    WHERE qid = ANY(%s)
                    """,
                    (qids,),
                )
                await conn.commit()
                abandoned = [
                    {
                        "qid": r[0],
                        "age_sec": float(r[1] or 0),
                        "callbacks_deleted": int(r[2] or 0),
                    }
                    for r in rows
                ]
            break
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "reap_abandoned_queries", e)
                break
            logger.warning(
                f"Connection error reaping abandoned queries (attempt {attempt}): {e}"
            )
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to reap abandoned queries: {e}")
            break
    return abandoned


async def find_queries_with_lost_data(
    min_age_sec: float, logger: logging.Logger
) -> List[Dict[str, Any]]:
    """Unfinished queries whose query or response blob is gone from Redis.

    Used after a Redis restart: Redis comes back from its last snapshot (or
    AOF), so any query whose blobs were written after that point has lost them
    while its ``shepherd_brain`` row, in Postgres, still says it is running.
    Nothing can finish such a query normally, and nothing would end it before
    the abandoned-query reaper, which also never tells the caller.

    Only queries older than ``min_age_sec`` are considered (anything newer was
    submitted after the restart, so its blobs were written to the restarted
    Redis), and only those with no outstanding callback rows: a query that is
    still waiting on lookups is ended by its lookup worker
    (``abandon_lookup_if_data_lost``), and finishing it here as well would
    deliver it twice. Redis errors propagate, so a check made while Redis is
    unreachable or still loading never reads as data loss.
    """
    async with pool.connection(settings.postgres_pool_timeout) as conn:
        cur = await conn.execute(
            """
            SELECT b.qid, b.response_id
            FROM shepherd_brain b
            WHERE b.state NOT IN ('COMPLETED', 'ABANDONED')
              AND b.start_time < NOW() - make_interval(secs => %s)
              AND NOT EXISTS (SELECT 1 FROM callbacks c WHERE c.query_id = b.qid)
            """,
            (float(min_age_sec),),
        )
        rows = await cur.fetchall()
    lost: List[Dict[str, Any]] = []
    for qid, response_id in rows:
        missing = [
            message_id
            for message_id in (qid, response_id)
            if message_id and not await message_exists(message_id)
        ]
        if missing:
            lost.append({"qid": qid, "response_id": response_id, "missing": missing})
    if lost:
        logger.warning(f"{len(lost)} unfinished queries have lost their data: {lost}")
    return lost


async def find_unfinished_queries(min_age_sec: float) -> List[Dict[str, Any]]:
    """Every unfinished query started more than ``min_age_sec`` ago, as
    ``{"qid", "response_id"}``. Errors propagate."""
    async with pool.connection(settings.postgres_pool_timeout) as conn:
        cur = await conn.execute(
            """
            SELECT b.qid, b.response_id
            FROM shepherd_brain b
            WHERE b.state NOT IN ('COMPLETED', 'ABANDONED')
              AND b.start_time < NOW() - make_interval(secs => %s)
            """,
            (float(min_age_sec),),
        )
        rows = await cur.fetchall()
    return [{"qid": qid, "response_id": response_id} for qid, response_id in rows]


async def purge_old_queries(
    retention_days: int, logger: logging.Logger
) -> Dict[str, int]:
    """Delete terminal queries (and their leftover callbacks) past retention.

    Postgres has no row-level TTL, so this is the scheduled equivalent for the
    ``shepherd_brain`` table, which otherwise grows forever (rows only ever flip
    to COMPLETED/ABANDONED, never get removed). Rows in a terminal state whose
    work finished longer ago than ``retention_days`` are deleted; in-flight
    queries are never touched regardless of age -- the abandoned-query reaper is
    what moves a stuck query into a terminal state, after which it becomes
    eligible here. Returns ``{"queries": n, "callbacks": m}``.
    """
    result = {"queries": 0, "callbacks": 0}
    if retention_days <= 0:
        return result
    for attempt in range(PG_RETRIES):
        try:
            async with pool.connection(settings.postgres_pool_timeout) as conn:
                # A bulk delete over the whole table: not bound by the
                # request-path statement cap.
                await lift_statement_timeout(conn)
                # callbacks FK-references shepherd_brain, so clear any leftover
                # rows for the doomed queries first (most are already reaped on
                # completion, but a crash can leave stragglers).
                cur = await conn.execute(
                    """
                    DELETE FROM callbacks WHERE query_id IN (
                        SELECT qid FROM shepherd_brain
                        WHERE state IN ('COMPLETED', 'ABANDONED')
                          AND COALESCE(stop_time, start_time)
                              < NOW() - make_interval(days => %s)
                    )
                    """,
                    (retention_days,),
                )
                result["callbacks"] = cur.rowcount or 0
                cur = await conn.execute(
                    """
                    DELETE FROM shepherd_brain
                    WHERE state IN ('COMPLETED', 'ABANDONED')
                      AND COALESCE(stop_time, start_time)
                          < NOW() - make_interval(days => %s)
                    """,
                    (retention_days,),
                )
                result["queries"] = cur.rowcount or 0
                await conn.commit()
            break
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "purge_old_queries", e)
                break
            logger.warning(
                f"Connection error purging old queries (attempt {attempt}): {e}"
            )
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to purge old queries: {e}")
            break
    if result["queries"] or result["callbacks"]:
        logger.info(
            f"Purged {result['queries']} terminal queries and "
            f"{result['callbacks']} leftover callbacks older than {retention_days}d"
        )
    return result


async def get_callback_query_id(
    callback_id: str,
    logger: logging.Logger,
) -> Union[str, None]:
    """Given a callback id, get the associated query id."""
    original_query = None
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("get_callback_query_id", logger) as conn:
                cursor = await conn.execute(
                    """
                SELECT query_id, otel_trace FROM callbacks WHERE callback_id = %s
                """,
                    (callback_id,),
                )
                row = await cursor.fetchone()
                if row is not None:
                    original_query = row
            break
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "get_callback_query_id", e)
                break
            logger.error(
                f"Connection error getting query id from callback after attempt {attempt}: {e}"
            )
            logger.info(f"Pool stats: {pool.get_stats()}")
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to get a query id from callback: {e}")
            break
    return original_query


async def get_recent_queries(
    domain: str,
    last_n_hours: float,
    active_only: bool,
    logger: logging.Logger,
) -> List[tuple]:
    """``shepherd_brain`` rows for one ARA's queries started in the last N hours,
    oldest first (``domain`` holds the ARA a query was routed to). With
    ``active_only``, only the ones still in flight."""
    sql = """
        SELECT * FROM shepherd_brain
        WHERE domain = %s AND start_time >= NOW() - make_interval(secs => %s)
    """
    if active_only:
        sql += " AND state NOT IN ('COMPLETED', 'ABANDONED')"
    sql += " ORDER BY start_time"
    try:
        async with pool.connection(settings.postgres_pool_timeout) as conn:
            cursor = await conn.execute(sql, (domain, float(last_n_hours) * 3600))
            return await cursor.fetchall()
    except Exception as e:
        logger.error(f"Failed to get recent queries: {e}")
        return []


async def get_query_state(
    query_id: str,
    logger: logging.Logger,
    raise_on_unavailable: bool = False,
):
    """Get the query state: its ``shepherd_brain`` row, or None.

    By default None also stands in for "Postgres couldn't be read", which
    suits the callers that poll and just try again. A caller for which None
    means "no such query" -- one that would give up on it -- passes
    ``raise_on_unavailable`` to get ``DatabaseUnavailableError`` instead.
    """
    query_state = None
    last_error: Optional[Exception] = None
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("get_query_state", logger) as conn:
                cursor = await conn.execute(
                    """
                SELECT * FROM shepherd_brain WHERE qid = %s
                """,
                    (query_id,),
                )
                return await cursor.fetchone()
        except OperationalError as e:
            last_error = e
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "get_query_state", e)
                break
            logger.error(
                f"Connection error getting query state after attempt {attempt}: {e}"
            )
            logger.info(f"Pool stats: {pool.get_stats()}")
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to get query state: {e}")
            last_error = e
            break
    if raise_on_unavailable:
        raise DatabaseUnavailableError(
            f"Couldn't read the state of query {query_id}: {last_error}"
        ) from last_error
    return query_state


# How long a finish claim (state FINISHING) is honoured before another
# finish_query may take it over: longer than one delivery can take (two 120s
# callback attempts plus backoff), so a live delivery is never doubled, but
# short enough that a task reclaimed after its finisher crashed still
# delivers well before the abandoned-query reaper.
FINISH_CLAIM_TIMEOUT_SEC = 600


async def claim_query_finish(query_id: str, logger: logging.Logger) -> bool:
    """Claim the right to finish ``query_id``: True for exactly one caller.

    The pipeline delivers tasks at least once, and several paths can each
    queue a finish_query for the same query (deadline expiry, the failure
    path, a reclaimed task), so a query could be delivered to its caller
    twice. The claim moves the query to FINISHING in one conditional UPDATE,
    so only the winner delivers. A COMPLETED query, or one another finisher
    claimed within ``FINISH_CLAIM_TIMEOUT_SEC``, is not claimed again. An
    ABANDONED one is: the reaper never told its caller, so a late finish
    still should. ``stop_time`` doubles as the claim time until completion
    overwrites it.

    Raises ``DatabaseUnavailableError`` when Postgres can't be reached.
    """
    last_error: Optional[Exception] = None
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("claim_query_finish", logger) as conn:
                cursor = await conn.execute(
                    """
                UPDATE shepherd_brain SET state = 'FINISHING', stop_time = NOW()
                WHERE qid = %s
                  AND state <> 'COMPLETED'
                  AND NOT (
                    state = 'FINISHING'
                    AND stop_time > NOW() - make_interval(secs => %s)
                  )
                RETURNING qid
                """,
                    (query_id, float(FINISH_CLAIM_TIMEOUT_SEC)),
                )
                row = await cursor.fetchone()
                await conn.commit()
            return row is not None
        except OperationalError as e:
            last_error = e
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "claim_query_finish", e)
                break
            logger.error(
                f"Connection error claiming query finish (attempt {attempt}): {e}"
            )
            await asyncio.sleep(0.1 * (2**attempt))
    raise DatabaseUnavailableError(
        f"Couldn't claim the finish of query {query_id}: {last_error}"
    ) from last_error


async def set_query_completed(
    query_id: str,
    status: str,
    logger: logging.Logger,
    description: Optional[str] = None,
):
    """This query is done.

    ``description`` is the client-safe reason a failed query gave (see
    ``shepherd_utils.query_errors``); ``/query`` and ``/asyncquery_status``
    report it. Left alone when not given.
    """
    for attempt in range(PG_RETRIES):
        try:
            async with timed_connection("set_query_completed", logger) as conn:
                if description is None:
                    await conn.execute(
                        """
                UPDATE shepherd_brain SET stop_time = NOW(), state = 'COMPLETED', status = %s WHERE qid = %s
                """,
                        (
                            status,
                            query_id,
                        ),
                    )
                else:
                    await conn.execute(
                        """
                UPDATE shepherd_brain SET stop_time = NOW(), state = 'COMPLETED', status = %s, description = %s WHERE qid = %s
                """,
                        (
                            status,
                            description,
                            query_id,
                        ),
                    )
                await conn.commit()
            # Wake whoever waits on this query (sync /query, ARAX streams).
            await completion.signal(completion.DONE, query_id)
            break
        except OperationalError as e:
            if is_disk_full_error(e):
                log_pg_disk_full(logger, "set_query_completed", e)
                break
            logger.error(
                f"Connection error setting query completed after attempt {attempt}: {e}"
            )
            logger.info(f"Pool stats: {pool.get_stats()}")
            await asyncio.sleep(0.1 * (2**attempt))
            continue
        except Exception as e:
            logger.error(f"Failed to successfully complete query in db: {e}")
            break
