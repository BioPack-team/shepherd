"""Shepherd Broker Manager."""

import asyncio
import logging
import time

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from . import redis_clients
from .config import settings

# Kept under their old names for callers and tests; the tuning itself lives
# with the rest of the client construction (redis_clients.keepalive_options).
_keepalive_options = redis_clients.keepalive_options
_KEEPALIVE_OPTIONS = _keepalive_options()

# Which Redis each of these talks to -- one shared server by default, a Redis
# per role or a Sentinel-managed primary when configured -- is decided in
# shepherd_utils/redis_clients.py.
broker_redis_pool = redis_clients.async_pool(
    redis_clients.BROKER,
    max_connections=10,
    timeout=30,
    socket_timeout=7,  # Needs to be greater than get_task xgroupread timeout
    socket_connect_timeout=10,
    health_check_interval=30,
    decode_responses=True,
    retry_on_timeout=True,
)

lock_redis_pool = redis_clients.async_pool(
    redis_clients.LOCK,
    max_connections=10,
    timeout=30,
    socket_timeout=5,
    socket_connect_timeout=10,
    health_check_interval=30,
    decode_responses=True,
    retry_on_timeout=True,
)

broker_client = aioredis.Redis(connection_pool=broker_redis_pool)
lock_client = aioredis.Redis(connection_pool=lock_redis_pool)


class BrokerHealth:
    """Tracks how long this worker has gone without a successful broker read.

    ``get_task`` records a success on every completed read (an empty read counts
    -- the broker answered) and a failure on every exception. The worker poll
    loop consults ``seconds_since_success`` to decide when the broker has been
    unreachable long enough that *this* worker is wedged and should exit for
    Kubernetes to replace it with a fresh connection.

    Initialized as "just succeeded" so a worker that starts up while the broker
    is unreachable still gets a full grace window before exiting -- otherwise a
    fleet-wide outage would send every freshly-restarted pod straight back into
    a crash loop.
    """

    def __init__(self) -> None:
        self._last_success = time.monotonic()
        self.consecutive_failures = 0

    def record_success(self) -> None:
        self._last_success = time.monotonic()
        self.consecutive_failures = 0

    def record_failure(self) -> None:
        self.consecutive_failures += 1

    def seconds_since_success(self) -> float:
        return time.monotonic() - self._last_success


# Module-level singleton: one worker process has exactly one broker pool, so one
# health view. Reset in tests via ``broker_health.record_success()``.
broker_health = BrokerHealth()


# (stream, group) pairs this process has already created (or found). get_task
# polls in a loop, so creating the group before every read was one extra
# round trip per poll; it is now created once, and again only if a read says
# the group is gone (NOGROUP: the stream key was deleted or the broker lost
# its data).
_known_groups: set = set()


async def create_consumer_group(stream, group, logger: logging.Logger) -> bool:
    """Ensure a redis consumer group exists. True once it does."""
    try:
        await broker_client.xgroup_create(stream, group, "0", mkstream=True)
    except ResponseError:
        # BUSYGROUP: it already exists
        pass
    except Exception as e:
        logger.warning(f"Failed to create consumer group: {e}")
        return False
    _known_groups.add((stream, group))
    return True


def _is_nogroup(e: Exception) -> bool:
    return isinstance(e, ResponseError) and str(e).startswith("NOGROUP")


# Attempts for a strict (``raise_on_failure``) enqueue: rides out a brief
# broker blip (0.1s, then 0.2s between tries) before giving up.
STRICT_ADD_ATTEMPTS = 3


async def add_task(queue, payload, logger: logging.Logger, raise_on_failure=False):
    """Put a payload on the queue for a worker to pick up.

    ``raise_on_failure`` is for callers that must not carry on as if the task
    exists when it doesn't: a hand-off that ACKs its own task afterwards, or a
    success response that promises the work is queued (ARS submit returning
    201, intake returning Accepted). Swallowing the failure there leaves a
    query with no next step and nobody told. Such callers get a few retries
    first, then the error. Default stays swallow-and-log for fire-and-forget
    callers.
    """
    attempts = STRICT_ADD_ATTEMPTS if raise_on_failure else 1
    for attempt in range(attempts):
        if attempt:
            await asyncio.sleep(0.1 * (2 ** (attempt - 1)))
        try:
            await broker_client.xadd(queue, payload)
            return
        except Exception as e:
            # failed to put message on ara stream
            logger.error(
                f"Failed to put new task on the queue (attempt {attempt + 1}/"
                f"{attempts}): {e}, inputs: {queue}, {payload}"
            )
            if attempt == attempts - 1 and raise_on_failure:
                raise


# How long an empty read waits for a message before get_task returns None.
# Tests shorten it (tests/conftest.py), since draining a stream always ends on
# an empty read.
GET_TASK_BLOCK_MS = 5000


async def get_task(stream, group, consumer, logger: logging.Logger):
    """Get an ara task from the queue."""
    try:
        if (stream, group) not in _known_groups:
            await create_consumer_group(stream, group, logger)
        try:
            messages = await broker_client.xreadgroup(
                group, consumer, {stream: ">"}, count=1, block=GET_TASK_BLOCK_MS
            )
        except ResponseError as e:
            if not _is_nogroup(e):
                raise
            # the group went away under us: make it again and read once more
            _known_groups.discard((stream, group))
            await create_consumer_group(stream, group, logger)
            messages = await broker_client.xreadgroup(
                group, consumer, {stream: ">"}, count=1, block=GET_TASK_BLOCK_MS
            )
        # The broker answered -- an empty read is still a healthy read.
        broker_health.record_success()
        if messages:
            # logger.info(messages)
            stream, message_list = messages[0]
            return message_list[0]

    except Exception as e:
        broker_health.record_failure()
        logger.info(f"Failed to get task for {stream}, {e}")
        # wait a second before trying again, handle intermittent disconnections
        await asyncio.sleep(1)
        pass
    return None


# Cap each per-stream duration queue so a stopped monitor can't OOM the broker.
# 10k entries per stream is well above what we'd accumulate in a 30s drain
# window even at peak load.
_DURATION_QUEUE_CAP = 10000


def _duration_key(stream: str) -> str:
    return f"monitor:task_durations:{stream}"


def _duration_ms(started_at) -> "int | None":
    """Milliseconds since a task's ``_started_at`` stamp, or None without one."""
    if not started_at:
        return None
    try:
        return max(0, int((time.time() - float(started_at)) * 1000))
    except (TypeError, ValueError):
        return None


async def mark_task_as_complete(
    stream, group, msg_id, logger: logging.Logger, retries=0, started_at=""
):
    """Send ACK message back to queue, then delete the entry.

    Streams aren't used for replay/audit here, so once a message has been
    successfully processed we delete it to keep ``XLEN`` bounded. The XDEL is
    best-effort: a failure leaves the message acked-but-present, which a
    periodic janitor in the monitor cleans up.

    With ``started_at`` (the task's ``_started_at`` stamp) the task's
    duration is pushed onto ``monitor:task_durations:{stream}`` for the
    monitor's latency charts, also best-effort. All of it goes in one
    pipelined round trip; only a failed XACK is retried.
    """
    duration_ms = _duration_ms(started_at)
    try:
        pipe = broker_client.pipeline(transaction=False)
        pipe.xack(stream, group, msg_id)
        pipe.xdel(stream, msg_id)
        if duration_ms is not None:
            pipe.lpush(_duration_key(stream), str(duration_ms))
            pipe.ltrim(_duration_key(stream), 0, _DURATION_QUEUE_CAP - 1)
        results = await pipe.execute(raise_on_error=False)
        if isinstance(results[0], Exception):
            raise results[0]
        if isinstance(results[1], Exception):
            logger.debug(f"XDEL failed for {msg_id} in {stream}: {results[1]}")
        for r in results[2:]:
            if isinstance(r, Exception):
                logger.debug(f"Failed to record task duration for {stream}: {r}")
                break

    except Exception as e:
        retries += 1
        logger.info(
            f"Failed to mark task {msg_id} in stream {stream} as complete. Try #{retries}. Trying again, {e}"
        )
        if retries < 5:
            # the duration was pushed only if the pipeline got that far; a
            # lost sample is fine, a doubled one would skew the percentiles
            await mark_task_as_complete(stream, group, msg_id, logger, retries)
        else:
            logger.error(
                f"[{msg_id}] Failed to successfully ACK message even though it was completed."
            )


# How much longer than its lease a lock's key lives. Redis at its ``maxmemory``
# evicts the keys closest to expiry first (volatile-ttl), whichever database they
# are in, and a key that expires with a 45s lease is among the first to go: its
# holder worked on while another worker took the lock. With this on top, every
# payload is closer to expiry than any lock. The lease is read off the time left:
# a lock nobody refreshed has no more than this, and may be taken over.
LOCK_GRACE_MS = 7 * 24 * 3600 * 1000

# Take over a lock whose lease is over (or that is gone after all).
TAKEOVER_SCRIPT = """
local left = redis.call("pttl", KEYS[1])
if left == -1 or left > tonumber(ARGV[3]) then
    return 0
end
redis.call("set", KEYS[1], ARGV[1], "PX", ARGV[2])
return 1
"""


def _in_lease(left_ms: int) -> bool:
    """Whether a lock with this much time left (``PTTL``) is held. A key that
    never expires (-1) is; a missing one (-2) is not."""
    return left_ms == -1 or left_ms > LOCK_GRACE_MS


async def _take_lock(key: str, owner: str, lease_ms: int) -> bool:
    """One attempt at a lock. Raises on a Redis error."""
    expiry_ms = lease_ms + LOCK_GRACE_MS
    if await lock_client.set(key, owner, px=expiry_ms, nx=True):
        return True
    if _in_lease(await lock_client.pttl(key)):
        return False
    takeover = lock_client.register_script(TAKEOVER_SCRIPT)
    return bool(await takeover(keys=[key], args=[owner, expiry_ms, LOCK_GRACE_MS]))


async def is_locked(key: str) -> bool:
    """Whether somebody holds a lock and still refreshes it. Raises on a Redis
    error."""
    return _in_lease(await lock_client.pttl(key))


async def holds_lock(key: str, owner: str) -> bool:
    """Whether ``owner`` still has the lock: nobody took it over, even if its
    lease ran out. Raises on a Redis error."""
    return await lock_client.get(key) == owner


async def try_lock(
    response_id: str,
    consumer_id: str,
    logger: logging.Logger,
    ttl_sec: int = 45,
) -> bool:
    """Non-blocking lock attempt, held for ``ttl_sec`` unless refreshed.

    Unlike ``acquire_lock`` this never waits for a held lock to be released. The
    merge_message worker uses it so that a worker which loses the race for a
    query's lock returns immediately to do other work instead of sitting idle --
    the worker that holds the lock drains the whole query anyway.
    """
    try:
        return await _take_lock(response_id, consumer_id, ttl_sec * 1000)
    except Exception as e:
        logger.error(f"Failed to attempt lock: {e}")
        return False


async def acquire_lock(
    response_id: str,
    consumer_id: str,
    logger: logging.Logger,
):
    """Acquire a redis lock for a given row."""
    pubsub = None
    got_lock = False
    try:
        pubsub = lock_client.pubsub()
        await pubsub.subscribe(response_id)
        for i in range(12):
            if await _take_lock(response_id, consumer_id, 45_000):
                got_lock = True
                break
            try:
                await pubsub.get_message(ignore_subscribe_messages=True, timeout=5)
            except asyncio.TimeoutError:
                logger.debug(f"Timed out trying to get lock on try {i}")
                pass
            # await asyncio.sleep(1)
            # try again

    except Exception as e:
        logger.error(f"Failed to successfully lock message: {e}")
    finally:
        if pubsub is not None:
            await pubsub.unsubscribe(response_id)
            await pubsub.aclose()
        return got_lock


UNLOCK_SCRIPT = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    redis.call("del", KEYS[1])
    redis.call("publish", KEYS[1], "released")
    return 1
else
    return 0
end
"""


async def remove_lock(
    response_id: str,
    consumer_id: str,
    logger: logging.Logger,
):
    """Acquire a redis lock for a given row."""
    try:
        unlock_script = lock_client.register_script(UNLOCK_SCRIPT)
        await unlock_script(keys=[response_id], args=[consumer_id])
    except Exception as e:
        logger.error(f"Failed to successfully unlock message: {e}")


REFRESH_SCRIPT = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("pexpire", KEYS[1], ARGV[2])
else
    return 0
end
"""


async def refresh_lock(
    response_id: str,
    consumer_id: str,
    ttl_ms: int,
    logger: logging.Logger,
) -> bool:
    """Extend our own lock to ``ttl_ms`` from now (compare-and-PEXPIRE).

    Only refreshes if we still hold the lock, so a lock that already lapsed and
    was taken by someone else is never clobbered. Used by the merge worker
    to keep a long drain from letting the lock lapse mid-merge.
    """
    try:
        refresh_script = lock_client.register_script(REFRESH_SCRIPT)
        result = await refresh_script(
            keys=[response_id], args=[consumer_id, ttl_ms + LOCK_GRACE_MS]
        )
        return bool(result)
    except Exception as e:
        logger.error(f"Failed to refresh lock: {e}")
        return False
