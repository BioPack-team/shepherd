"""Tests for the postgres-backed helpers in ``shepherd_utils.db``.

These cover ``add_query``, ``add_callback_id``, ``remove_callback_id``,
``get_running_callbacks``, ``cleanup_callbacks``, ``get_callback_query_id``,
``get_query_state``, ``set_query_completed``, plus the redis-only ``add_query``
storage path.

Each test patches ``shepherd_utils.db.pool`` with a custom AsyncMock chain so
the postgres path uses an in-process fake.
"""

import asyncio
import logging
import time
from unittest.mock import AsyncMock, MagicMock

import pytest
from psycopg import OperationalError
from psycopg_pool import AsyncConnectionPool

from shepherd_utils import db

logger = logging.getLogger(__name__)


def _install_pool_mock(
    mocker, *, cursor_fetchone=None, cursor_fetchall=None, raise_on_execute=None
):
    """Install a postgres pool mock at ``shepherd_utils.db.pool``.

    Returns ``(mock_conn, mock_pool)`` so tests can assert on the mock calls.
    The pool's ``connection(60)`` async context yields ``mock_conn``.
    ``conn.execute`` returns a cursor mock whose ``fetchone()`` / ``fetchall()``
    return the values supplied here.
    """
    mock_cursor = AsyncMock()
    mock_cursor.fetchone = AsyncMock(return_value=cursor_fetchone)
    mock_cursor.fetchall = AsyncMock(return_value=cursor_fetchall or [])

    mock_conn = AsyncMock()
    if raise_on_execute is not None:
        mock_conn.execute.side_effect = raise_on_execute
    else:
        mock_conn.execute.return_value = mock_cursor

    mock_pool = AsyncMock(spec=AsyncConnectionPool)
    mock_pool.connection.return_value.__aenter__.return_value = mock_conn
    mock_pool.connection.return_value.__aexit__.return_value = None
    mocker.patch.object(db, "pool", mock_pool)
    return mock_conn, mock_pool


# --- add_query ------------------------------------------------------------


@pytest.mark.asyncio
async def test_add_query_persists_to_redis_and_postgres(redis_mock, mocker):
    """``add_query`` writes the encoded query to redis (twice — query_id and
    response_id) and inserts a row into shepherd_brain."""
    mock_conn, _ = _install_pool_mock(mocker)
    await db.add_query(
        "qid-1", "rid-1", {"message": {}}, callback_url=None, logger=logger
    )

    # Both ids made it into redis.
    assert await redis_mock["data"].exists("qid-1")
    assert await redis_mock["data"].exists("rid-1")

    # Single INSERT issued. ``target`` defaults to None so the trailing
    # ``domain`` parameter is None as well.
    sql, params = mock_conn.execute.call_args.args
    assert "INSERT INTO shepherd_brain" in sql
    assert params == ("qid-1", "rid-1", None, "QUEUED", "OK", None)
    assert mock_conn.commit.called


@pytest.mark.asyncio
async def test_add_query_gives_response_empty_kgraph_and_results(redis_mock, mocker):
    """The stored response always has a knowledge graph and results, so a query
    nothing is ever merged into still hands every operation a full message;
    the stored query itself is left as submitted."""
    _install_pool_mock(mocker)
    qgraph = {"nodes": {"a": {"ids": ["MONDO:0001"]}, "b": {}}, "edges": {}}
    await db.add_query(
        "qid-e", "rid-e", {"message": {"query_graph": qgraph}}, None, logger
    )

    response = await db.get_message("rid-e", logger)
    assert response["message"] == {
        "query_graph": qgraph,
        "knowledge_graph": {"nodes": {}, "edges": {}},
        "results": [],
    }
    query = await db.get_message("qid-e", logger)
    assert query["message"] == {"query_graph": qgraph}


@pytest.mark.asyncio
async def test_add_query_keeps_submitted_kgraph_and_results(redis_mock, mocker):
    """A query that arrives with its own knowledge graph and results keeps them."""
    _install_pool_mock(mocker)
    message = {
        "query_graph": {"nodes": {}, "edges": {}},
        "knowledge_graph": {
            "nodes": {"X:1": {"categories": ["biolink:Gene"]}},
            "edges": {},
        },
        "results": [{"node_bindings": {}}],
    }
    await db.add_query("qid-k", "rid-k", {"message": message}, None, logger)

    response = await db.get_message("rid-k", logger)
    assert response["message"]["knowledge_graph"] == message["knowledge_graph"]
    assert response["message"]["results"] == message["results"]


@pytest.mark.asyncio
async def test_add_query_stores_target_as_domain(redis_mock, mocker):
    """``target`` passed to add_query is stored in the ``domain`` column."""
    mock_conn, _ = _install_pool_mock(mocker)
    await db.add_query(
        "qid-2",
        "rid-2",
        {"message": {}},
        callback_url=None,
        logger=logger,
        target="aragorn",
    )
    _, params = mock_conn.execute.call_args.args
    assert params == ("qid-2", "rid-2", None, "QUEUED", "OK", "aragorn")


@pytest.mark.asyncio
async def test_add_query_raises_when_redis_save_fails(redis_mock, mocker):
    """If both initial sets fail, add_query raises rather than continuing."""
    mocker.patch.object(
        db.data_db_client,
        "set",
        new_callable=mocker.AsyncMock,
        side_effect=Exception("simulated"),
    )
    with pytest.raises(Exception, match="Failed to save initial query"):
        await db.add_query(
            "qid-1", "rid-1", {"message": {}}, callback_url=None, logger=logger
        )


@pytest.mark.asyncio
async def test_add_query_raises_when_postgres_insert_fails(redis_mock, mocker):
    _install_pool_mock(mocker, raise_on_execute=Exception("pg down"))
    with pytest.raises(Exception, match="Failed to save initial query state"):
        await db.add_query(
            "qid-1",
            "rid-1",
            {"message": {}},
            callback_url="http://cb",
            logger=logger,
        )


# --- add_callback_id / remove_callback_id ---------------------------------


@pytest.mark.asyncio
async def test_add_callback_id_inserts_row(mocker):
    mock_conn, _ = _install_pool_mock(mocker)
    await db.add_callback_id("qid", "cb-1", '{"trace": 1}', logger)
    sql, params = mock_conn.execute.call_args.args
    assert "INSERT INTO callbacks" in sql
    assert params == ("qid", "cb-1", '{"trace": 1}')
    assert mock_conn.commit.called


@pytest.mark.asyncio
async def test_add_callback_id_retries_on_operational_error(mocker):
    """OperationalError causes a retry with exponential backoff. The second
    attempt succeeds."""
    mock_cursor = AsyncMock()
    mock_conn = AsyncMock()
    mock_conn.execute.side_effect = [
        OperationalError("first failed"),
        mock_cursor,
    ]
    mock_pool = AsyncMock(spec=AsyncConnectionPool)
    mock_pool.connection.return_value.__aenter__.return_value = mock_conn
    mock_pool.connection.return_value.__aexit__.return_value = None
    mocker.patch.object(db, "pool", mock_pool)
    # Don't actually sleep.
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)

    await db.add_callback_id("qid", "cb-1", "{}", logger)
    assert mock_conn.execute.call_count == 2


@pytest.mark.asyncio
async def test_add_callback_id_raises_non_operational_errors(mocker):
    """Non-OperationalError exceptions are re-raised without retrying: a lookup
    sent with an unregistered callback id has its results rejected."""
    mock_conn, _ = _install_pool_mock(mocker, raise_on_execute=ValueError("bad"))
    with pytest.raises(ValueError, match="bad"):
        await db.add_callback_id("qid", "cb-1", "{}", logger)
    assert mock_conn.execute.call_count == 1


@pytest.mark.asyncio
async def test_add_callback_id_raises_once_postgres_stays_down(mocker):
    mock_conn, _ = _install_pool_mock(
        mocker, raise_on_execute=OperationalError("connection refused")
    )
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    with pytest.raises(db.DatabaseUnavailableError, match="cb-1"):
        await db.add_callback_id("qid", "cb-1", "{}", logger)
    assert mock_conn.execute.call_count == db.PG_RETRIES


@pytest.mark.asyncio
async def test_remove_callback_id_runs_delete(mocker):
    mock_conn, _ = _install_pool_mock(mocker)
    await db.remove_callback_id("cb-1", logger)
    sql, params = mock_conn.execute.call_args.args
    assert "DELETE FROM callbacks" in sql
    assert params == ("cb-1",)


@pytest.mark.asyncio
async def test_remove_callback_id_retries_on_operational_error(mocker):
    mock_cursor = AsyncMock()
    mock_conn = AsyncMock()
    mock_conn.execute.side_effect = [OperationalError("x"), mock_cursor]
    mock_pool = AsyncMock(spec=AsyncConnectionPool)
    mock_pool.connection.return_value.__aenter__.return_value = mock_conn
    mock_pool.connection.return_value.__aexit__.return_value = None
    mocker.patch.object(db, "pool", mock_pool)
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    await db.remove_callback_id("cb-1", logger)
    assert mock_conn.execute.call_count == 2


# --- get_running_callbacks / cleanup_callbacks ----------------------------


@pytest.mark.asyncio
async def test_get_running_callbacks_returns_rows(mocker):
    rows = [("cb-1",), ("cb-2",)]
    mock_conn, _ = _install_pool_mock(mocker, cursor_fetchall=rows)
    out = await db.get_running_callbacks("qid", logger)
    assert out == rows


@pytest.mark.asyncio
async def test_get_running_callbacks_propagates_non_operational_error(mocker):
    """Non-OperationalError exceptions are re-raised so callers can decide."""
    _install_pool_mock(mocker, raise_on_execute=RuntimeError("kaboom"))
    with pytest.raises(RuntimeError, match="kaboom"):
        await db.get_running_callbacks("qid", logger)


@pytest.mark.asyncio
async def test_get_running_callbacks_raises_once_postgres_stays_down(mocker):
    """Never an empty list for an outage: the lookup workers read [] as every
    callback being back and move the query on with partial results."""
    mock_conn, _ = _install_pool_mock(
        mocker, raise_on_execute=OperationalError("connection refused")
    )
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    with pytest.raises(db.DatabaseUnavailableError, match="qid"):
        await db.get_running_callbacks("qid", logger)
    assert mock_conn.execute.call_count == db.PG_RETRIES


@pytest.mark.asyncio
async def test_cleanup_callbacks_runs_delete(mocker):
    mock_conn, _ = _install_pool_mock(mocker)
    await db.cleanup_callbacks("qid-99", logger)
    sql, params = mock_conn.execute.call_args.args
    assert "DELETE FROM callbacks" in sql
    assert params == ("qid-99",)


# --- get_callback_query_id ------------------------------------------------


@pytest.mark.asyncio
async def test_get_callback_query_id_returns_row(mocker):
    """Found row is returned as-is (a (query_id, otel_trace) tuple)."""
    mock_conn, _ = _install_pool_mock(mocker, cursor_fetchone=("qid-1", "{}"))
    out = await db.get_callback_query_id("cb-1", logger)
    assert out == ("qid-1", "{}")


@pytest.mark.asyncio
async def test_get_callback_query_id_returns_none_when_missing(mocker):
    _install_pool_mock(mocker, cursor_fetchone=None)
    out = await db.get_callback_query_id("missing", logger)
    assert out is None


# --- get_query_state / set_query_completed --------------------------------


@pytest.mark.asyncio
async def test_get_query_state_returns_full_row(mocker):
    fake_row = ("qid-1", "now", None, "QUEUED", "OK", None, None, "rid-1", None)
    _install_pool_mock(mocker, cursor_fetchone=fake_row)
    out = await db.get_query_state("qid-1", logger)
    assert out == fake_row


@pytest.mark.asyncio
async def test_get_query_state_returns_none_when_missing(mocker):
    _install_pool_mock(mocker, cursor_fetchone=None)
    out = await db.get_query_state("ghost", logger)
    assert out is None


@pytest.mark.asyncio
async def test_get_query_state_outage_reads_as_none_by_default(mocker):
    """The polling callers just look again, so None is fine for them."""
    _install_pool_mock(mocker, raise_on_execute=OperationalError("down"))
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    assert await db.get_query_state("qid-1", logger) is None


@pytest.mark.asyncio
async def test_get_query_state_can_tell_an_outage_from_a_missing_query(mocker):
    _install_pool_mock(mocker, raise_on_execute=OperationalError("down"))
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    with pytest.raises(db.DatabaseUnavailableError, match="qid-1"):
        await db.get_query_state("qid-1", logger, raise_on_unavailable=True)

    _install_pool_mock(mocker, cursor_fetchone=None)
    assert await db.get_query_state("ghost", logger, raise_on_unavailable=True) is None


@pytest.mark.asyncio
async def test_set_query_completed_runs_update(mocker):
    mock_conn, _ = _install_pool_mock(mocker)
    await db.set_query_completed("qid-1", "OK", logger)
    sql, params = mock_conn.execute.call_args.args
    assert "UPDATE shepherd_brain" in sql
    assert params == ("OK", "qid-1")
    assert mock_conn.commit.called


@pytest.mark.asyncio
async def test_set_query_completed_retries_on_operational_error(mocker):
    mock_cursor = AsyncMock()
    mock_conn = AsyncMock()
    mock_conn.execute.side_effect = [OperationalError("x"), mock_cursor]
    mock_pool = AsyncMock(spec=AsyncConnectionPool)
    mock_pool.connection.return_value.__aenter__.return_value = mock_conn
    mock_pool.connection.return_value.__aexit__.return_value = None
    mocker.patch.object(db, "pool", mock_pool)
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    await db.set_query_completed("qid-1", "OK", logger)
    assert mock_conn.execute.call_count == 2


# --- initialize_db / shutdown_db ------------------------------------------


@pytest.mark.asyncio
async def test_initialize_and_shutdown_open_and_close_pool(mocker):
    mock_pool = AsyncMock(spec=AsyncConnectionPool)
    mocker.patch.object(db, "pool", mock_pool)
    await db.initialize_db()
    assert mock_pool.open.called
    await db.shutdown_db()
    assert mock_pool.close.called


@pytest.mark.asyncio
async def test_initialize_db_applies_callback_indexes(mocker):
    """Startup runs the idempotent schema upgrades (under an advisory lock) so
    existing deployments get the callbacks indexes without re-running
    init_db.sql."""
    mock_conn, mock_pool = _install_pool_mock(mocker)
    await db.initialize_db()
    assert mock_pool.open.called
    executed = " ".join(str(c.args[0]) for c in mock_conn.execute.call_args_list)
    assert "pg_advisory_xact_lock" in executed
    assert "idx_callbacks_callback_id" in executed
    assert "idx_callbacks_query_id" in executed
    assert mock_conn.commit.called


@pytest.mark.asyncio
async def test_initialize_db_skips_upgrades_when_indexes_present(mocker):
    """The pre-flight catalog check short-circuits the common case: when every
    upgrade index already exists, no advisory lock is taken and no DDL runs, so
    a whole fleet booting at once doesn't queue on one lock for a no-op."""
    # +5: the ARS schema marker index (idx_ars_message_ref), the ARS
    # response-cache marker (idx_ars_response_cache_source), the ARS
    # registry-retirement marker (idx_ars_message_agent), the payload
    # marker (idx_ars_message_stored) and the retained-rows marker
    # (idx_ars_message_retained) joined the pre-flight set when those
    # upgrades were added to startup.
    mock_conn, mock_pool = _install_pool_mock(
        mocker, cursor_fetchone=(len(db._SCHEMA_UPGRADES) + 5,)
    )
    await db.initialize_db()
    assert mock_pool.open.called
    executed = " ".join(str(c.args[0]) for c in mock_conn.execute.call_args_list)
    assert "pg_advisory_xact_lock" not in executed
    assert "CREATE INDEX" not in executed


@pytest.mark.asyncio
async def test_initialize_db_survives_schema_upgrade_failure(mocker):
    """A failed upgrade (e.g. transient connection error) is logged, not
    raised -- workers must still start."""
    mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    mock_conn, mock_pool = _install_pool_mock(
        mocker, raise_on_execute=OperationalError("pg not ready")
    )
    await db.initialize_db()
    assert mock_pool.open.called


@pytest.mark.asyncio
async def test_initialize_db_retries_schema_upgrades(mocker):
    """A blip on the first attempt (the DB is still coming up) is retried with
    backoff rather than burning the one attempt and logging a traceback."""
    sleep = mocker.patch("asyncio.sleep", new_callable=mocker.AsyncMock)
    apply = mocker.patch.object(
        db,
        "apply_schema_upgrades",
        new_callable=mocker.AsyncMock,
        side_effect=[OperationalError("pg in recovery"), None],
    )
    mocker.patch.object(db, "pool", AsyncMock(spec=AsyncConnectionPool))
    await db.initialize_db()
    assert apply.await_count == 2
    assert sleep.await_count == 1


# --- pool checkout ---------------------------------------------------------


def test_pool_checkout_pings_only_idle_connections():
    """The pool's check/reset/configure hooks are the idle-only ones."""
    assert db.pool._check is db.check_idle_connection
    assert db.pool._reset is db._mark_idle
    assert db.pool._configure is db._mark_idle


@pytest.mark.asyncio
async def test_a_connection_back_from_use_moments_ago_is_not_pinged(
    mocker, monkeypatch
):
    monkeypatch.setattr(db.settings, "postgres_pool_check_idle_sec", 30.0)
    ping = mocker.patch.object(
        db.AsyncConnectionPool, "check_connection", new_callable=AsyncMock
    )
    conn = MagicMock()
    await db._mark_idle(conn)
    await db.check_idle_connection(conn)
    ping.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_connection_idle_past_the_threshold_is_pinged(mocker, monkeypatch):
    monkeypatch.setattr(db.settings, "postgres_pool_check_idle_sec", 30.0)
    ping = mocker.patch.object(
        db.AsyncConnectionPool, "check_connection", new_callable=AsyncMock
    )
    conn = MagicMock()
    setattr(conn, db._IDLE_SINCE, time.monotonic() - 31)
    await db.check_idle_connection(conn)
    ping.assert_awaited_once_with(conn)


@pytest.mark.asyncio
async def test_a_connection_with_no_idle_stamp_is_pinged(mocker):
    """Defensive: a connection the hooks never saw is checked, not trusted."""
    ping = mocker.patch.object(
        db.AsyncConnectionPool, "check_connection", new_callable=AsyncMock
    )
    conn = MagicMock(spec=[])
    await db.check_idle_connection(conn)
    ping.assert_awaited_once_with(conn)


@pytest.mark.asyncio
async def test_a_failed_ping_propagates_so_the_pool_replaces_the_connection(
    mocker, monkeypatch
):
    monkeypatch.setattr(db.settings, "postgres_pool_check_idle_sec", 0.0)
    mocker.patch.object(
        db.AsyncConnectionPool,
        "check_connection",
        new_callable=AsyncMock,
        side_effect=OperationalError("terminating connection"),
    )
    conn = MagicMock()
    await db._mark_idle(conn)
    with pytest.raises(OperationalError):
        await db.check_idle_connection(conn)


# --- ARS registry retirement -------------------------------------------------


@pytest.mark.asyncio
async def test_migrate_ars_registry_moves_actor_fk_to_agent_column(mocker):
    """A volume from before de-federation still has ars_message.actor and the
    ars_agent/ars_channel/ars_actor tables: the upgrade adds ``agent``,
    backfills it from the old join so existing trees keep their agent names,
    drops the FK column, then drops the three tables."""
    mock_conn, _ = _install_pool_mock(mocker, cursor_fetchone=(True,))
    await db._migrate_ars_registry(mock_conn)
    executed = [str(c.args[0]) for c in mock_conn.execute.call_args_list]
    joined = " ".join(executed)
    assert "ADD COLUMN IF NOT EXISTS agent TEXT" in joined
    assert "UPDATE ars_message m SET agent = g.name" in joined
    assert "SET agent = '' WHERE agent IS NULL" in joined
    assert "ALTER COLUMN agent SET NOT NULL" in joined
    assert "DROP COLUMN actor" in joined
    # the column (and its FK) goes before the tables it pointed at
    assert joined.index("DROP COLUMN actor") < joined.index(
        "DROP TABLE IF EXISTS ars_actor"
    )
    assert "DROP TABLE IF EXISTS ars_channel" in joined
    assert "DROP TABLE IF EXISTS ars_agent" in joined


@pytest.mark.asyncio
async def test_migrate_ars_registry_is_a_noop_on_a_current_volume(mocker):
    """No ``actor`` column (fresh volume, or already migrated): nothing is
    altered; the table drops are IF NOT EXISTS and harmless."""
    mock_conn, _ = _install_pool_mock(mocker, cursor_fetchone=(False,))
    await db._migrate_ars_registry(mock_conn)
    executed = [str(c.args[0]) for c in mock_conn.execute.call_args_list]
    assert not any("ALTER TABLE" in sql for sql in executed)
    assert not any("UPDATE ars_message" in sql for sql in executed)
    assert sum("DROP TABLE IF EXISTS" in sql for sql in executed) == 3


@pytest.mark.asyncio
async def test_initialize_db_runs_the_registry_migration_before_the_ddl(mocker):
    mock_conn, _ = _install_pool_mock(mocker, cursor_fetchone=(0,))
    await db.initialize_db()
    executed = [str(c.args[0]) for c in mock_conn.execute.call_args_list]
    lock = next(i for i, sql in enumerate(executed) if "pg_advisory_xact_lock" in sql)
    drop = next(
        i for i, sql in enumerate(executed) if "DROP TABLE IF EXISTS ars_actor" in sql
    )
    create = next(
        i
        for i, sql in enumerate(executed)
        if "CREATE TABLE IF NOT EXISTS ars_message" in sql
    )
    assert lock < drop < create
    assert any("idx_ars_message_agent" in sql for sql in executed)


# --- statement timeout / slow-call reporting --------------------------------


def test_conninfo_caps_statement_time():
    """Every pooled connection carries the request-path statement cap, so a
    stalled Postgres can't hold a connection checked out indefinitely."""
    assert (
        f"options=-c%20statement_timeout%3D{db.settings.postgres_statement_timeout_ms}"
        in db.CONNINFO
    )


@pytest.mark.asyncio
async def test_schema_upgrades_lift_the_statement_cap(mocker):
    """Waiting on the fleet-wide advisory lock must not be cancelled by the
    cap, so the upgrade transaction lifts it before taking the lock."""
    mock_conn, _ = _install_pool_mock(mocker)
    await db.initialize_db()
    executed = [str(c.args[0]) for c in mock_conn.execute.call_args_list]
    lift = executed.index("SET LOCAL statement_timeout = 0")
    lock = next(i for i, sql in enumerate(executed) if "pg_advisory_xact_lock" in sql)
    assert lift < lock


@pytest.mark.asyncio
async def test_purge_old_queries_lifts_the_statement_cap(mocker):
    mock_conn, _ = _install_pool_mock(mocker)
    await db.purge_old_queries(30, logger)
    first = str(mock_conn.execute.call_args_list[0].args[0])
    assert first == "SET LOCAL statement_timeout = 0"


@pytest.mark.asyncio
async def test_slow_request_path_call_logs_pg_slow(mocker, caplog):
    """A connection held past ``postgres_slow_ms`` is reported with how long
    it waited for and held the connection."""
    mock_conn, mock_pool = _install_pool_mock(mocker, cursor_fetchone=("qid",))
    mock_pool.get_stats = lambda: {"pool_available": 0}
    mocker.patch.object(db.settings, "postgres_slow_ms", 5)
    cursor = mock_conn.execute.return_value

    async def slow_execute(*args, **kwargs):
        await asyncio.sleep(0.02)
        return cursor

    mock_conn.execute.side_effect = slow_execute
    with caplog.at_level(logging.WARNING):
        await db.get_query_state("qid", logger)
    assert "PG_SLOW op=get_query_state wait_ms=" in caplog.text
    assert "pool_available=0" in caplog.text


@pytest.mark.asyncio
async def test_fast_request_path_call_logs_nothing(mocker, caplog):
    _install_pool_mock(mocker, cursor_fetchone=("qid",))
    with caplog.at_level(logging.WARNING):
        await db.get_query_state("qid", logger)
    assert "PG_SLOW" not in caplog.text


@pytest.mark.asyncio
async def test_event_loop_lag_is_reported(mocker, caplog):
    """A loop held by inline (blocking) work wakes the monitor late, and the
    overshoot is logged."""
    mocker.patch.object(db.settings, "event_loop_lag_warn_ms", 100)
    with caplog.at_level(logging.WARNING):
        monitor = asyncio.create_task(db.monitor_event_loop_lag(logger))
        await asyncio.sleep(0)  # let the monitor start its first sleep
        time.sleep(0.8)  # hold the loop, as inline CPU work would
        await asyncio.sleep(0.05)
        monitor.cancel()
    assert "EVENT_LOOP_LAG lag_ms=" in caplog.text
