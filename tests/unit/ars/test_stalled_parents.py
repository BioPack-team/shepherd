"""No single lost event may leave an ARS query Running forever.

A parent completes when whoever makes the last change under it runs the
completion check and finds ``merge_count == orig_count``. Under load either half
could fail for good: the check or a merge wake-up was lost (a Postgres pool
timeout, a Redis error, a worker killed), or a fold was dropped or done twice so
the counts could never agree. Nothing looked at the parent again.
"""

import asyncio
import datetime
import logging
import os
import uuid
from unittest.mock import AsyncMock

import pytest

import shepherd_utils.ars.db as ars_db
from shepherd_utils import broker
from shepherd_utils import db as shepherd_db
from shepherd_utils.ars import aras, lifecycle, payload_store
from shepherd_utils.config import settings
from workers.ars_fanout import worker as fanout
from workers.ars_merge import worker as merge
from workers.ars_premerge import worker as premerge
from workers.ars_watchdog import worker as watchdog

LOGGER = logging.getLogger(__name__)
PG_DSN = os.environ.get("SHEPHERD_TEST_PG_DSN")
ARAGORN, ARAX = "ara-shepherd-aragorn", "ara-shepherd-arax"


class _Store:
    """An in-memory ars_message table behind the ars_db functions."""

    def __init__(self):
        self.rows = {}

    def add(self, agent, status, ref=None, **fields):
        row = {
            "id": uuid.uuid4(),
            "agent": agent,
            "agent_name": agent,
            "status": status,
            "code": 202 if status == "R" else 200,
            "ref": ref,
            "result_count": None,
            "merged_version": None,
            "merged_versions_list": None,
            "params": {"query_type": "standard"},
            "updated_at": datetime.datetime.now(datetime.timezone.utc),
        }
        row.update(fields)
        self.rows[str(row["id"])] = row
        return row

    async def get(self, pk):
        row = self.rows.get(str(pk))
        return dict(row) if row else None

    async def children(self, pk):
        return [dict(r) for r in self.rows.values() if str(r["ref"]) == str(pk)]

    async def create(self, agent, status, code, ref=None, **_):
        return dict(self.add(agent, "R", ref=ref))

    async def update(self, pk, skip_coercion=False, only_if_status=None, **fields):
        row = self.rows.get(str(pk))
        if row is None or (only_if_status and row["status"] != only_if_status):
            return None
        base = fields.pop("only_if_merged_version", row["merged_version"])
        if str(base) != str(row["merged_version"]):
            return None
        row.update(fields)
        return dict(row)

    async def claim(self, pk, status, code, **fields):
        if self.rows[str(pk)]["status"] == status:
            return None
        return await self.update(pk, status=status, code=code, **fields)

    async def delete(self, pk):
        return self.rows.pop(str(pk), None) is not None

    def merges(self):
        return [r for r in self.rows.values() if r["agent"] == aras.MERGE_AGENT]


@pytest.fixture
def store(mocker, redis_mock, monkeypatch):
    s = _Store()
    for name, impl in {
        "get_message_row": s.get,
        "get_children": s.children,
        "create_message": s.create,
        "update_message": s.update,
        "claim_terminal_transition": s.claim,
        "delete_message": s.delete,
    }.items():
        mocker.patch.object(ars_db, name, side_effect=impl)
    for name in ("persist_data_copy", "clear_subscriptions", "save_message_data"):
        mocker.patch.object(ars_db, name, new_callable=AsyncMock)
    mocker.patch.object(ars_db, "load_message_data", AsyncMock(return_value={}))
    for module in (lifecycle, merge):
        mocker.patch.object(module, "notify_subscribers", new_callable=AsyncMock)
    for name in ("on_parent_complete", "on_parent_failed"):
        mocker.patch.object(lifecycle.cache, name, new_callable=AsyncMock)
    s.run_merge = mocker.patch.object(
        merge,
        "_run_merge_in_pool",
        AsyncMock(
            return_value={
                "stats": {"results": 2},
                "status": "D",
                "code": 200,
                "result_count": 2,
            }
        ),
    )

    # the unlock is a Lua script fakeredis cannot run
    async def _unlock(key, owner, logger):
        if await redis_mock["lock"].get(key) == owner:
            await redis_mock["lock"].delete(key)

    mocker.patch.object(merge, "remove_lock", side_effect=_unlock)
    monkeypatch.setattr(merge, "MERGE_RETRY_SEC", 0)
    return s


async def _finished_child(store, parent, agent):
    """A child whose response is premerged and handed to the merge."""
    child = store.add(agent, "D", ref=parent["id"], result_count=2)
    await ars_db.add_ready_child(parent["id"], child["id"], LOGGER)
    await shepherd_db.data_db_client.set(ars_db.premerged_key(child["id"]), b"x")
    return child


def _task(parent):
    return ["1-0", {"parent_pk": str(parent["id"]), "query_id": str(parent["id"])}]


async def _woken():
    return await broker.get_task("ars.merge", "consumer", "t", LOGGER)


@pytest.fixture
async def tree(store):
    parent = store.add(aras.DEFAULT_AGENT, "R")
    first = await _finished_child(store, parent, ARAGORN)
    second = await _finished_child(store, parent, ARAX)
    return store, store.rows[str(parent["id"])], first, second


# --- the merge ---------------------------------------------------------------


async def test_a_postgres_blip_does_not_cost_a_response_its_merge(tree, mocker):
    store, parent, first, _ = tree
    failures = iter([TimeoutError("couldn't get a connection after 5.00 sec")])

    async def _flaky(pk):
        if str(pk) == str(first["id"]):
            for error in failures:
                raise error
        return await store.get(pk)

    mocker.patch.object(ars_db, "get_message_row", side_effect=_flaky)
    await merge.ars_merge(_task(parent), LOGGER)
    assert parent["status"] == "D"
    assert [e[1] for e in parent["merged_versions_list"]] == [ARAGORN, ARAX]


async def test_a_merge_that_keeps_failing_does_not_wedge_the_drain(tree, mocker):
    store, parent, first, second = tree
    real = merge.merge_one
    attempts = []

    async def _merge_one(parent_pk, child_pk, *args):
        attempts.append(child_pk)
        if child_pk == str(first["id"]):
            raise TimeoutError
        await real(parent_pk, child_pk, *args)

    mocker.patch.object(merge, "merge_one", side_effect=_merge_one)
    await merge.ars_merge(_task(parent), LOGGER)
    assert attempts.count(str(first["id"])) == merge.MERGE_ATTEMPTS
    assert [e[1] for e in parent["merged_versions_list"]] == [ARAX]
    assert await ars_db.get_ready_children(parent["id"], LOGGER) == []


async def test_an_interrupted_folds_leftover_version_does_not_count(tree):
    """A worker killed mid-fold leaves its version Running; the redelivered
    task folds the child again. The leftover used to be timed out after 8
    minutes and put the counts one off for good."""
    store, parent, *_ = tree
    leftover = store.add(aras.MERGE_AGENT, "R", ref=parent["id"])
    await merge.ars_merge(_task(parent), LOGGER)
    assert str(leftover["id"]) not in store.rows
    assert parent["status"] == "D"


async def test_a_child_already_merged_is_not_folded_twice(tree):
    """Killed after the parent took the new version, before the version itself
    was finished and the child left the index."""
    store, parent, first, _ = tree
    done = store.add(aras.MERGE_AGENT, "R", ref=parent["id"])
    parent.update(
        merged_version=str(done["id"]),
        merged_versions_list=[[str(done["id"]), ARAGORN]],
        params={"stats": {"results": 2}},
    )
    await merge.ars_merge(_task(parent), LOGGER)
    assert store.run_merge.await_count == 1  # ARAX only
    assert (done["status"], done["result_count"]) == ("D", 2)
    assert parent["status"] == "D"


async def test_each_drain_holds_the_lock_under_its_own_name(tree, redis_mock):
    """Two drains of one process must not take each other's lock for theirs."""
    store, parent, *_ = tree
    owners = []

    async def _run(*args):
        key = ars_db.merge_lock_key(parent["id"])
        owners.append(await redis_mock["lock"].get(key))
        return {"stats": {}, "status": "D", "code": 200, "result_count": 2}

    merge._run_merge_in_pool.side_effect = _run
    await merge.ars_merge(_task(parent), LOGGER)
    await _finished_child(store, parent, "ara-shepherd-bte")
    await merge.ars_merge(_task(parent), LOGGER)
    assert len(owners) == 3 and len(set(owners)) == 2


async def test_a_fold_that_lost_its_lock_is_not_recorded(tree, redis_mock):
    """Another worker took the lock during the fold: it folds the same child
    from the same version, so recording this one too would count it twice."""
    store, parent, first, _ = tree
    key = ars_db.merge_lock_key(parent["id"])

    async def _run(*args):
        await redis_mock["lock"].set(key, "another-worker")
        return {"stats": {}, "status": "D", "code": 200, "result_count": 2}

    store.run_merge.side_effect = _run
    await merge.ars_merge(_task(parent), LOGGER)
    assert store.run_merge.await_count == 1
    assert store.merges() == [] and parent["merged_version"] is None
    # left for the worker that has the lock, which is still its own
    assert str(first["id"]) in await ars_db.get_ready_children(parent["id"], LOGGER)
    assert await redis_mock["lock"].get(key) == "another-worker"


async def test_a_failed_fold_that_lost_its_lock_is_not_a_failure(tree, redis_mock):
    """An E/500 version would take one off orig_count for a child the other
    worker merges."""
    store, parent, *_ = tree

    async def _run(*args):
        await redis_mock["lock"].set(ars_db.merge_lock_key(parent["id"]), "another")
        raise RuntimeError("pool gone")

    store.run_merge.side_effect = _run
    await merge.ars_merge(_task(parent), LOGGER)
    assert store.merges() == []


async def test_a_merge_recorded_during_the_fold_is_not_overwritten(tree):
    """The other worker recorded its merge of the same child between this one's
    look at the lock and its update: Postgres has the last word."""
    store, parent, first, _ = tree
    folded = []

    async def _run(current_pk, child_pk, *args):
        folded.append((current_pk, child_pk))
        if len(folded) == 1:
            other = store.add(aras.MERGE_AGENT, "D", ref=parent["id"], result_count=2)
            parent.update(
                merged_version=str(other["id"]),
                merged_versions_list=[[str(other["id"]), ARAGORN]],
            )
        return {"stats": {}, "status": "D", "code": 200, "result_count": 2}

    store.run_merge.side_effect = _run
    await merge.ars_merge(_task(parent), LOGGER)
    # ARAGORN once by the other worker, then ARAX on top of that
    assert [e[1] for e in parent["merged_versions_list"]] == [ARAGORN, ARAX]
    assert len(store.merges()) == 2 and len(folded) == 2
    assert folded[1][0] == parent["merged_versions_list"][0][0]
    assert parent["status"] == "D"


async def test_a_merges_counts_are_kept_before_it_can_complete_its_parent(tree):
    store, parent, *_ = tree
    counts = {"results_count": 2, "aux_graph_count": 1}
    store.run_merge.return_value = dict(store.run_merge.return_value, counts=counts)
    kept = []
    update = ars_db.update_message.side_effect

    async def _update(pk, *args, **fields):
        if fields.get("status") == "D" and str(pk) != str(parent["id"]):
            kept.append(await ars_db.get_merged_counts(pk, LOGGER))
        return await update(pk, *args, **fields)

    ars_db.update_message.side_effect = _update
    await merge.ars_merge(_task(parent), LOGGER)
    assert kept == [counts, counts]


async def test_a_discarded_version_leaves_no_file(store, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "ars_payload_dir", str(tmp_path))
    version = store.add(aras.MERGE_AGENT, "R")
    payload_store.write(version["id"], b"x")
    await lifecycle.discard_merged_version(version["id"], LOGGER)
    assert not payload_store.exists(version["id"])


async def test_a_redis_that_cannot_answer_does_not_cost_a_fold(tree, mocker):
    store, parent, *_ = tree
    mocker.patch.object(merge, "holds_lock", AsyncMock(side_effect=OSError("down")))
    await merge.ars_merge(_task(parent), LOGGER)
    assert store.run_merge.await_count == 2 and parent["status"] == "D"


@pytest.mark.parametrize(
    "worker, step",
    [(merge, "ars_merge"), (premerge, "ars_premerge"), (fanout, "ars_fanout")],
)
async def test_a_task_cut_off_by_shutdown_is_left_for_a_peer(mocker, worker, step):
    started = asyncio.Event()

    async def _hang(*args):
        started.set()
        await asyncio.sleep(60)

    mocker.patch.object(worker, step, side_effect=_hang)
    ack = mocker.patch.object(worker, "mark_task_as_complete", AsyncMock())
    mocker.patch.object(worker, "save_logs", AsyncMock())
    limiter = mocker.Mock()
    job = asyncio.create_task(
        worker.process_task(["1-0", {"parent_pk": "p"}], None, LOGGER, limiter)
    )
    await started.wait()
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    ack.assert_not_awaited()
    limiter.release.assert_called_once()


async def test_a_merge_cut_off_by_shutdown_keeps_its_child_ready(tree):
    _, parent, first, second = tree
    started = asyncio.Event()

    async def _hang(*args):
        started.set()
        await asyncio.sleep(60)

    merge._run_merge_in_pool.side_effect = _hang
    job = asyncio.create_task(merge.ars_merge(_task(parent), LOGGER))
    await started.wait()
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    ready = await ars_db.get_ready_children(parent["id"], LOGGER)
    assert ready == [str(first["id"]), str(second["id"])]
    assert await shepherd_db.data_db_client.exists(ars_db.premerged_key(first["id"]))


# --- the watchdog ------------------------------------------------------------


async def _settle(parent, age=90, has_children=True):
    return await lifecycle.settle_parent(parent["id"], age, has_children, LOGGER)


async def test_a_lost_merge_wakeup_is_sent_again(tree):
    _, parent, *_ = tree
    assert await _settle(parent) == "woken"
    await merge.ars_merge(await _woken(), LOGGER)
    assert parent["status"] == "D"
    assert len(parent["merged_versions_list"]) == 2


async def test_children_evicted_from_the_ready_index_are_put_back(tree):
    _, parent, *_ = tree
    await shepherd_db.data_db_client.delete(ars_db._ready_children_key(parent["id"]))
    assert await _settle(parent) == "woken"
    assert len(await ars_db.get_ready_children(parent["id"], LOGGER)) == 2


async def test_a_parent_somebody_is_merging_is_left_alone(tree, redis_mock):
    _, parent, *_ = tree
    await redis_mock["lock"].set(ars_db.merge_lock_key(parent["id"]), "w")
    assert await _settle(parent, age=10_000) == "merging"
    assert parent["status"] == "R" and await _woken() is None


async def test_a_lost_completion_check_is_made_up_for(tree, mocker):
    _, parent, *_ = tree
    check = mocker.patch.object(lifecycle, "check_parent_completion", AsyncMock())
    await merge.ars_merge(_task(parent), LOGGER)
    mocker.stop(check)
    assert parent["status"] == "R"
    assert await _settle(parent) == "completed"
    assert parent["status"] == "D"
    lifecycle.cache.on_parent_complete.assert_awaited_once()


async def test_counts_that_cannot_agree_no_longer_block_completion(store):
    """...but such a run may be missing results, so it is not cached."""
    parent = store.add(aras.DEFAULT_AGENT, "R")
    merged = store.add(aras.MERGE_AGENT, "D", ref=parent["id"], result_count=2)
    parent.update(merged_version=str(merged["id"]))
    for agent in (ARAGORN, ARAX):
        store.add(agent, "D", ref=parent["id"], result_count=2)
    await lifecycle.check_parent_completion(parent["id"], LOGGER)
    assert parent["status"] == "R"
    assert await _settle(parent) == "completed"
    assert parent["status"] == "D"
    lifecycle.cache.on_parent_failed.assert_awaited_once()
    lifecycle.cache.on_parent_complete.assert_not_awaited()


async def test_an_old_parent_completes_without_what_never_merged(tree):
    store, parent, *_ = tree
    store.add(aras.MERGE_AGENT, "R", ref=parent["id"])  # a dead fold's leftover
    age = settings.ars_timeout_parent_sec + 1
    assert await _settle(parent, age=age) == "completed"
    assert parent["status"] == "D"
    assert await ars_db.get_ready_children(parent["id"], LOGGER) == []


async def test_a_running_child_is_never_overruled(tree):
    store, parent, *_ = tree
    await merge.ars_merge(_task(parent), LOGGER)
    parent["status"] = "R"
    store.add("ara-shepherd-bte", "R", ref=parent["id"])
    await _settle(parent, age=10_000)
    assert parent["status"] == "R"


async def test_a_redis_error_does_not_read_as_nothing_left_to_merge(tree, mocker):
    _, parent, *_ = tree
    mocker.patch.object(
        shepherd_db.data_db_client, "zrange", AsyncMock(side_effect=ConnectionError)
    )
    with pytest.raises(ConnectionError):
        await _settle(parent)
    assert parent["status"] == "R"


async def test_a_parent_that_was_never_fanned_out_fails(store, mocker):
    parent = store.add(aras.DEFAULT_AGENT, "R")
    assert await _settle(parent, age=60, has_children=False) == "waiting"
    late = settings.ars_timeout_standard_sec + 1
    assert await _settle(parent, age=late, has_children=False) == "failed"
    assert (parent["status"], parent["code"]) == ("E", 500)
    # and a fanout that turns up after all does nothing
    send = mocker.patch.object(fanout, "send_to_ara", AsyncMock())
    await fanout.ars_fanout(_task(parent), LOGGER)
    send.assert_not_awaited()


async def test_one_failing_parent_does_not_stop_the_sweep(mocker):
    rows = [{"id": i, "age_sec": 90, "has_children": True} for i in range(3)]
    mocker.patch.object(ars_db, "get_stalled_parents", AsyncMock(return_value=rows))
    mocker.patch.object(
        lifecycle, "settle_parent", AsyncMock(side_effect=["woken", OSError, "woken"])
    )
    assert await watchdog.sweep_stalled_parents(LOGGER) == {"woken": 2, "error": 1}


async def test_a_failed_completion_check_does_not_stop_the_timeouts(mocker):
    old = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=1)
    rows = [
        {"id": i, "ts": old, "params": {}, "agent_name": ARAX, "ref": "p"}
        for i in range(2)
    ]
    mocker.patch.object(ars_db, "get_running_messages", AsyncMock(return_value=rows))
    mocker.patch.object(ars_db, "update_message", AsyncMock(return_value={}))
    mocker.patch.object(
        lifecycle, "check_parent_completion", AsyncMock(side_effect=TimeoutError)
    )
    assert await watchdog.sweep(LOGGER) == 2


# --- the scan, on a real Postgres --------------------------------------------


@pytest.fixture
async def ars_pg(monkeypatch):
    """A throwaway database with the ARS schema (SHEPHERD_TEST_PG_DSN)."""
    if not PG_DSN:
        pytest.skip("SHEPHERD_TEST_PG_DSN not set")
    import psycopg
    from psycopg_pool import AsyncConnectionPool

    name = f"ars_stall_{uuid.uuid4().hex[:8]}"
    async with await psycopg.AsyncConnection.connect(PG_DSN, autocommit=True) as admin:
        await admin.execute(f"CREATE DATABASE {name}")
    dsn = PG_DSN.rsplit("/", 1)[0] + f"/{name}"
    pool = AsyncConnectionPool(dsn, min_size=1, max_size=2, open=False)
    await pool.open()
    async with pool.connection() as conn:
        for ddl in shepherd_db._ars_schema_statements():
            await conn.execute(ddl)
    monkeypatch.setattr(shepherd_db, "pool", pool)
    try:
        yield pool
    finally:
        await pool.close()
        async with await psycopg.AsyncConnection.connect(
            PG_DSN, autocommit=True
        ) as admin:
            await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


async def test_the_scan_finds_only_parents_nothing_is_working_on(ars_pg):
    async def parent(*children, status="Running", fresh_child=False):
        row = await ars_db.create_message(aras.DEFAULT_AGENT, status, 202)
        for agent, child_status in children:
            await ars_db.create_message(agent, child_status, 200, ref=row["id"])
        async with ars_pg.connection() as conn:
            await conn.execute(
                "UPDATE ars_message SET ts = ts - interval '90 s', "
                "updated_at = updated_at - interval '90 s' WHERE id = %s"
                + ("" if fresh_child else " OR ref = %s"),
                (row["id"],) if fresh_child else (row["id"], row["id"]),
            )
        return row["id"]

    lost_check = await parent((ARAX, "Done"), (aras.MERGE_AGENT, "Done"))
    dead_fold = await parent((ARAX, "Done"), (aras.MERGE_AGENT, "Running"))
    childless = await parent()
    await parent((ARAX, "Done"), (ARAGORN, "Running"))  # an ARA is working
    await parent((ARAX, "Done"), fresh_child=True)  # just moved
    await parent((ARAX, "Done"), status="Done")  # finished
    await ars_db.create_message(aras.DEFAULT_AGENT, "Running", 202)  # just submitted

    rows = {r["id"]: r for r in await ars_db.get_stalled_parents(30, 100)}
    assert set(rows) == {lost_check, dead_fold, childless}
    assert rows[dead_fold]["has_children"] and not rows[childless]["has_children"]
    assert 89 < rows[childless]["age_sec"] < 120


async def test_a_merge_is_recorded_only_on_the_version_it_started_from(ars_pg):
    parent = (await ars_db.create_message(aras.DEFAULT_AGENT, "Running", 202))["id"]
    first, second = [
        (await ars_db.create_message(aras.MERGE_AGENT, "Running", 202, ref=parent))[
            "id"
        ]
        for _ in range(2)
    ]

    async def record(new, base):
        return await ars_db.update_message(
            parent, only_if_merged_version=base, merged_version=str(new)
        )

    assert await record(first, None) is not None
    assert await record(second, None) is None  # started before the first
    assert (await ars_db.get_message_row(parent))["merged_version"] == first
    assert await record(second, first) is not None

    # what the parent points at is never deleted from under it
    await lifecycle.discard_merged_version(second, LOGGER)
    assert await ars_db.get_message_row(second) is not None
