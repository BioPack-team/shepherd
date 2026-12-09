"""Parity tests for the ars_merge worker.

Upstream reference: NCATSTranslator/Relay @ 3e65975 utils.py
merge_and_post_process + merge_received + post_process: lock, merge-child
creation, fold into the running merged_version, parent bookkeeping
(merged_version, merged_versions_list append, params.stats), the
merged_version_begun notification, then post-processing (blocklist ->
annotate -> appraise_confidence -> stats, with the exact failure codes:
444 for the cleanup stages and the stat calc, confidence failures only
logged; the null-attribute scrub was removed upstream in Relay PR #885),
the merged_version_available notification and the parent completion
check.

Work comes from the merge-ready index (real, on fakeredis here): the worker
holding the parent's lock drains it in arrival order, one merged version per
child; a loser acks. The fold + post-process run in a pool child; the tests
stand the pool call in with an outcome, and exercise the child function
itself against fakeredis blobs with the annotator package mocked.
"""

import asyncio
import contextlib
import copy
import datetime
import json
import logging
import pathlib
import uuid
from unittest.mock import AsyncMock

import pytest

import shepherd_utils.ars.annotate as annotate_mod
import shepherd_utils.ars.db as ars_db
import shepherd_utils.broker as broker_mod
from shepherd_utils.ars import ranker_fusion
from workers.ars_merge import worker as merge_worker

LOGGER = logging.getLogger(__name__)
UTC = datetime.timezone.utc
TS = datetime.datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


def load_corpus(name):
    return json.loads(pathlib.Path(f"tests/fixtures/ars_corpus/{name}").read_text())


def _outcome(**overrides):
    out = {
        "stats": {"results": 2, "knowledge_graph_nodes": 4},
        "status": "D",
        "code": 200,
        "result_count": 2,
        "result_stat": {"mean": 0.5},
        "logs": [(logging.INFO, "child says hi")],
    }
    out.update(overrides)
    return out


@pytest.fixture
def env(mocker, redis_mock):
    parent_pk = uuid.uuid4()
    child_pk = uuid.uuid4()
    child2_pk = uuid.uuid4()
    rows = {
        str(parent_pk): {
            "id": parent_pk,
            "status": "R",
            "code": 202,
            "agent": "ars-default-agent",
            "ref": None,
            "merged_version": None,
            "merged_versions_list": None,
            "params": {"query_type": "standard"},
            "result_count": None,
        },
        str(child_pk): {
            "id": child_pk,
            "status": "D",
            "code": 200,
            "agent": "ara-shepherd-aragorn",
            "ref": parent_pk,
            "result_count": 2,
        },
        str(child2_pk): {
            "id": child2_pk,
            "status": "D",
            "code": 200,
            "agent": "ara-shepherd-arax",
            "ref": parent_pk,
            "result_count": 1,
        },
    }
    merge_pks = []

    def _patch(name, **kwargs):
        return mocker.patch.object(ars_db, name, new_callable=AsyncMock, **kwargs)

    def _create(**kw):
        pk = uuid.uuid4()
        merge_pks.append(pk)
        rows[str(pk)] = {
            "id": pk,
            "status": "R",
            "code": 202,
            "agent": kw["agent"],
            "ref": kw.get("ref"),
            "result_count": None,
            "updated_at": TS,
        }
        return dict(rows[str(pk)])

    def _update(pk, **kw):
        row = rows.setdefault(str(pk), {"id": pk})
        row.update({k: v for k, v in kw.items() if k != "skip_coercion"})
        return dict(row)

    return {
        "parent_pk": parent_pk,
        "child_pk": child_pk,
        "child2_pk": child2_pk,
        "rows": rows,
        "merge_pks": merge_pks,
        "get_message_row": _patch(
            "get_message_row", side_effect=lambda pk: rows.get(str(pk))
        ),
        "create_message": _patch("create_message", side_effect=_create),
        "update_message": _patch("update_message", side_effect=_update),
        "persist_data_copy": _patch("persist_data_copy"),
        # the parent's data is the submitted TRAPI 2.0 query
        "load_message_data": _patch(
            "load_message_data",
            return_value={
                "message": {"query_graph": {"nodes": {}, "edges": {}}},
                "parameters": {"log_level": "DEBUG"},
            },
        ),
        "notify": mocker.patch.object(
            merge_worker, "notify_subscribers", new_callable=AsyncMock
        ),
        "completion": mocker.patch.object(
            merge_worker.lifecycle, "check_parent_completion", new_callable=AsyncMock
        ),
        "run_merge": mocker.patch.object(
            merge_worker,
            "_run_merge_in_pool",
            new_callable=AsyncMock,
            return_value=_outcome(),
        ),
        # the unlock is a Lua script fakeredis cannot run; try_lock itself
        # (a plain SET NX) is real
        "remove_lock": mocker.patch.object(
            merge_worker, "remove_lock", new_callable=AsyncMock
        ),
    }


def _task(env, child_pk=None):
    return [
        "tid",
        {
            "parent_pk": str(env["parent_pk"]),
            "child_pk": str(child_pk or env["child_pk"]),
            "agent_name": "ara-shepherd-aragorn",
            "query_id": str(env["parent_pk"]),
            "log_level": "20",
            "otel": "{}",
        },
    ]


async def _ready(env, *children):
    for pk in children:
        await ars_db.add_ready_child(env["parent_pk"], pk, LOGGER)
        await asyncio.sleep(0.002)  # distinct arrival stamps


async def _merge_tasks():
    from shepherd_utils.broker import get_task

    tasks = []
    while True:
        t = await get_task("ars.merge", "consumer", "t", LOGGER)
        if t is None:
            return tasks
        tasks.append(t)


def _updates_for(env, pk):
    return [
        c.kwargs
        for c in env["update_message"].await_args_list
        if c.args and str(c.args[0]) == str(pk)
    ]


def _events(env):
    return [c.args[1]["event_type"] for c in env["notify"].await_args_list]


async def test_first_merge(env, redis_mock, caplog):
    await _ready(env, env["child_pk"])
    with caplog.at_level(logging.INFO, logger=LOGGER.name):
        await merge_worker.ars_merge(_task(env), LOGGER)

    # merge child created under the ars agent, ref = parent, then the fold
    # + post-process for it in the pool
    kw = env["create_message"].await_args.kwargs
    assert kw["agent"] == "ars-ars-agent"
    assert str(kw["ref"]) == str(env["parent_pk"])
    (merge_pk,) = env["merge_pks"]
    args = env["run_merge"].await_args.args
    assert args[0] is None  # first merge: no current merged version
    assert str(args[1]) == str(env["child_pk"])
    assert str(args[2]) == str(merge_pk)
    assert args[3] == "ara-shepherd-aragorn"
    # the parent's span context rides along so the child's fold and
    # post-process spans join this trace
    assert isinstance(args[5], dict)
    # ...and the query's TRAPI 2.0 parameters, for the merged versions to echo
    assert args[7] == {"log_level": "DEBUG"}

    # parent bookkeeping in one update
    pupdate = next(
        u for u in _updates_for(env, env["parent_pk"]) if "merged_version" in u
    )
    assert str(pupdate["merged_version"]) == str(merge_pk)
    assert pupdate["merged_versions_list"] == [[str(merge_pk), "ara-shepherd-aragorn"]]
    assert pupdate["params"]["stats"]["results"] == 2
    assert pupdate["merge_semaphore"] is False

    # the merged child's final state, from the post-process outcome
    final = next(u for u in _updates_for(env, merge_pk) if "status" in u)
    assert final["status"] == "D"
    assert final["code"] == 200
    assert final["result_count"] == 2
    assert final["result_stat"] == {"mean": 0.5}
    env["persist_data_copy"].assert_awaited_once()
    # the merge's result count is carried up to the parent
    assert {"result_count": 2} in _updates_for(env, env["parent_pk"])

    # begun, then available, then the completion check
    assert _events(env) == ["merged_version_begun", "merged_version_available"]
    begun = env["notify"].await_args_list[0].args[1]
    assert begun["complete"] is False
    assert begun["merged_versions_list"] == [[str(merge_pk), "ara-shepherd-aragorn"]]
    available = env["notify"].await_args_list[1].args[1]
    assert available["merged_version"] == str(merge_pk)
    assert available["stats"] == {"results": 2, "knowledge_graph_nodes": 4}
    env["completion"].assert_awaited_once()

    # the child is drained from the index, the lock released, and the pool
    # child's stage logs replayed into the query's logger
    assert await ars_db.get_ready_children(env["parent_pk"], LOGGER) == []
    env["remove_lock"].assert_awaited_once()
    assert env["remove_lock"].await_args.args[0] == merge_worker._lock_key(
        env["parent_pk"]
    )
    assert "child says hi" in caplog.text
    assert await _merge_tasks() == []


async def test_second_merge_uses_current(env, redis_mock):
    prev = uuid.uuid4()
    env["rows"][str(env["parent_pk"])]["merged_version"] = prev
    env["rows"][str(env["parent_pk"])]["merged_versions_list"] = [
        [str(prev), "ara-shepherd-arax"]
    ]
    await _ready(env, env["child_pk"])
    await merge_worker.ars_merge(_task(env), LOGGER)
    args = env["run_merge"].await_args.args
    assert str(args[0]) == str(prev)
    pupdate = next(
        u for u in _updates_for(env, env["parent_pk"]) if "merged_version" in u
    )
    (merge_pk,) = env["merge_pks"]
    assert pupdate["merged_versions_list"] == [
        [str(prev), "ara-shepherd-arax"],
        [str(merge_pk), "ara-shepherd-aragorn"],
    ]


async def test_drain_folds_every_ready_child_in_arrival_order(env, redis_mock):
    """Two children ready at once: the lock holder folds both, oldest first,
    each into its own merged version chained off the previous one, with the
    full begun/available/completion sequence per version."""
    await _ready(env, env["child_pk"], env["child2_pk"])
    await merge_worker.ars_merge(_task(env), LOGGER)

    assert env["create_message"].await_count == 2
    first, second = env["merge_pks"]
    calls = env["run_merge"].await_args_list
    assert [str(c.args[1]) for c in calls] == [
        str(env["child_pk"]),
        str(env["child2_pk"]),
    ]
    assert calls[0].args[0] is None
    assert str(calls[1].args[0]) == str(first)  # chained off the first version
    assert calls[1].args[3] == "ara-shepherd-arax"
    assert env["rows"][str(env["parent_pk"])]["merged_versions_list"] == [
        [str(first), "ara-shepherd-aragorn"],
        [str(second), "ara-shepherd-arax"],
    ]
    assert _events(env) == [
        "merged_version_begun",
        "merged_version_available",
        "merged_version_begun",
        "merged_version_available",
    ]
    assert env["completion"].await_count == 2
    assert await ars_db.get_ready_children(env["parent_pk"], LOGGER) == []
    assert await _merge_tasks() == []


async def test_a_childs_premerged_copy_is_deleted_once_the_merge_has_attempted_it(
    env, redis_mock
):
    """#252: the premerged form is the merge's working copy, not the child's
    payload. Once the child is folded -- or the fold has failed -- nothing
    reads it again; the child's own entry (its ARA's response) stays."""
    import shepherd_utils.db as shepherd_db

    for child in (env["child_pk"], env["child2_pk"]):
        await shepherd_db.data_db_client.set(str(child), b"the ARA's response")
        await shepherd_db.data_db_client.set(ars_db.premerged_key(child), b"premerged")
    env["run_merge"].side_effect = [_outcome(), RuntimeError("fold failed")]
    await _ready(env, env["child_pk"], env["child2_pk"])

    await merge_worker.ars_merge(_task(env), LOGGER)

    for child in (env["child_pk"], env["child2_pk"]):
        assert await shepherd_db.data_db_client.get(ars_db.premerged_key(child)) is None
        assert await shepherd_db.data_db_client.get(str(child)) is not None


async def test_lock_busy_acks_without_reenqueue(env, redis_mock):
    """A worker that loses the parent's lock does nothing: its child is in
    the index and the holder drains it. No re-enqueue, no wait."""
    await _ready(env, env["child_pk"])
    assert await broker_mod.try_lock(
        merge_worker._lock_key(env["parent_pk"]), "other-worker", LOGGER
    )
    await merge_worker.ars_merge(_task(env), LOGGER)
    env["create_message"].assert_not_awaited()
    env["run_merge"].assert_not_awaited()
    assert await _merge_tasks() == []
    # still there for the holder
    assert await ars_db.get_ready_children(env["parent_pk"], LOGGER) == [
        str(env["child_pk"])
    ]


async def test_child_arriving_after_the_final_read_gets_one_wake(
    env, mocker, redis_mock
):
    """A child recorded after the holder's last empty read but before the
    lock was released has a wake task that found the lock held and acked;
    the holder's post-release recheck kicks exactly one new wake for it."""
    seen = [[str(env["child_pk"])], [], [str(env["child2_pk"])]]
    mocker.patch.object(
        ars_db,
        "get_ready_children",
        new_callable=AsyncMock,
        side_effect=lambda pk, logger: seen.pop(0) if seen else [],
    )
    await merge_worker.ars_merge(_task(env), LOGGER)
    assert env["run_merge"].await_count == 1
    tasks = await _merge_tasks()
    assert len(tasks) == 1
    assert tasks[0][1]["parent_pk"] == str(env["parent_pk"])
    assert "_started_at" not in tasks[0][1]


async def test_merge_failure_ends_the_merge_child_at_once(env, redis_mock):
    """Upstream merge_received swallows the failure and returns {}, leaving the
    shell merge child Running until the 8-minute watchdog 598s it. C8-7
    (#214): the shell goes to E/500 right away and the completion check runs,
    the semaphore is released, and the drain goes on to the next child."""
    await _ready(env, env["child_pk"], env["child2_pk"])

    async def _run(current_pk, child_pk, *a):
        if str(child_pk) == str(env["child_pk"]):
            raise RuntimeError("merge exploded")
        return _outcome(result_count=1)

    env["run_merge"].side_effect = _run
    await merge_worker.ars_merge(_task(env), LOGGER)

    failed_shell, good = env["merge_pks"]
    # the failed shell is ended, with no bookkeeping pointing at it
    assert [u for u in _updates_for(env, failed_shell) if "status" in u] == [
        {"status": "E", "code": 500}
    ]
    assert env["rows"][str(env["parent_pk"])]["merged_version"] == str(good)
    assert env["rows"][str(env["parent_pk"])]["merge_semaphore"] is False
    assert _events(env) == ["merged_version_begun", "merged_version_available"]
    # once for the failed shell, once for the good merge
    assert env["completion"].await_count == 2
    # both attempted, both cleared: a poison child cannot wedge the drain
    assert await ars_db.get_ready_children(env["parent_pk"], LOGGER) == []


async def test_no_results_leaves_the_parent_count_alone(env, redis_mock):
    """A merged message with no results must not stamp a count on the
    parent -- there is nothing to report yet."""
    env["run_merge"].return_value = _outcome(result_count=None, result_stat=None)
    await _ready(env, env["child_pk"])
    await merge_worker.ars_merge(_task(env), LOGGER)
    assert {"result_count": None} not in _updates_for(env, env["parent_pk"])
    assert not any(
        "result_count" in u and "merged_version" not in u
        for u in _updates_for(env, env["parent_pk"])
    )
    (merge_pk,) = env["merge_pks"]
    final = next(u for u in _updates_for(env, merge_pk) if "status" in u)
    assert "result_count" not in final


async def test_postprocess_failure_codes_land_on_the_merged_child(env, redis_mock):
    """The pool child reports upstream's sticky stage codes; the row gets
    them, the notifications and completion check still go out."""
    env["run_merge"].return_value = _outcome(status="E", code=444)
    await _ready(env, env["child_pk"])
    await merge_worker.ars_merge(_task(env), LOGGER)
    (merge_pk,) = env["merge_pks"]
    final = next(u for u in _updates_for(env, merge_pk) if "status" in u)
    assert final["status"] == "E"
    assert final["code"] == 444
    assert _events(env) == ["merged_version_begun", "merged_version_available"]
    env["completion"].assert_awaited_once()


# ---------------------------------------------------------------------------
# pool side: the fold (golden-backed) and the post-process stages
# ---------------------------------------------------------------------------


@pytest.fixture
def sync_blobs(monkeypatch):
    import fakeredis

    import shepherd_utils.db as shepherd_db

    sync_redis = fakeredis.FakeRedis()
    monkeypatch.setattr(shepherd_db, "_sync_data_db_client", sync_redis)
    return shepherd_db


async def test_merge_survives_an_unreadable_query(env, redis_mock):
    """The parameters echo is not worth failing a merge over."""
    env["load_message_data"].side_effect = RuntimeError("redis down")
    await _ready(env, env["child_pk"])
    await merge_worker.ars_merge(_task(env), LOGGER)
    assert env["run_merge"].await_args.args[7] == {}
    assert _events(env) == ["merged_version_begun", "merged_version_available"]


def test_merge_in_child_folds_messages(sync_blobs):
    """The pool-side merge against real (fake) redis blobs matches the
    golden-tested mergeMessages path."""
    shepherd_db = sync_blobs
    aragorn = load_corpus("response_aragorn.json")
    arax = load_corpus("response_arax.json")
    child_pk = "11111111-1111-1111-1111-111111111111"
    current_pk = "22222222-2222-2222-2222-222222222222"
    new_pk = "33333333-3333-3333-3333-333333333333"

    shepherd_db.save_message_sync(ars_db.premerged_key(child_pk), aragorn)
    stats = merge_worker.merge_in_child(None, child_pk, current_pk)
    first = shepherd_db.get_message_sync(current_pk)
    assert first["message"]["results"] == aragorn["message"]["results"]
    assert stats["results"] == 2

    shepherd_db.save_message_sync(ars_db.premerged_key(child_pk), arax)
    stats = merge_worker.merge_in_child(
        current_pk, child_pk, new_pk, {"log_level": "DEBUG"}
    )
    merged = shepherd_db.get_message_sync(new_pk)
    assert stats["results"] == 3
    assert set(merged["message"]["knowledge_graph"]["edges"].keys()) == {
        "e1",
        "e2",
        "e3",
        "e9",
    }
    # every saved version is a TRAPI 2.0 Response echoing the query's
    # parameters
    _assert_trapi2_response(merged, {"log_level": "DEBUG"})
    # the shared result's node bindings are unioned per query node (2.0:
    # one {"ids"} object each)
    shared = next(
        r
        for r in merged["message"]["results"]
        if r["node_bindings"]["on"] == {"ids": ["CHEBI:6801"]}
    )
    assert shared["node_bindings"]["sn"] == {"ids": ["MONDO:0005148"]}
    assert {a["resource_id"] for a in shared["analyses"]} == {
        "infores:aragorn",
        "infores:arax",
    }


def _has_null(obj):
    if isinstance(obj, dict):
        return any(v is None or _has_null(v) for v in obj.values())
    if isinstance(obj, list):
        return any(_has_null(v) for v in obj)
    return False


def _assert_trapi2_response(payload, parameters=None):
    from translator_tom import Response

    from shepherd_utils.ars.trapi import validate
    from shepherd_utils.trapi import BIOLINK_VERSION, SCHEMA_VERSION

    Response.from_dict(payload)
    assert validate(payload)
    assert payload["schema_version"] == SCHEMA_VERSION
    assert payload["biolink_version"] == BIOLINK_VERSION
    if parameters:
        assert payload["parameters"] == parameters
    else:
        assert "parameters" not in payload
    assert not _has_null(payload)
    message = payload["message"]
    assert message.get("auxiliary_graphs", None) != {}
    assert payload.get("logs", None) != []


def test_merge_in_child_resolves_knowledge_level_conflicts(sync_blobs):
    """Two ARAs return the same edge id with different knowledge levels /
    agent types: the merged edge keeps ONE valid value per member -- the
    one already merged (earlier ARA), except that a provided value beats
    not_provided -- never upstream's [merged, current] list."""
    shepherd_db = sync_blobs
    aragorn = load_corpus("response_aragorn.json")
    arax = load_corpus("response_arax.json")
    a_e1 = aragorn["message"]["knowledge_graph"]["edges"]["e1"]
    x_e1 = arax["message"]["knowledge_graph"]["edges"]["e1"]
    a_e1["knowledge_level"], a_e1["agent_type"] = "knowledge_assertion", "not_provided"
    x_e1["knowledge_level"], x_e1["agent_type"] = "prediction", "text_mining_agent"
    current_pk = "22222222-2222-2222-2222-222222222222"
    child_pk = "11111111-1111-1111-1111-111111111111"
    new_pk = "33333333-3333-3333-3333-333333333333"
    shepherd_db.save_message_sync(ars_db.premerged_key(child_pk), aragorn)
    merge_worker.merge_in_child(None, child_pk, current_pk)
    shepherd_db.save_message_sync(ars_db.premerged_key(child_pk), arax)
    merge_worker.merge_in_child(current_pk, child_pk, new_pk)
    merged = shepherd_db.get_message_sync(new_pk)
    e1 = merged["message"]["knowledge_graph"]["edges"]["e1"]
    # the value already served by the first merged version stands
    assert e1["knowledge_level"] == "knowledge_assertion"
    # but a provided agent type beats aragorn's not_provided
    assert e1["agent_type"] == "text_mining_agent"
    _assert_trapi2_response(merged)


ANNOTATIONS = {
    "MONDO:0005148": {"disease_info": {"mondo": "0005148"}},
    "CHEBI:6801": [{"notfound": True}],
    "NCBIGene:5468": {"gene_info": {"symbol": "PPARG"}},
}


@pytest.fixture
def bt_annotator(mocker):
    """The in-process biothings_annotator package, mocked at the Annotator
    class (upstream uses the same package; no HTTP is involved)."""
    inst = mocker.MagicMock()
    inst.annotate_curie_list = AsyncMock(return_value=ANNOTATIONS)
    mocker.patch.object(annotate_mod.annotator, "Annotator", return_value=inst)
    # any HTTP during post-process is a regression: the Appraiser and the
    # annotator API transport are both gone
    mocker.patch(
        "httpx.AsyncClient.post",
        new_callable=AsyncMock,
        side_effect=AssertionError("postprocess made an HTTP call"),
    )
    return inst


def _expected_confidence(result):
    product = 1
    for analysis in result.get("analyses") or []:
        if analysis.get("score") is not None:
            product = product * (1 - analysis["score"])
    return 1 - product


def _merged_row():
    return {"id": str(uuid.uuid4()), "code": 202, "updated_at": TS}


async def test_postprocess_happy_path(bt_annotator):
    data = load_corpus("response_aragorn.json")
    expected_confidences = [_expected_confidence(r) for r in data["message"]["results"]]

    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER
    )

    # the package was asked to annotate exactly the unannotated valid curies
    (curie_list,) = bt_annotator.annotate_curie_list.await_args.args
    assert sorted(curie_list) == ["CHEBI:6801", "MONDO:0005148", "NCBIGene:5468"]

    # merged child -> D/200 with result_count + result_stat
    assert outcome["status"] == "D"
    assert outcome["code"] == 200
    assert outcome["result_count"] == 2
    assert outcome["result_stat"]

    # ordering_components computed locally by appraise_confidence; no sugeno
    results = data["message"]["results"]
    for result, confidence in zip(results, expected_confidences):
        assert result["ordering_components"] == {
            "confidence": confidence,
            "clinical_evidence": 0.0,
            "novelty": 0.0,
        }
        assert "sugeno" not in result
        assert "rank" not in result
    nodes = data["message"]["knowledge_graph"]["nodes"]
    annotated = [
        a
        for a in nodes["MONDO:0005148"]["attributes"]
        if a.get("attribute_type_id") == "biothings_annotations"
    ]
    assert len(annotated) == 1
    assert annotated[0]["value"] == ANNOTATIONS["MONDO:0005148"]
    # notfound entries ([{"notfound": true}]) are skipped
    assert not any(
        a.get("attribute_type_id") == "biothings_annotations"
        for a in nodes["CHEBI:6801"]["attributes"]
    )


async def test_postprocess_confidence_failure_only_logged(bt_annotator, mocker):
    """appraise_confidence failures are logged and swallowed: the message
    still completes D/200 (upstream post_process @ 3e65975)."""
    mocker.patch.object(
        merge_worker, "appraise_confidence", side_effect=RuntimeError("confidence boom")
    )
    data = load_corpus("response_aragorn.json")
    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER
    )
    assert outcome["status"] == "D"
    assert outcome["code"] == 200
    assert outcome["result_count"] == 2


async def test_postprocess_stat_calc_failure_is_444(bt_annotator, mocker):
    """A ScoreStatCalc/result-count failure marks the merged child E/444 and
    skips the 202->200 flip; the data carries the error log entries."""
    mocker.patch.object(
        merge_worker, "ScoreStatCalc", side_effect=RuntimeError("stat boom")
    )
    data = load_corpus("response_aragorn.json")
    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER
    )
    assert outcome["status"] == "E"
    assert outcome["code"] == 444
    # len(results) was assigned before the stat calc raised, as upstream
    assert outcome["result_count"] == 2
    assert any(
        entry["message"] == "Error in score stat calculation"
        for entry in data.get("logs", [])
    )


async def test_postprocess_empty_results_still_completes(bt_annotator):
    """No results: the count/stat/confidence block is skipped entirely and
    the 202 shell still flips to D/200."""
    data = load_corpus("response_aragorn.json")
    data["message"]["results"] = []
    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER
    )
    assert outcome["status"] == "D"
    assert outcome["code"] == 200
    assert outcome["result_count"] is None


async def test_postprocess_annotator_failure_is_444(mocker):
    """A package-level annotation failure marks the merged child E/444 and
    the 444 sticks through the successful later stages, as upstream."""
    inst = mocker.MagicMock()
    inst.annotate_curie_list = AsyncMock(side_effect=RuntimeError("annotator down"))
    mocker.patch.object(annotate_mod.annotator, "Annotator", return_value=inst)
    data = load_corpus("response_aragorn.json")
    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER
    )
    assert outcome["status"] == "E"
    assert outcome["code"] == 444
    assert outcome["result_count"] == 2
    assert any(
        entry["message"].startswith("node annotation internal error")
        for entry in data.get("logs", [])
    )


async def test_postprocess_without_annotation(bt_annotator):
    """annotate=False (ars_annotation_mode "premerge" or "off") skips the
    stage; the rest of the post-process still completes D/200."""
    data = load_corpus("response_aragorn.json")
    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER, annotate=False
    )
    bt_annotator.annotate_curie_list.assert_not_awaited()
    assert outcome["status"] == "D"
    assert outcome["code"] == 200
    assert all("ordering_components" in r for r in data["message"]["results"])


# ---------------------------------------------------------------------------
# weighted RRF ranker fusion in post-process (Relay PR #897)
# ---------------------------------------------------------------------------


@pytest.fixture
def rrf_defaults(monkeypatch):
    for var in ("ARS_RRF_ENABLED", "ARS_RRF_ARAGORN_WEIGHT", "ARS_RRF_C"):
        monkeypatch.delenv(var, raising=False)


def _on_curie(result):
    return result["node_bindings"]["on"]["ids"][0]


def _ranking(data, *curies):
    """``data``'s results reordered as an ARA's own ranking."""
    by_curie = {_on_curie(r): r for r in data["message"]["results"]}
    return [copy.deepcopy(by_curie[c]) for c in curies]


async def test_postprocess_ranker_fusion_orders_by_the_incoming_ranking(
    bt_annotator, rrf_defaults
):
    """Confidence puts CHEBI first; Aragorn's own answer ranked the gene
    first, and the fused order follows Aragorn's."""
    data = load_corpus("response_aragorn.json")
    incoming = {"results": _ranking(data, "NCBIGene:5468", "CHEBI:6801")}

    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER, True, incoming, []
    )

    results = data["message"]["results"]
    assert [_on_curie(r) for r in results] == ["NCBIGene:5468", "CHEBI:6801"]
    assert [r["rrf_rank"] for r in results] == [1, 2]
    assert results[0]["rrf_ranker_ranks"] == {"infores:shepherd-aragorn": 1}
    assert results[0]["rrf_score"] == pytest.approx(0.9 / 41)
    assert results[1]["rrf_ranker_contributions"] == {
        "infores:shepherd-aragorn": pytest.approx(0.9 / 42)
    }
    assert any(
        e["message"].startswith("Weighted RRF ranker fusion applied")
        and e["level"] == "DEBUG"
        for e in data["logs"]
    )
    # the stats are over the confidences appraise_confidence set
    assert (outcome["status"], outcome["code"]) == ("D", 200)
    assert outcome["result_stat"]["mean"] == pytest.approx((0.83 + 0.41) / 2)


async def test_postprocess_ranker_fusion_reads_the_finished_children(
    bt_annotator, rrf_defaults, mocker, caplog
):
    """A finished child's own answer overrides the incoming one for its
    source; a child without a weight is not read; a child whose response
    is gone is left out with a warning."""
    data = load_corpus("response_aragorn.json")
    incoming = {"results": _ranking(data, "NCBIGene:5468", "CHEBI:6801")}
    answers = {
        "c-aragorn": _ranking(data, "CHEBI:6801", "NCBIGene:5468"),
        "c-arax": KeyError("c-arax"),
    }

    def load(child_pk):
        answer = answers[child_pk]
        if isinstance(answer, Exception):
            raise answer
        return answer

    loader = mocker.patch.object(merge_worker, "_load_ranker_results", side_effect=load)
    rankers = [
        {
            "id": "c-aragorn",
            "agent": "ara-shepherd-aragorn",
            "inforesid": "infores:shepherd-aragorn",
        },
        {
            "id": "c-bte",
            "agent": "ara-shepherd-bte",
            "inforesid": "infores:shepherd-bte",
        },
        {
            "id": "c-arax",
            "agent": "ara-shepherd-arax",
            "inforesid": "infores:shepherd-arax",
        },
    ]
    with caplog.at_level(logging.WARNING):
        await merge_worker.postprocess_message(
            data, _merged_row(), "ara-shepherd-aragorn", LOGGER, True, incoming, rankers
        )

    assert [c.args[0] for c in loader.call_args_list] == ["c-aragorn", "c-arax"]
    results = data["message"]["results"]
    assert [_on_curie(r) for r in results] == ["CHEBI:6801", "NCBIGene:5468"]
    assert all(
        set(r["rrf_ranker_ranks"]) == {"infores:shepherd-aragorn"} for r in results
    )
    assert "c-arax" in caplog.text


async def test_postprocess_ranker_fusion_can_be_switched_off(
    bt_annotator, rrf_defaults, monkeypatch
):
    monkeypatch.setenv("ARS_RRF_ENABLED", "false")
    data = load_corpus("response_aragorn.json")
    incoming = {"results": _ranking(data, "NCBIGene:5468", "CHEBI:6801")}
    await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER, True, incoming, []
    )
    results = data["message"]["results"]
    # the confidence order (Relay PR #891), untouched
    assert [_on_curie(r) for r in results] == ["CHEBI:6801", "NCBIGene:5468"]
    assert not any(k.startswith("rrf_") for r in results for k in r)


async def test_postprocess_ranker_fusion_failure_only_logged(
    bt_annotator, rrf_defaults, mocker
):
    mocker.patch.object(
        merge_worker.ranker_fusion,
        "apply_weighted_rrf",
        side_effect=RuntimeError("rrf boom"),
    )
    data = load_corpus("response_aragorn.json")
    incoming = {"results": _ranking(data, "NCBIGene:5468", "CHEBI:6801")}
    outcome = await merge_worker.postprocess_message(
        data, _merged_row(), "ara-shepherd-aragorn", LOGGER, True, incoming, []
    )
    assert (outcome["status"], outcome["code"]) == ("D", 200)
    assert outcome["result_count"] == 2


async def test_ranker_children_are_the_finished_ara_children(mocker):
    mocker.patch.object(
        merge_worker.ars_db,
        "get_children",
        new_callable=AsyncMock,
        return_value=[
            {
                "id": "a",
                "status": "D",
                "agent": "ara-shepherd-aragorn",
                "inforesid": "infores:shepherd-aragorn",
            },
            {
                "id": "m",
                "status": "D",
                "agent": "ars-ars-agent",
                "inforesid": "infores:ars",
            },
            {
                "id": "r",
                "status": "R",
                "agent": "ara-shepherd-arax",
                "inforesid": "infores:shepherd-arax",
            },
            {
                "id": "e",
                "status": "E",
                "agent": "ara-shepherd-bte",
                "inforesid": "infores:shepherd-bte",
            },
        ],
    )
    assert await merge_worker._ranker_children("p", LOGGER) == [
        {
            "id": "a",
            "agent": "ara-shepherd-aragorn",
            "inforesid": "infores:shepherd-aragorn",
            "result_count": None,
        }
    ]
    merge_worker.ars_db.get_children.side_effect = RuntimeError("pg down")
    assert await merge_worker._ranker_children("p", LOGGER) == []


@pytest.mark.parametrize(
    "mode,annotate", [("merge", True), ("premerge", False), ("off", False)]
)
async def test_merge_annotates_only_in_merge_mode(monkeypatch, mocker, mode, annotate):
    monkeypatch.setattr(merge_worker.settings, "ars_annotation_mode", mode)
    child = mocker.patch.object(
        merge_worker, "merge_and_postprocess_in_child", return_value={}
    )
    await merge_worker._run_merge_in_pool(None, "c", "n", "ara-x", None, {}, LOGGER)
    # (..., parameters, annotate, rankers)
    assert child.call_args.args[-2] is annotate


def test_merge_and_postprocess_in_child(sync_blobs, bt_annotator):
    """The production pool call end to end against fake redis: the fold is
    saved, then post-processed in place and saved again; the outcome, the
    stats, and the child's stage logs come back."""
    shepherd_db = sync_blobs
    child_pk = "11111111-1111-1111-1111-111111111111"
    new_pk = "33333333-3333-3333-3333-333333333333"
    response = load_corpus("response_aragorn.json")
    shepherd_db.save_message_sync(ars_db.premerged_key(child_pk), response)
    # premerge saves the child's ranking beside its premerged copy
    shepherd_db.save_message_sync(
        ars_db.ranking_key(child_pk),
        ranker_fusion.ranking_snapshot(response["message"]["results"]),
    )

    outcome = merge_worker.merge_and_postprocess_in_child(
        None,
        child_pk,
        new_pk,
        "ara-shepherd-aragorn",
        TS.isoformat(),
        None,
        {"log_level": "DEBUG", "timeout": 60},
    )

    assert outcome["status"] == "D"
    assert outcome["code"] == 200
    assert outcome["result_count"] == 2
    assert outcome["stats"]["results"] == 2
    assert any("annotating" in message for _, message in outcome["logs"])
    merged = shepherd_db.get_message_sync(new_pk)
    # the post-processed payload (annotations, ordering components, the
    # blocklist's log entries) is still a TRAPI 2.0 Response
    _assert_trapi2_response(merged, {"log_level": "DEBUG", "timeout": 60})
    for entry in merged["logs"]:
        assert entry["timestamp"].endswith("Z")
    assert all("ordering_components" in r for r in merged["message"]["results"])
    # the incoming child (Aragorn's own answer) ranked the results (RRF)
    assert [r["rrf_rank"] for r in merged["message"]["results"]] == [1, 2]
    nodes = merged["message"]["knowledge_graph"]["nodes"]
    assert any(
        a.get("attribute_type_id") == "biothings_annotations"
        for a in nodes["MONDO:0005148"]["attributes"]
    )


def test_merge_and_postprocess_in_child_final_save_failure_is_422(
    sync_blobs, bt_annotator, mocker
):
    shepherd_db = sync_blobs
    child_pk = "11111111-1111-1111-1111-111111111111"
    shepherd_db.save_message_sync(
        ars_db.premerged_key(child_pk), load_corpus("response_aragorn.json")
    )
    calls = {"n": 0}

    def _broken(pk, blob):
        calls["n"] += 1
        raise RuntimeError("redis full")

    mocker.patch.object(merge_worker, "save_blob_sync", side_effect=_broken)
    mocker.patch.object(merge_worker.time, "sleep")
    outcome = merge_worker.merge_and_postprocess_in_child(
        None, child_pk, str(uuid.uuid4()), "ara-shepherd-aragorn", None
    )
    assert outcome["status"] == "E"
    assert outcome["code"] == 422
    # the only save of the version (no bare-fold save before it), retried
    assert calls["n"] == merge_worker.FINAL_SAVE_ATTEMPTS


def test_merge_and_postprocess_in_child_retries_a_transient_save_failure(
    sync_blobs, bt_annotator, mocker
):
    shepherd_db = sync_blobs
    child_pk = "11111111-1111-1111-1111-111111111111"
    new_pk = str(uuid.uuid4())
    shepherd_db.save_message_sync(
        ars_db.premerged_key(child_pk), load_corpus("response_aragorn.json")
    )
    real_save = merge_worker.save_blob_sync
    calls = {"n": 0}

    def _flaky(pk, blob):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("redis blip")
        real_save(pk, blob)

    mocker.patch.object(merge_worker, "save_blob_sync", side_effect=_flaky)
    mocker.patch.object(merge_worker.time, "sleep")
    outcome = merge_worker.merge_and_postprocess_in_child(
        None, child_pk, new_pk, "ara-shepherd-aragorn", None
    )
    assert outcome["status"] == "D"
    assert calls["n"] == 2
    assert shepherd_db.get_message_sync(new_pk)["message"]["results"]


def test_fusion_reads_the_incoming_ranking_premerge_saved(sync_blobs, rrf_defaults):
    """The fold merges in place, which unions node bindings on the incoming
    results; the fusion ranks the incoming child by the ranking premerge
    saved before any fold, read only when no finished child supplies it."""
    shepherd_db = sync_blobs
    arax = load_corpus("response_arax.json")
    child_pk = "11111111-1111-1111-1111-111111111111"
    ranking = {
        "results": [
            {"node_bindings": r["node_bindings"]} for r in arax["message"]["results"]
        ]
    }
    shepherd_db.save_message_sync(ars_db.ranking_key(child_pk), ranking)
    data = load_corpus("response_arax.json")

    summary = merge_worker.apply_ranker_fusion(
        data, "ara-shepherd-arax", LOGGER, None, [], child_pk
    )

    assert summary["applied"]
    assert summary["ranker_sources"] == ["infores:shepherd-arax"]


def test_fusion_does_not_reload_an_incoming_child_already_finished(
    sync_blobs, rrf_defaults, mocker
):
    data = load_corpus("response_arax.json")
    loader = mocker.patch.object(
        merge_worker,
        "_load_ranker_results",
        return_value=data["message"]["results"],
    )
    merge_worker.apply_ranker_fusion(
        data,
        "ara-shepherd-arax",
        LOGGER,
        None,
        [{"id": "c-arax", "agent": "ara-shepherd-arax", "inforesid": None}],
        "c-arax",
    )
    loader.assert_called_once_with("c-arax")


def test_ranker_results_come_from_the_ranking_when_there_is_one(sync_blobs):
    shepherd_db = sync_blobs
    child_pk = "33333333-3333-3333-3333-333333333333"
    response = load_corpus("response_aragorn.json")
    shepherd_db.save_message_sync(child_pk, response)
    # no ranking yet: the whole response is read
    assert merge_worker._load_ranker_results(child_pk) == response["message"]["results"]
    ranking = {"results": [{"node_bindings": {"n0": {"ids": ["X:1"]}}}]}
    shepherd_db.save_message_sync(ars_db.ranking_key(child_pk), ranking)
    assert merge_worker._load_ranker_results(child_pk) == ranking["results"]


async def test_ranker_fusion_skips_children_without_results(
    bt_annotator, rrf_defaults, mocker
):
    data = load_corpus("response_aragorn.json")
    loader = mocker.patch.object(merge_worker, "_load_ranker_results")
    merge_worker.apply_ranker_fusion(
        data,
        "ara-shepherd-aragorn",
        LOGGER,
        None,
        [
            {
                "id": "c-aragorn",
                "agent": "ara-shepherd-aragorn",
                "inforesid": "infores:shepherd-aragorn",
                "result_count": 0,
            }
        ],
    )
    loader.assert_not_called()


# ---------------------------------------------------------------------------
# a drain's folds share one pool child, which keeps the version it saved
# ---------------------------------------------------------------------------


def _seed_child(shepherd_db, child_pk, name):
    response = load_corpus(name)
    shepherd_db.save_message_sync(ars_db.premerged_key(child_pk), response)
    shepherd_db.save_message_sync(
        ars_db.ranking_key(child_pk),
        ranker_fusion.ranking_snapshot(response["message"]["results"]),
    )


def _without_log_stamps(payload):
    for entry in payload.get("logs", []):
        entry.pop("timestamp", None)
    return payload


def _two_folds(shepherd_db, hold, drop_first=False):
    first_child, second_child = str(uuid.uuid4()), str(uuid.uuid4())
    first_pk, second_pk = str(uuid.uuid4()), str(uuid.uuid4())
    _seed_child(shepherd_db, first_child, "response_aragorn.json")
    _seed_child(shepherd_db, second_child, "response_arax.json")
    merge_worker.merge_and_postprocess_in_child(
        None, first_child, first_pk, "ara-shepherd-aragorn", None, hold=hold
    )
    if drop_first:
        # the next fold must not need to read it back
        shepherd_db._sync_data_db_client.delete(first_pk)
    outcome = merge_worker.merge_and_postprocess_in_child(
        first_pk, second_child, second_pk, "ara-shepherd-arax", None, hold=hold
    )
    return outcome, shepherd_db.get_message_sync(second_pk)


def test_a_held_version_is_folded_without_reading_it_back(sync_blobs, bt_annotator):
    try:
        held_outcome, held = _two_folds(sync_blobs, hold=True, drop_first=True)
        assert held_outcome["status"] == "D"
        # the second fold kept its own version for the drain's next one
        assert merge_worker._held_version[0] is not None
        merge_worker._release_held_version()
        assert merge_worker._held_version is None

        _, read_back = _two_folds(sync_blobs, hold=False)
        assert merge_worker._held_version is None
        assert _without_log_stamps(held) == _without_log_stamps(read_back)
    finally:
        merge_worker._release_held_version()


def test_a_held_version_of_another_pk_is_not_used(sync_blobs, bt_annotator, mocker):
    try:
        merge_worker._held_version = ("some-other-version", {"message": {}})
        child_pk, current_pk = str(uuid.uuid4()), str(uuid.uuid4())
        _seed_child(sync_blobs, child_pk, "response_arax.json")
        sync_blobs.save_message_sync(current_pk, load_corpus("response_aragorn.json"))
        read = mocker.spy(merge_worker, "get_message_sync")

        merge_worker.merge_and_postprocess_in_child(
            current_pk, child_pk, str(uuid.uuid4()), "ara-shepherd-arax", None
        )

        assert current_pk in [c.args[0] for c in read.call_args_list]
        # taken by the fold, and not replaced without ``hold``
        assert merge_worker._held_version is None
    finally:
        merge_worker._release_held_version()


def test_a_version_whose_save_failed_is_not_held(sync_blobs, bt_annotator, mocker):
    try:
        child_pk = str(uuid.uuid4())
        _seed_child(sync_blobs, child_pk, "response_aragorn.json")
        mocker.patch.object(
            merge_worker, "save_blob_sync", side_effect=RuntimeError("full")
        )
        mocker.patch.object(merge_worker.time, "sleep")
        outcome = merge_worker.merge_and_postprocess_in_child(
            None, child_pk, str(uuid.uuid4()), "ara-shepherd-aragorn", None, hold=True
        )
        assert outcome["code"] == 422
        assert merge_worker._held_version is None
    finally:
        merge_worker._release_held_version()


def test_the_pool_child_writes_the_durable_copy(
    sync_blobs, bt_annotator, tmp_path, monkeypatch
):
    from shepherd_utils.ars import payload_store

    monkeypatch.setattr(merge_worker.settings, "ars_payload_dir", str(tmp_path))
    monkeypatch.setattr(merge_worker.settings, "payload_s3_bucket", "")
    child_pk, new_pk = str(uuid.uuid4()), str(uuid.uuid4())
    _seed_child(sync_blobs, child_pk, "response_aragorn.json")

    outcome = merge_worker.merge_and_postprocess_in_child(
        None, child_pk, new_pk, "ara-shepherd-aragorn", None
    )

    stored = sync_blobs._sync_data_db_client.get(new_pk)
    assert payload_store.read(new_pk) == stored
    assert outcome["durable_size"] == len(stored)


def test_without_a_cold_store_the_pool_child_writes_no_durable_copy(
    sync_blobs, bt_annotator, monkeypatch
):
    monkeypatch.setattr(merge_worker.settings, "ars_payload_dir", "")
    monkeypatch.setattr(merge_worker.settings, "payload_s3_bucket", "")
    child_pk = str(uuid.uuid4())
    _seed_child(sync_blobs, child_pk, "response_aragorn.json")
    outcome = merge_worker.merge_and_postprocess_in_child(
        None, child_pk, str(uuid.uuid4()), "ara-shepherd-aragorn", None
    )
    assert outcome["durable_size"] is None


async def test_a_durable_copy_written_in_the_pool_is_only_recorded(
    env, redis_mock, mocker
):
    env["run_merge"].return_value = {**_outcome(), "durable_size": 1234}
    record = mocker.patch.object(
        ars_db, "record_durable_copy", new_callable=AsyncMock, return_value=True
    )
    await _ready(env, env["child_pk"])
    await merge_worker.ars_merge(_task(env), LOGGER)

    (merge_pk,) = env["merge_pks"]
    record.assert_awaited_once_with(merge_pk, 1234, LOGGER)
    env["persist_data_copy"].assert_not_awaited()


async def test_an_unrecorded_durable_copy_falls_back_to_the_copy(
    env, redis_mock, mocker
):
    env["run_merge"].return_value = {**_outcome(), "durable_size": 1234}
    mocker.patch.object(
        ars_db, "record_durable_copy", new_callable=AsyncMock, return_value=False
    )
    await _ready(env, env["child_pk"])
    await merge_worker.ars_merge(_task(env), LOGGER)
    env["persist_data_copy"].assert_awaited_once()


class _FakeSlot:
    def __init__(self, calls):
        self.calls = calls

    async def run(self, loop, fn, *args, timeout=None):
        self.calls.append((self, fn.__name__))
        return fn(*args) if fn is merge_worker._release_held_version else None


class _FakePool:
    def __init__(self):
        self.calls = []
        self.claims = 0

    @contextlib.asynccontextmanager
    async def slot(self):
        self.claims += 1
        yield _FakeSlot(self.calls)


async def test_a_drain_holds_one_slot_for_all_its_folds(env, redis_mock, monkeypatch):
    pool = _FakePool()
    monkeypatch.setattr(merge_worker, "_pool", pool)
    monkeypatch.setattr(merge_worker, "_loop", asyncio.get_running_loop())
    await _ready(env, env["child_pk"], env["child2_pk"])

    await merge_worker.ars_merge(_task(env), LOGGER)

    assert pool.claims == 1
    slots = {c.args[-1] for c in env["run_merge"].await_args_list}
    assert len(env["run_merge"].await_args_list) == 2
    assert len(slots) == 1 and None not in slots
    # the held version is let go once the drain is over
    assert [name for _, name in pool.calls] == ["_release_held_version"]


async def test_a_held_slot_runs_the_fold_with_hold(monkeypatch, mocker):
    calls = []
    slot = _FakeSlot(calls)

    async def _run(loop, fn, *args, timeout=None):
        calls.append(args)
        return {}

    slot.run = _run
    monkeypatch.setattr(merge_worker, "_loop", asyncio.get_running_loop())
    await merge_worker._run_merge_in_pool(
        None, "c", "n", "ara-x", None, {}, LOGGER, slot=slot
    )
    assert calls[0][-1] is True  # hold
