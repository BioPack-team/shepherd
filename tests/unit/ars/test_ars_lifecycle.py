"""Parity tests for parent-completion orchestration + notification building.

Upstream reference: NCATSTranslator/Relay @ 3e65975
  - signals.py message_post_save (completion transitions, empty-merge
    synthesis, unsubscribe timing)
  - models.py Message.notify_subscribers (status-override rules, stats)
  - tasks.py notify_subscribers_task (payload base, last_merged code forcing)
Behavior register rows: P-LC-1/2, P-NT-1..P-NT-5.
"""

import uuid
from unittest.mock import AsyncMock

import pytest

import shepherd_utils.ars.db as ars_db
from shepherd_utils.ars.notify import build_notification
from shepherd_utils.ars import lifecycle

# ---------------------------------------------------------------------------
# build_notification: Message.notify_subscribers override rules
# ---------------------------------------------------------------------------


def _parent(status="R", code=202, result_count=None):
    return {
        "id": uuid.uuid4(),
        "status": status,
        "code": code,
        "result_count": result_count,
    }


def test_notification_running_parent_keeps_custom_fields():
    """P-NT-1: while the parent is 'R', custom event fields survive."""
    fields = {"event_type": "merged_version_begun", "complete": False}
    out = build_notification(_parent("R"), fields, data=None)
    assert out == fields


def test_notification_done_parent_overrides_with_admin():
    """P-NT-2: a 'D' parent always notifies admin/complete."""
    out = build_notification(_parent("D", 200), {"event_type": "custom"}, data=None)
    assert out == {"event_type": "admin", "complete": True}


def test_notification_error_parent_overrides_with_ars_error():
    out = build_notification(_parent("E", 500), None, data=None)
    assert out == {
        "event_type": "ars_error",
        "message": "ARS has run into an Error",
        "complete": True,
    }


def test_notification_stats_attached_when_result_count_set():
    """P-NT-3: stats = {results, auxiliary_graphs} when result_count is set."""
    data = {"message": {"auxiliary_graphs": {"a": {}, "b": {}}}}
    out = build_notification(_parent("D", 200, result_count=7), None, data=data)
    assert out["stats"] == {"results": 7, "auxiliary_graphs": 2}


def test_notification_stats_aux_count_defaults_zero():
    out = build_notification(_parent("D", 200, result_count=7), None, data=None)
    assert out["stats"] == {"results": 7, "auxiliary_graphs": 0}


# ---------------------------------------------------------------------------
# check_parent_completion orchestration
# ---------------------------------------------------------------------------


def _child(status, agent, code=200, result_count=None):
    return {
        "id": uuid.uuid4(),
        "status": status,
        "agent_name": agent,
        "code": code,
        "result_count": result_count,
    }


@pytest.fixture
def orchestration(mocker):
    """Patch the lifecycle module's collaborators; return the mock bundle."""
    parent_pk = uuid.uuid4()
    parent = {
        "id": parent_pk,
        "status": "R",
        "code": 202,
        "result_count": None,
        "merged_version": "m1",
        "merged_versions_list": [["m1", "ara-aragorn"]],
        "params": {"query_type": "standard"},
    }
    mocks = {
        "parent_pk": parent_pk,
        "parent": parent,
        "get_message_row": mocker.patch.object(
            lifecycle.ars_db,
            "get_message_row",
            new_callable=AsyncMock,
            return_value=parent,
        ),
        "get_children": mocker.patch.object(
            lifecycle.ars_db,
            "get_children",
            new_callable=AsyncMock,
            return_value=[],
        ),
        "update_message": mocker.patch.object(
            lifecycle.ars_db,
            "update_message",
            new_callable=AsyncMock,
            side_effect=lambda pk, **kw: {**parent, **kw, "id": pk},
        ),
        "claim": mocker.patch.object(
            lifecycle.ars_db,
            "claim_terminal_transition",
            new_callable=AsyncMock,
            side_effect=lambda pk, status, code, **kw: {
                **parent,
                **kw,
                "id": pk,
                "status": status,
                "code": code,
            },
        ),
        "delete_message": mocker.patch.object(
            lifecycle.ars_db,
            "delete_message",
            new_callable=AsyncMock,
        ),
        "create_message": mocker.patch.object(
            lifecycle.ars_db,
            "create_message",
            new_callable=AsyncMock,
            return_value={"id": uuid.uuid4(), "status": "R", "code": 202},
        ),
        "save_message_data": mocker.patch.object(
            lifecycle.ars_db,
            "save_message_data",
            new_callable=AsyncMock,
        ),
        "load_message_data": mocker.patch.object(
            lifecycle.ars_db,
            "load_message_data",
            new_callable=AsyncMock,
            # the parent's data is the submitted TRAPI 2.0 query
            return_value={
                "message": {
                    "query_graph": {
                        "nodes": {"n0": {"ids": ["X:1"]}, "n1": {}},
                        "edges": {"e0": {"subject": "n0", "object": "n1"}},
                    },
                },
                "parameters": {"log_level": "DEBUG", "timeout": 300},
                "workflow": [{"id": "lookup"}],
                "submitter": "someone",
            },
        ),
        "persist_data_copy": mocker.patch.object(
            lifecycle.ars_db,
            "persist_data_copy",
            new_callable=AsyncMock,
        ),
        "clear_subscriptions": mocker.patch.object(
            lifecycle.ars_db,
            "clear_subscriptions",
            new_callable=AsyncMock,
        ),
        "notify": mocker.patch.object(
            lifecycle,
            "notify_subscribers",
            new_callable=AsyncMock,
        ),
    }
    return mocks


import logging

LOGGER = logging.getLogger(__name__)


async def test_completion_noop_while_child_running(orchestration):
    orchestration["get_children"].return_value = [
        _child("R", "ara-aragorn"),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    orchestration["claim"].assert_not_awaited()
    orchestration["update_message"].assert_not_awaited()
    orchestration["notify"].assert_not_awaited()


async def test_completion_noop_when_counts_mismatch(orchestration):
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    orchestration["claim"].assert_not_awaited()
    orchestration["update_message"].assert_not_awaited()


async def test_completion_already_done_parent_skips(orchestration):
    orchestration["parent"]["status"] = "D"
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    orchestration["get_children"].assert_not_awaited()


async def test_completion_nonempty(orchestration):
    """P-LC-1: last_merged_completed (parent still R), parent -> D/200,
    admin/complete, subscriptions cleared."""
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)

    # parent flipped to Done/200 through the atomic claim
    orchestration["claim"].assert_awaited_once()
    claim_call = orchestration["claim"].await_args
    assert claim_call.args[1:] == ("D", 200)

    # two notifications: last_merged_completed first (parent still 'R' so
    # custom fields survive), then the save-time admin notification
    notify_calls = orchestration["notify"].await_args_list
    assert len(notify_calls) == 2
    first_fields = notify_calls[0].args[1]
    assert first_fields["event_type"] == "last_merged_completed"
    assert first_fields["complete"] is True
    assert first_fields["merged_versions_list"] == [["m1", "ara-aragorn"]]
    # first notification is built against the pre-update (Running) parent
    assert notify_calls[0].args[0]["status"] == "R"
    # second is against the updated Done parent
    assert notify_calls[1].args[0]["status"] == "D"

    orchestration["clear_subscriptions"].assert_awaited_once()


async def test_last_merged_completed_carries_the_merged_versions_counts(
    orchestration,
):
    """Relay PR #904: last_merged_completed carries ``results_count`` and
    ``aux_graph_count``, read from the final merged version's payload (it
    carried ``results_stat`` before)."""
    merged = {
        "message": {
            "results": [{"node_bindings": {}}] * 3,
            "auxiliary_graphs": {"a1": {"edges": ["e1"]}, "a2": {"edges": ["e2"]}},
        }
    }
    orchestration["load_message_data"].side_effect = lambda pk, logger: (
        merged if str(pk) == "m1" else None
    )
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)

    first_fields = orchestration["notify"].await_args_list[0].args[1]
    assert first_fields["event_type"] == "last_merged_completed"
    assert first_fields["results_count"] == 3
    assert first_fields["aux_graph_count"] == 2
    assert "results_stat" not in first_fields


async def test_counts_the_merge_kept_spare_decoding_the_merged_version(
    orchestration, redis_mock
):
    counts = {"results_count": 4, "aux_graph_count": 1}
    await ars_db.save_merged_counts("m1", counts, LOGGER)
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    first_fields = orchestration["notify"].await_args_list[0].args[1]
    assert {k: first_fields[k] for k in counts} == counts
    loaded = [str(c.args[0]) for c in orchestration["load_message_data"].mock_calls]
    assert "m1" not in loaded


async def test_last_merged_completed_counts_absent_components_as_zero(
    orchestration,
):
    """A merged version without results or auxiliary graphs counts 0 for
    each, as upstream's isinstance checks do."""
    orchestration["load_message_data"].side_effect = lambda pk, logger: (
        {"message": {"knowledge_graph": {"nodes": {}}}} if str(pk) == "m1" else None
    )
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    first_fields = orchestration["notify"].await_args_list[0].args[1]
    assert first_fields["results_count"] == 0
    assert first_fields["aux_graph_count"] == 0


async def test_last_merged_completed_without_a_readable_merged_version(
    orchestration,
):
    """The merged version's payload can't be read: both counts are None
    (JSON null), where upstream would have raised."""
    orchestration["load_message_data"].side_effect = lambda pk, logger: None
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    first_fields = orchestration["notify"].await_args_list[0].args[1]
    assert first_fields["results_count"] is None
    assert first_fields["aux_graph_count"] is None


async def test_completion_without_a_merged_version_synthesizes_the_empty_merge(
    orchestration,
):
    """Relay PR #920: counts that balance with no merged version recorded on
    the parent still complete it with the empty merged message."""
    orchestration["parent"]["merged_version"] = None
    orchestration["parent"]["merged_versions_list"] = None
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    orchestration["create_message"].assert_awaited_once()
    claim_call = orchestration["claim"].await_args
    empty_pk = str(orchestration["create_message"].return_value["id"])
    assert claim_call.kwargs["merged_version"] == empty_pk
    assert claim_call.kwargs["merged_versions_list"] == [[empty_pk, "ars"]]


async def test_completion_rereads_the_merged_version_after_the_children(
    orchestration,
):
    """A merge that sets merged_version between the parent's first read and
    the children's read is a real merge, not an empty completion."""
    first = dict(orchestration["parent"], merged_version=None)
    later = dict(orchestration["parent"], merged_version="m1")
    reads = iter([first, later])
    orchestration["get_message_row"].side_effect = lambda pk: next(reads)
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    orchestration["create_message"].assert_not_awaited()
    fields = orchestration["notify"].await_args_list[0].args[1]
    assert fields["event_type"] == "last_merged_completed"


async def test_completion_empty_synthesizes_merged_message(orchestration):
    """P-LC-2: zero counts -> an empty merged message is created from the
    parent's data with results/kg/aux emptied; parent D/200; NO unsubscribe
    (upstream's empty branch doesn't clear subscriptions)."""
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=0),
        _child("E", "ara-arax", code=598),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)

    # empty merged message created under the ars agent
    orchestration["create_message"].assert_awaited_once()
    create_kwargs = orchestration["create_message"].await_args.kwargs
    assert create_kwargs.get("agent") == "ars-ars-agent"

    # its payload is a TRAPI 2.0 Response built from the parent's query:
    # the query graph, an empty knowledge graph and results, no
    # auxiliary_graphs (minProperties 1), the version stamps, the query's
    # parameters echoed -- and none of the query-only top-level members
    from translator_tom import Response

    from shepherd_utils.trapi import BIOLINK_VERSION, SCHEMA_VERSION

    saved_pk, saved_payload = orchestration["save_message_data"].await_args.args[:2]
    query = orchestration["load_message_data"].return_value
    assert saved_payload["message"]["results"] == []
    assert "auxiliary_graphs" not in saved_payload["message"]
    assert saved_payload["message"]["knowledge_graph"] == {"nodes": {}, "edges": {}}
    assert saved_payload["message"]["query_graph"] == query["message"]["query_graph"]
    assert saved_payload["parameters"] == {"log_level": "DEBUG", "timeout": 300}
    assert saved_payload["schema_version"] == SCHEMA_VERSION
    assert saved_payload["biolink_version"] == BIOLINK_VERSION
    assert "workflow" not in saved_payload
    assert "submitter" not in saved_payload
    Response.from_dict(saved_payload)

    # the parent goes Done and gains its merged_version in ONE claim, so no
    # reader can catch it 'D' with nothing merged
    orchestration["claim"].assert_awaited_once()
    claim_call = orchestration["claim"].await_args
    assert claim_call.args[1:] == ("D", 200)
    assert claim_call.kwargs.get("merged_version") is not None
    mvl = claim_call.kwargs.get("merged_versions_list")
    assert mvl is not None and mvl[0][1] == "ars"

    # only the save-time admin notification; no unsubscribe in the empty path
    assert len(orchestration["notify"].await_args_list) == 1
    orchestration["clear_subscriptions"].assert_not_awaited()


async def test_completion_lost_claim_does_not_renotify(orchestration):
    """Two callers can evaluate the same complete decision at once; only the
    one that wins the conditional UPDATE emits the completion events."""
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
        _child("D", "ars-ars-agent", result_count=5),
    ]
    orchestration["claim"].side_effect = None
    orchestration["claim"].return_value = None
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    orchestration["claim"].assert_awaited_once()
    orchestration["notify"].assert_not_awaited()
    orchestration["clear_subscriptions"].assert_not_awaited()


async def test_completion_lost_claim_discards_empty_merge(orchestration):
    """The empty branch builds its merged message before claiming, so a
    caller that loses the claim has to drop what it just built."""
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=0),
        _child("E", "ara-arax", code=598),
    ]
    orchestration["claim"].side_effect = None
    orchestration["claim"].return_value = None
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    empty_pk = orchestration["create_message"].await_args.kwargs.get("ref")
    assert empty_pk is not None
    orchestration["delete_message"].assert_awaited_once()
    orchestration["notify"].assert_not_awaited()


async def test_parent_error_unsubscribes(orchestration):
    """The elif branch: an 'E' parent with non-parity children clears subs."""
    orchestration["parent"]["status"] = "E"
    orchestration["get_children"].return_value = [
        _child("D", "ara-aragorn", result_count=5),
    ]
    await lifecycle.check_parent_completion(orchestration["parent_pk"], LOGGER)
    orchestration["clear_subscriptions"].assert_awaited_once()
    orchestration["claim"].assert_not_awaited()
    orchestration["update_message"].assert_not_awaited()


# ---------------------------------------------------------------------------
# replay_completion: late subscribers to a finished (cached) query
# ---------------------------------------------------------------------------

import json as _json  # noqa: E402
from shepherd_utils.ars import notify as notify_mod  # noqa: E402


@pytest.fixture
def replay_env(mocker):
    tasks = []

    async def fake_add_task(stream, payload, logger, **kw):
        tasks.append((stream, payload))

    mocker.patch.object(notify_mod, "add_task", fake_add_task)
    mocker.patch.object(
        notify_mod.ars_db,
        "load_otel_carrier",
        new_callable=AsyncMock,
        return_value="{}",
    )
    mocker.patch.object(
        notify_mod.ars_db,
        "get_subscribed_clients",
        new_callable=AsyncMock,
        return_value=[{"id": 3}, {"id": 4}],
    )
    return tasks


def _done_parent(merged_versions_list, result_count=5):
    return {
        "id": uuid.uuid4(),
        "ref": None,
        "status": "D",
        "code": 200,
        "result_count": result_count,
        "merged_versions_list": merged_versions_list,
    }


async def test_replay_done_parent_emits_last_merged_then_admin(replay_env):
    mvl = [["m1", "ara-aragorn"], ["m2", "ara-arax"]]
    parent = _done_parent(mvl)
    await notify_mod.replay_completion(parent, 7, LOGGER)
    assert [t[0] for t in replay_env] == ["ars.notify", "ars.notify"]
    first, second = (_json.loads(t[1]["fields"]) for t in replay_env)
    assert first["event_type"] == "last_merged_completed"
    assert first["complete"] is True
    assert first["merged_versions_list"] == mvl
    assert first["stats"]["results"] == 5
    assert second == {
        "event_type": "admin",
        "complete": True,
        "stats": {"results": 5, "auxiliary_graphs": 0},
    }
    assert all(_json.loads(t[1]["client_pks"]) == ["7"] for t in replay_env)
    assert all(t[1]["message_pk"] == str(parent["id"]) for t in replay_env)


async def test_replay_carries_the_merged_versions_counts(replay_env, mocker):
    """The replayed last_merged_completed carries ``results_count`` and
    ``aux_graph_count`` as the live one does (Relay PR #904)."""
    mocker.patch.object(
        notify_mod.ars_db,
        "load_message_data",
        new_callable=AsyncMock,
        return_value={"message": {"results": [{}, {}], "auxiliary_graphs": {"a": {}}}},
    )
    parent = _done_parent([["m1", "ara-aragorn"], ["m2", "ara-arax"]])
    parent["merged_version"] = "m2"
    await notify_mod.replay_completion(parent, 7, LOGGER)
    first = _json.loads(replay_env[0][1]["fields"])
    assert first["event_type"] == "last_merged_completed"
    assert first["results_count"] == 2
    assert first["aux_graph_count"] == 1
    assert notify_mod.ars_db.load_message_data.await_args.args[0] == "m2"


async def test_replay_empty_completion_emits_only_admin(replay_env):
    """The empty-completion branch records [[pk, "ars"]] and upstream never
    emitted last_merged_completed for it."""
    parent = _done_parent([["m0", "ars"]], result_count=None)
    await notify_mod.replay_completion(parent, 7, LOGGER)
    assert len(replay_env) == 1
    assert _json.loads(replay_env[0][1]["fields"]) == {
        "event_type": "admin",
        "complete": True,
    }


async def test_replay_error_parent_emits_ars_error(replay_env):
    parent = dict(_done_parent([["m1", "ara-aragorn"]]), status="E", code=500)
    await notify_mod.replay_completion(parent, 7, LOGGER)
    assert len(replay_env) == 1
    fields = _json.loads(replay_env[0][1]["fields"])
    assert fields["event_type"] == "ars_error"
    assert replay_env[0][1]["code"] == "500"


async def test_replay_child_message_emits_save_time_event_only(replay_env):
    child = dict(_done_parent([["m1", "ara-aragorn"]]), ref=uuid.uuid4())
    await notify_mod.replay_completion(child, 7, LOGGER)
    assert len(replay_env) == 1
    assert _json.loads(replay_env[0][1]["fields"])["event_type"] == "admin"


async def test_live_notify_resolves_recipients_at_emit_time(replay_env):
    """The completion path clears subscriptions right after emitting, so the
    recipients must be captured now, not when the worker runs."""
    await notify_mod.notify_subscribers(_done_parent([]), None, LOGGER)
    assert _json.loads(replay_env[0][1]["client_pks"]) == ["3", "4"]


async def test_live_notify_without_resolvable_subscribers_still_enqueues(
    replay_env, mocker
):
    mocker.patch.object(
        notify_mod.ars_db,
        "get_subscribed_clients",
        new_callable=AsyncMock,
        side_effect=RuntimeError("pg down"),
    )
    await notify_mod.notify_subscribers(_done_parent([]), None, LOGGER)
    assert len(replay_env) == 1
    assert "client_pks" not in replay_env[0][1]  # worker falls back to the list


async def test_live_notify_with_no_subscribers_enqueues_nothing(replay_env, mocker):
    """Nobody to deliver to: no task, and no trace-context read for it."""
    mocker.patch.object(
        notify_mod.ars_db,
        "get_subscribed_clients",
        new_callable=AsyncMock,
        return_value=[],
    )
    otel = mocker.patch.object(
        notify_mod.ars_db, "load_otel_carrier", new_callable=AsyncMock
    )
    await notify_mod.notify_subscribers(
        dict(_done_parent([]), status="R"),
        {"event_type": "merged_version_begun"},
        LOGGER,
    )
    assert replay_env == []
    otel.assert_not_awaited()


@pytest.mark.parametrize(
    "query",
    [None, {}, {"message": {}}, {"message": {"query_graph": {}}}, "garbage"],
)
def test_empty_merged_response_is_valid_trapi2_for_any_parent_data(query):
    """No query graph to echo, no parameters: still a valid 2.0 Response."""
    from translator_tom import Response

    out = lifecycle.empty_merged_response(query)
    assert out["message"] == {
        "knowledge_graph": {"nodes": {}, "edges": {}},
        "results": [],
    }
    assert "parameters" not in out
    Response.from_dict(out)


def test_empty_merged_response_does_not_alias_the_query():
    query = {
        "message": {
            "query_graph": {
                "nodes": {"n0": {"ids": ["X:1"]}},
                "paths": {"p": {"subject": "n0", "object": "n0"}},
            }
        }
    }
    out = lifecycle.empty_merged_response(query)
    out["message"]["query_graph"]["nodes"]["n0"]["ids"].append("X:2")
    assert query["message"]["query_graph"]["nodes"]["n0"]["ids"] == ["X:1"]
