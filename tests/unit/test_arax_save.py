"""ARAX's response is serialized once (worker.serialize_once), and is stored as
the json round trip it replaces stored it."""

import copy
import json

import numpy as np
import orjson
import pytest

from shepherd_utils.trapi import prepare_stored_response
from workers.arax import worker


def _response() -> dict:
    edge = {
        "subject": "X:1",
        "predicate": "biolink:affects",
        "object": "X:2",
        "sources": [
            {"resource_id": "infores:a", "resource_role": "primary_knowledge_source"}
        ],
        "attributes": [{"attribute_type_id": "x", "value": np.float64(0.25)}],
        "qualifiers": None,
    }
    return {
        "status": "Success",
        "description": None,
        "logs": [{"message": "hi", "code": None}],
        "message": {
            "knowledge_graph": {"nodes": {"X:1": {}, "X:2": {}}, "edges": {"e": edge}},
            "results": [{"analyses": [{"score": np.float64(0.5)}]}],
        },
    }


def test_the_stored_response_is_the_json_round_trip_s():
    slow = json.loads(json.dumps(_response(), allow_nan=False))
    slow_logs = worker.arax_log_entries(slow)
    slow = prepare_stored_response(worker.add_shepherd_arax_to_edge_sources(slow))

    data, logs = worker.serialize_once(_response(), 200)

    assert json.loads(data) == slow
    assert logs == slow_logs == [{"message": "hi"}]


@pytest.mark.parametrize("value", [0.5, float("nan")])
def test_the_worker_saves_it_either_way(mocker, value):
    stored = {}
    mocker.patch(
        "shepherd_utils.db._set_unless_sealed_sync",
        lambda key, blob: stored.update({key: blob}),
    )
    response = {**_response(), "total_results_count": value}
    summary = worker._save_arax_response({"message": {}}, "id", response, 200)

    from shepherd_utils.db import decode_message

    saved = decode_message(stored["id"])
    if value == 0.5:
        assert (summary["n_results"], summary["n_kg_edges"]) == (1, 1)
        assert summary["response_bytes"] == len(orjson.dumps(saved))
        assert saved["message"]["results"]
    else:  # ARAX fails a response with NaN
        assert summary["http_status"] == 500 and "NaN" not in str(saved["message"])


@pytest.mark.parametrize("value", [float("nan"), np.float64("inf"), object()])
def test_leaves_what_json_rejects_to_the_round_trip(value):
    response = {"status": "Success", "logs": [{"message": "hi"}], "x": [value]}

    assert worker.serialize_once(response, 200) is None
    assert response["logs"] == [{"message": "hi"}]


def test_keeps_the_text_null():
    encoded = worker.serialize_once(
        {"status": "ok", "message": {"n": "a null: null"}}, 500
    )

    assert json.loads(encoded[0])["message"] == {"n": "a null: null"}


@pytest.mark.parametrize("plan_value", [None, 1.5])
@pytest.mark.parametrize("elsewhere", ["fine", None, float("nan")])
def test_allows_nulls_only_in_arax_s_query_plan(plan_value, elsewhere):
    options = {"query_plan": {"e": {"query": plan_value, "steps": [None, "a:null"]}}}
    response = {"message": {"x": elsewhere}, "query_options": options, "logs": []}

    encoded = worker.serialize_once(copy.deepcopy(response), 200)

    if elsewhere == "fine":
        stored = json.loads(encoded[0])
        assert stored["query_options"] == options
    elif elsewhere is None:  # pruned before it is stored, as it always was
        assert encoded is None or "x" not in json.loads(encoded[0])["message"]
    else:
        assert encoded is None


def test_leaves_nan_in_the_query_plan_to_the_round_trip():
    response = {"message": {}, "query_options": {"plan": float("nan")}, "logs": []}
    assert worker.serialize_once(response, 200) is None
