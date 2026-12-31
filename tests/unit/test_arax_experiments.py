"""The ARAX_EXPERIMENTS switches (docs/ARAX_EXPERIMENTS.md) don't change an
answer."""

import copy
import functools
import json
import re

import httpx
import numpy as np
import pytest
import xcrg
from xcrg import ngd, pmid

from shepherd_utils import arax_raw_message, arax_xcrg_compact
from shepherd_utils.arax.ARAX_messenger import ARAXMessenger
from shepherd_utils.db import decompress_frame
from tests.unit import test_arax_xcrg_patches as package_case
from tests.unit.test_arax_xcrg_patches import (  # noqa: F401 (fixtures)
    databases,
    installed,
)
from workers.arax_lookup import worker


def _masked(answer: dict) -> str:
    """The answer with the time its NGD edges were made left out."""
    return re.sub(r"\d{4}-\d\d-\d\dT[\d:.]+(\+00:00)?", "T", json.dumps(answer))


@pytest.fixture
def compact(mocker, databases):  # noqa: F811
    """Run the compact xCRG against test_arax_xcrg_patches' mock Retriever."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json=package_case._answer(json.loads(request.read()))
        )

    mocker.patch.object(
        arax_xcrg_compact.httpx,
        "AsyncClient",
        functools.partial(httpx.AsyncClient, transport=httpx.MockTransport(handler)),
    )

    def run(concurrency="package"):
        ngd._NGD_NEIGHBOR_CACHE.clear()
        pmid._PMID_CACHE.clear()
        return arax_xcrg_compact.run_query(
            package_case._query(),
            package_case._config(databases),
            xcrg.Stub_Reporter(),
            concurrency,
        )

    return run


@pytest.mark.parametrize("concurrency", ["package", "all"])
def test_the_compact_answer_is_the_packages(
    mocker, databases, compact, concurrency
):  # noqa: F811
    expected = package_case._run(mocker, databases)
    assert len(expected["message"]["results"]) > 10

    answer = json.loads(_masked(compact(concurrency)))

    assert answer["message"]["results"] == expected["message"]["results"]
    assert answer == expected


def test_a_raw_message_serializes_as_an_arax_one_does(compact):
    message = compact()["message"]
    converted = ARAXMessenger().from_dict(copy.deepcopy(message)).to_dict()

    assert arax_raw_message.message_from(message).to_dict() == converted


def _decoded(encoded):
    return json.loads(decompress_frame(encoded[0]))


def test_fast_save_stores_what_the_json_round_trip_does(compact):
    response = {
        "status": "Success",
        "logs": [{"message": "hi", "code": None}],
        "message": {**compact()["message"], "score": np.float64(0.5)},
    }
    slow = json.loads(json.dumps(response, allow_nan=False))
    slow_logs = worker.arax_log_entries(slow)
    slow = worker.prepare_stored_response(
        worker.add_shepherd_arax_to_edge_sources(slow)
    )

    encoded = worker.encode_fast(response, 200)

    assert _decoded(encoded) == slow
    assert encoded[2] == slow_logs == [{"message": "hi"}]


@pytest.mark.parametrize("value", [float("nan"), np.float64("inf"), object()])
def test_fast_save_leaves_what_json_rejects_to_the_round_trip(value):
    response = {"status": "Success", "logs": [{"message": "hi"}], "x": [value]}

    assert worker.encode_fast(response, 200) is None
    assert response["logs"] == [{"message": "hi"}]


def test_fast_save_keeps_the_text_null():
    encoded = worker.encode_fast(
        {"status": "ok", "message": {"n": "a null: null"}}, 500
    )

    assert _decoded(encoded)["message"] == {"n": "a null: null"}


@pytest.mark.parametrize("plan_value", [None, 1.5])
@pytest.mark.parametrize("elsewhere", ["fine", None, float("nan")])
def test_fast_save_allows_nulls_only_in_arax_s_query_plan(plan_value, elsewhere):
    options = {"query_plan": {"e": {"query": plan_value, "steps": [None, "a:null"]}}}
    response = {"message": {"x": elsewhere}, "query_options": options, "logs": []}

    encoded = worker.encode_fast(copy.deepcopy(response), 200)

    if elsewhere == "fine":
        stored = json.loads(decompress_frame(encoded[0]))
        assert stored["query_options"] == options
    elif elsewhere is None:  # pruned before it is stored, as it always was
        assert (
            encoded is None
            or "x" not in json.loads(decompress_frame(encoded[0]))["message"]
        )
    else:
        assert encoded is None


def test_fast_save_leaves_nan_in_the_query_plan_to_the_round_trip():
    response = {"message": {}, "query_options": {"plan": float("nan")}, "logs": []}
    assert worker.encode_fast(response, 200) is None
