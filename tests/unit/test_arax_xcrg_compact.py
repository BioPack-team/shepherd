"""xCRG on plain dicts (shepherd_utils/arax_xcrg_compact.py) gives the
package's answer, and ARAX passes it on as it is."""

import copy
import functools
import json
import re

import httpx
import pytest
import xcrg
from xcrg import ngd, pmid

from shepherd_utils import arax_raw_message, arax_xcrg_compact
from shepherd_utils.arax.ARAX_messenger import ARAXMessenger
from tests.unit import test_arax_xcrg_patches as package_case
from tests.unit.test_arax_xcrg_patches import (  # noqa: F401 (fixtures)
    databases,
    installed,
)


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

    def run():
        ngd._NGD_NEIGHBOR_CACHE.clear()
        pmid._PMID_CACHE.clear()
        return arax_xcrg_compact.run_query(
            package_case._query(),
            package_case._config(databases),
            xcrg.Stub_Reporter(),
        )

    return run


def test_the_compact_answer_is_the_packages(mocker, databases, compact):  # noqa: F811
    expected = package_case._run(mocker, databases)
    assert len(expected["message"]["results"]) > 10

    answer = json.loads(_masked(compact()))

    assert answer["message"]["results"] == expected["message"]["results"]
    assert answer == expected


def test_a_raw_message_serializes_as_an_arax_one_does(compact):
    message = compact()["message"]
    converted = ARAXMessenger().from_dict(copy.deepcopy(message)).to_dict()

    assert arax_raw_message.message_from(message).to_dict() == converted


@pytest.mark.parametrize(
    "after, last",
    [
        ([], True),
        (["return(response=true, store=false)"], True),
        (["overlay(action=compute_ngd)", "return(response=true, store=false)"], False),
    ],
)
def test_the_plan_says_when_xcrg_is_its_last_step(mocker, after, last):
    from shepherd_utils.arax import ARAX_query

    seen = []

    def apply(self, response, parameters):
        seen.append(self.is_last_step)
        return response

    mocker.patch.object(ARAX_query.ARAXConnect, "apply", apply)
    ARAX_query.ARAXQuery().query(
        {
            "message": package_case._query()["message"],
            "operations": {"actions": ["connect(action=xcrg)", *after]},
        },
        mode="ARAXi",
    )
    assert seen == [last]
