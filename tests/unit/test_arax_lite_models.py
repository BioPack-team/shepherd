"""ARAX's lighter object model (shepherd_utils/arax_lite_models.py) reads and
writes what the generated one does. It patches the classes for good, so it runs
in processes of its own."""

import json
import subprocess
import sys

import pytest

SCRIPT = """
import copy, json, sys
from shepherd_utils import arax_lite_models
from shepherd_utils.arax.openapi_server.models.message import Message
from shepherd_utils.arax.openapi_server.models.attribute import Attribute
from shepherd_utils.arax.openapi_server.models.edge import Edge

mode = sys.argv[1]
if mode != "generated":
    arax_lite_models.install(mode == "lazy")
message = json.load(sys.stdin)
out = {}
out["round trip"] = Message.from_dict(copy.deepcopy(message)).to_dict()

read = Message.from_dict(copy.deepcopy(message))
edges = read.knowledge_graph.edges
out["read"] = [
    [a.attribute_type_id, a.original_attribute_name, a.value, a.attribute_source]
    for e in edges.values() for a in e.attributes or []
]
out["isinstance"] = all(
    isinstance(a, Attribute) for e in edges.values() for a in e.attributes or []
)
for edge in edges.values():
    for attribute in edge.attributes or []:
        attribute.description = "seen"
        attribute.attribute_source = None
    edge.attributes = (edge.attributes or []) + [Attribute(attribute_type_id="x", value=1)]
out["copied"] = copy.deepcopy(read).to_dict()
out["changed"] = read.to_dict()
out["class schema"] = "openapi_types" in Edge().__dict__
for bad in ({"subject": None}, {"attributes": [{"value": None}]}):
    try:
        edge = Edge.from_dict(bad)
        edge.attributes
        edge.to_dict()
        out[str(bad)] = "fine"
    except ValueError as e:
        out[str(bad)] = str(e)
json.dump(out, sys.stdout, sort_keys=True)
"""

MESSAGE = {
    "query_graph": {
        "nodes": {
            "a": {"ids": ["X:1"], "categories": ["biolink:Drug"]},
            "b": {"categories": ["biolink:Gene"], "constraints": []},
        },
        "edges": {
            "e": {
                "subject": "a",
                "object": "b",
                "predicates": ["biolink:affects"],
                "constraints": {
                    "qualifiers": [{"biolink:object_direction_qualifier": "up"}],
                    "attributes": [
                        {
                            "id": "i",
                            "name": "n",
                            "operator": "==",
                            "value": 1,
                            "not": True,
                        }
                    ],
                },
            }
        },
    },
    "knowledge_graph": {
        "nodes": {
            "X:1": {"name": "one", "categories": ["biolink:Drug"], "attributes": []},
            "X:2": {
                "categories": ["biolink:Gene"],
                "attributes": [{"attribute_type_id": "t", "value": [1, "b"]}],
            },
        },
        "edges": {
            "k1": {
                "subject": "X:1",
                "object": "X:2",
                "predicate": "biolink:affects",
                "knowledge_level": "prediction",
                "agent_type": "text_mining_agent",
                "attributes": [
                    {
                        "attribute_type_id": "p",
                        "value": ["PMID:1", "PMID:2"],
                        "attribute_source": "s",
                    },
                    {
                        "attribute_type_id": "n",
                        "value": 0.5,
                        "original_attribute_name": "score",
                    },
                    {
                        "attribute_type_id": "d",
                        "value": {"a": [1]},
                        "description": None,
                    },
                    {
                        "attribute_type_id": "u",
                        "value": False,
                        "unknown": 1,
                        "value_type_id": 7,
                    },
                    {
                        "attribute_type_id": "m",
                        "value": "x",
                        "attributes": [
                            {"attribute_type_id": "in", "value": 3, "zzz": 1}
                        ],
                    },
                ],
                "qualifiers": [{"qualifier_type_id": "q", "qualifier_value": "v"}],
                "sources": [
                    {
                        "resource_id": "infores:a",
                        "resource_role": "primary_knowledge_source",
                        "upstream_resource_ids": [],
                    }
                ],
            },
            "k2": {
                "subject": "X:2",
                "object": "X:1",
                "predicate": "p",
                "sources": [],
            },
        },
    },
    "results": [
        {
            "node_bindings": {"a": {"ids": ["X:1"]}, "b": {"ids": ["X:2"]}},
            "analyses": [
                {
                    "resource_id": "r",
                    "score": 1,
                    "edge_bindings": {"e": {"ids": ["k1", "k2"]}},
                }
            ],
        }
    ],
    "auxiliary_graphs": {"g": {"edges": ["k2"]}},
}


def _run(mode: str) -> dict:
    done = subprocess.run(
        [sys.executable, "-c", SCRIPT, mode],
        input=json.dumps(MESSAGE),
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout[done.stdout.index("{") :])


@pytest.fixture(scope="module")
def generated():
    return _run("generated")


@pytest.mark.parametrize("mode", ["lite", "lazy"])
def test_the_lighter_models_behave_as_the_generated_ones(generated, mode):
    lighter = _run(mode)

    assert generated.pop("class schema", True) is True
    assert lighter.pop("class schema") is False
    for case in generated:
        assert lighter[case] == generated[case], case
