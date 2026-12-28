"""Shepherd's changes to ARAX's Filter_KG/remove_nodes.py. Upstream's own tests
are in upstream_suite/test_ARAX_filter_kg.py."""

from shepherd_utils.arax.ARAX_messenger import ARAXMessenger
from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.Filter_KG.remove_nodes import RemoveNodes


def _node(curie, name):
    return {
        "name": name,
        "categories": ["biolink:NamedThing"],
        "attributes": [
            {"attribute_type_id": "biolink:equivalent_identifiers", "value": [curie]}
        ],
    }


def _treats(drug):
    return {
        "subject": drug,
        "object": "MONDO:0011122",
        "predicate": "biolink:treats",
        "knowledge_level": "not_provided",
        "agent_type": "not_provided",
        "sources": [
            {
                "resource_id": "infores:arax",
                "resource_role": "primary_knowledge_source",
            }
        ],
    }


def test_a_general_concept_the_user_asked_about_stays():
    """MONDO:0011122 (obesity disorder) and CHEBI:23888 (drug) are both in
    general_concepts.json. Only the one the user did not ask about is removed."""
    message = ARAXMessenger().from_dict(
        {
            "query_graph": {
                "nodes": {
                    "disease": {"ids": ["MONDO:0011122"]},
                    "drug": {"categories": ["biolink:ChemicalEntity"]},
                },
                "edges": {"e": {"subject": "drug", "object": "disease"}},
            },
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0011122": _node("MONDO:0011122", "obesity disorder"),
                    "CHEBI:6801": _node("CHEBI:6801", "metformin"),
                    "CHEBI:23888": _node("CHEBI:23888", "drug"),
                },
                "edges": {
                    "specific": _treats("CHEBI:6801"),
                    "general": _treats("CHEBI:23888"),
                },
            },
        }
    )

    response = RemoveNodes(ARAXResponse(), message, {}).remove_general_concept_nodes()

    assert response.status == "OK", response.show()
    assert set(message.knowledge_graph.nodes) == {"MONDO:0011122", "CHEBI:6801"}
    assert set(message.knowledge_graph.edges) == {"specific"}
