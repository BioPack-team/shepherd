C = "biolink:ChemicalEntity"
D = "biolink:Disease"
G = "biolink:Gene"
P = "biolink:PhenotypicFeature"
T = "biolink:treats"


def trapi(nodes, edges, **kw):
    return {"message": {"query_graph": {"nodes": nodes, "edges": edges}}, **kw}


def one_hop(d):
    return trapi(
        {"n0": {"ids": [d]}, "n1": {"categories": [C]}},
        {
            "e0": {
                "subject": "n1",
                "object": "n0",
                "predicates": ["biolink:treats_or_applied_or_studied_to_treat"],
            }
        },
    )


def two_hop(d):
    return trapi(
        {"n0": {"ids": [d]}, "n1": {"categories": [G]}, "n2": {"categories": [C]}},
        {
            "e0": {"subject": "n1", "object": "n0"},
            "e1": {"subject": "n2", "object": "n1"},
        },
    )


def inferred(d):
    return trapi(
        {"n0": {"ids": [d]}, "n1": {"categories": [C]}},
        {
            "e0": {
                "subject": "n1",
                "object": "n0",
                "predicates": [T],
                "knowledge_type": "inferred",
            }
        },
    )


CASES = {
    "one_hop_small": one_hop("MONDO:50"),
    "one_hop_medium": one_hop("MONDO:5"),
    "one_hop_large": one_hop("MONDO:1"),
    "one_hop_all": trapi(
        {"n0": {"ids": ["MONDO:2"]}, "n1": {}},
        {"e0": {"subject": "n0", "object": "n1"}},
    ),
    "two_hop_small": two_hop("MONDO:50"),
    "two_hop_medium": two_hop("MONDO:5"),
    "two_hop_ends": trapi(
        {
            "n0": {"ids": ["MONDO:3"]},
            "n1": {"categories": [G]},
            "n2": {"ids": ["CHEBI:2"]},
        },
        {
            "e0": {"subject": "n1", "object": "n0"},
            "e1": {"subject": "n2", "object": "n1"},
        },
    ),
    "inferred_treats": inferred("MONDO:5"),
    "inferred_treats_hub": inferred("MONDO:1"),
}
