"""Build the ARS parity corpus fixtures.

Deterministically writes the TRAPI-shaped inputs the upstream ARS functions
and the Shepherd ports are run against, in two versions:

  - tests/fixtures/ars_corpus/trapi15/ -- TRAPI 1.5, as authored below.
    Relay ran on this until it moved to TRAPI 2.0 (PR #922); the frozen
    goldens_trapi15.json is its record, and the ranker-fusion cases are
    still run in this form (``ranker_fusion_trapi15``).
  - tests/fixtures/ars_corpus/ -- the TRAPI 2.0 translation of the same
    files (scripts/ars_parity/trapi2.py: TOM's 1.6 -> 2.0 transforms plus a
    few hand rules). Both Relay (generate_goldens.py) and the Shepherd ports
    (tests/unit/ars/test_golden_parity.py) run on these.

The 2.0 files are always derived, never edited by hand. Edit here, re-run
(in the Shepherd venv -- the translation needs translator_tom), then
regenerate the goldens (generate_goldens.py, in the Relay venv).

Usage: python scripts/ars_parity/build_corpus.py
"""

import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import trapi2  # noqa: E402

OUT = pathlib.Path(__file__).resolve().parents[2] / "tests/fixtures/ars_corpus"
OUT_TRAPI15 = OUT / "trapi15"


def edge(
    subject, obj, predicate="biolink:affects", sources=None, attributes=None, **extra
):
    """A TRAPI-1.5-valid KG edge: reasoner-pydantic 5.1.1 requires both
    ``attributes`` and ``sources`` on every knowledge-graph edge, so the
    defaults keep corpus responses upstream-valid. (The 2.0 translation
    drops an empty ``attributes`` and adds the required ``knowledge_level``
    / ``agent_type``, ``not_provided`` unless an attribute says otherwise.)"""
    e = {"subject": subject, "object": obj, "predicate": predicate}
    e["sources"] = sources if sources is not None else [primary("infores:test-kp")]
    e["attributes"] = attributes if attributes is not None else []
    e.update(extra)
    return e


def primary(resource_id):
    return {
        "resource_id": resource_id,
        "resource_role": "primary_knowledge_source",
        "upstream_resource_ids": [],
    }


def aggregator(resource_id, upstream=None):
    return {
        "resource_id": resource_id,
        "resource_role": "aggregator_knowledge_source",
        "upstream_resource_ids": upstream or [],
    }


QUERY_GRAPH = {
    "nodes": {
        "sn": {"ids": ["MONDO:0005148"], "categories": ["biolink:Disease"]},
        "on": {"categories": ["biolink:ChemicalEntity"]},
    },
    "edges": {
        "t_edge": {
            "subject": "on",
            "object": "sn",
            "predicates": ["biolink:treats"],
            "knowledge_type": "inferred",
        }
    },
}


def response_aragorn():
    """A well-formed creative-ish ARA response with aux graphs and scores."""
    return {
        "message": {
            "query_graph": QUERY_GRAPH,
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0005148": {
                        "name": "type 2 diabetes",
                        "categories": ["biolink:Disease"],
                        "attributes": [],
                    },
                    "CHEBI:6801": {
                        "name": "metformin",
                        "categories": ["biolink:ChemicalEntity"],
                        "attributes": [
                            {
                                "attribute_type_id": "biolink:xref",
                                "value": ["DRUGBANK:DB00331"],
                            }
                        ],
                    },
                    "NCBIGene:5468": {
                        "name": "PPARG",
                        "categories": ["biolink:Gene"],
                        "attributes": [],
                    },
                },
                "edges": {
                    "e1": edge(
                        "CHEBI:6801",
                        "MONDO:0005148",
                        "biolink:treats",
                        sources=[
                            primary("infores:ctd"),
                            aggregator("infores:aragorn", ["infores:ctd"]),
                        ],
                        attributes=[
                            {
                                "attribute_type_id": "biolink:publications",
                                "value": ["PMID:1", "PMID:2"],
                            }
                        ],
                    ),
                    "e2": edge(
                        "CHEBI:6801",
                        "NCBIGene:5468",
                        "biolink:affects",
                        sources=[primary("infores:aragorn")],
                        attributes=[
                            {
                                "attribute_type_id": "biolink:support_graphs",
                                "value": ["aux1"],
                            }
                        ],
                    ),
                    "e3": edge(
                        "NCBIGene:5468",
                        "MONDO:0005148",
                        "biolink:gene_associated_with_condition",
                        sources=[primary("infores:ctd")],
                    ),
                },
            },
            "auxiliary_graphs": {
                "aux1": {"edges": ["e1", "e3"], "attributes": []},
            },
            "results": [
                {
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "CHEBI:6801", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:aragorn",
                            "edge_bindings": {
                                "t_edge": [{"id": "e1", "attributes": []}]
                            },
                            "score": 0.83,
                        }
                    ],
                },
                {
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "NCBIGene:5468", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:aragorn",
                            "edge_bindings": {
                                "t_edge": [{"id": "e3", "attributes": []}]
                            },
                            "score": 0.41,
                        }
                    ],
                },
            ],
        },
        "logs": [
            {
                "message": "aragorn did a lookup",
                "level": "INFO",
                "timestamp": "2026-09-01T00:00:00Z",
            }
        ],
    }


def response_arax():
    """Overlaps aragorn: same first result bindings (merge collision), the
    shared e1 edge with a unionable publications attribute and a qualifier
    list, one new node/edge/result, an analysis with a null score."""
    return {
        "message": {
            "query_graph": QUERY_GRAPH,
            "knowledge_graph": {
                "nodes": {
                    "MONDO:0005148": {
                        "name": "type 2 diabetes mellitus",
                        "categories": ["biolink:Disease"],
                        "attributes": [],
                    },
                    "CHEBI:6801": {
                        "name": "metformin",
                        "categories": ["biolink:ChemicalEntity", "biolink:Drug"],
                        "attributes": [
                            {
                                "attribute_type_id": "biolink:xref",
                                "value": ["MESH:D008687"],
                            }
                        ],
                    },
                    "CHEBI:17234": {
                        "name": "glucose",
                        "categories": ["biolink:ChemicalEntity"],
                        "attributes": [],
                    },
                },
                "edges": {
                    "e1": edge(
                        "CHEBI:6801",
                        "MONDO:0005148",
                        "biolink:treats",
                        sources=[
                            primary("infores:ctd"),
                            aggregator("infores:arax", ["infores:ctd"]),
                        ],
                        attributes=[
                            {
                                "attribute_type_id": "biolink:publications",
                                "value": ["PMID:2", "PMID:3"],
                            }
                        ],
                        qualifiers=[
                            {
                                "qualifier_type_id": "biolink:object_direction_qualifier",
                                "qualifier_value": "decreased",
                            }
                        ],
                    ),
                    "e9": edge(
                        "CHEBI:6801",
                        "CHEBI:17234",
                        "biolink:affects",
                        sources=[primary("infores:arax")],
                    ),
                },
            },
            "auxiliary_graphs": {
                "aux9": {"edges": ["e9"], "attributes": []},
            },
            "results": [
                {
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "CHEBI:6801", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:arax",
                            "edge_bindings": {
                                "t_edge": [{"id": "e1", "attributes": []}]
                            },
                            "score": 0.91,
                        }
                    ],
                },
                {
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "CHEBI:17234", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:arax",
                            "edge_bindings": {
                                "t_edge": [{"id": "e9", "attributes": []}]
                            },
                            "score": None,
                        },
                        {
                            "resource_id": "infores:arax-second",
                            "edge_bindings": {
                                "t_edge": [{"id": "e9", "attributes": []}]
                            },
                            "score": 0.2,
                        },
                    ],
                },
            ],
        },
        "logs": [],
    }


def response_blocklist():
    """Exercises every removal path in remove_blocked. Blocked CURIEs are
    real keys from config/blocklist.json (LOINC:LP231631-5, PSY:25450)."""
    return {
        "message": {
            "query_graph": QUERY_GRAPH,
            "knowledge_graph": {
                "nodes": {
                    "LOINC:LP231631-5": {
                        "name": "blocked one",
                        "categories": ["biolink:NamedThing"],
                        "attributes": [],
                    },
                    "PSY:25450": {
                        "name": "blocked two",
                        "categories": ["biolink:NamedThing"],
                        "attributes": [],
                    },
                    "CHEBI:6801": {
                        "name": "metformin",
                        "categories": ["biolink:ChemicalEntity"],
                        "attributes": [],
                    },
                    "MONDO:0005148": {
                        "name": "t2d",
                        "categories": ["biolink:Disease"],
                        "attributes": [],
                    },
                    "NCBIGene:5468": {
                        "name": "PPARG",
                        "categories": ["biolink:Gene"],
                        "attributes": [],
                    },
                },
                "edges": {
                    "bad_subj": edge("LOINC:LP231631-5", "MONDO:0005148"),
                    "bad_obj": edge("CHEBI:6801", "PSY:25450"),
                    "clean1": edge("CHEBI:6801", "MONDO:0005148", "biolink:treats"),
                    "clean2": edge("NCBIGene:5468", "MONDO:0005148"),
                    # only support graph (aux_all_bad) removed -> edge removed too
                    "support_only": edge(
                        "CHEBI:6801",
                        "MONDO:0005148",
                        attributes=[
                            {
                                "attribute_type_id": "biolink:support_graphs",
                                "value": ["aux_all_bad"],
                            }
                        ],
                    ),
                    # one of two support graphs removed -> edge survives
                    "support_partial": edge(
                        "CHEBI:6801",
                        "NCBIGene:5468",
                        attributes=[
                            {
                                "attribute_type_id": "biolink:support_graphs",
                                "value": ["aux_all_bad", "aux_partial"],
                            }
                        ],
                    ),
                },
            },
            "auxiliary_graphs": {
                "aux_all_bad": {"edges": ["bad_subj", "bad_obj"], "attributes": []},
                "aux_partial": {"edges": ["bad_obj", "clean1"], "attributes": []},
                "aux_clean": {"edges": ["clean2"], "attributes": []},
            },
            "results": [
                {
                    # bound to a blocked node -> result removed
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "LOINC:LP231631-5", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:x",
                            "edge_bindings": {
                                "t_edge": [{"id": "bad_subj", "attributes": []}]
                            },
                            "score": 0.5,
                        }
                    ],
                },
                {
                    # analysis with two bindings, one to a removed edge -> binding pruned
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "CHEBI:6801", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:x",
                            "edge_bindings": {
                                "t_edge": [
                                    {"id": "bad_obj", "attributes": []},
                                    {"id": "clean1", "attributes": []},
                                ]
                            },
                            "score": 0.7,
                        },
                        {
                            # single binding to a removed edge -> analysis removed
                            "resource_id": "infores:y",
                            "edge_bindings": {
                                "t_edge": [{"id": "bad_obj", "attributes": []}]
                            },
                            # support_graphs on the analysis referencing a removed EDGE id
                            # (upstream checks membership against edges_to_remove)
                            "support_graphs": ["bad_subj", "aux_clean"],
                            "score": 0.6,
                        },
                    ],
                },
                {
                    # every analysis removed -> result removed
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "NCBIGene:5468", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:x",
                            "edge_bindings": {
                                "t_edge": [{"id": "bad_subj", "attributes": []}]
                            },
                            "score": 0.3,
                        }
                    ],
                },
                {
                    # pathfinder-style: path binding referencing removed aux graph
                    "node_bindings": {
                        "sn": [{"id": "MONDO:0005148", "attributes": []}],
                        "on": [{"id": "CHEBI:6801", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:x",
                            "path_bindings": {
                                "p0": [
                                    {"id": "aux_all_bad"},
                                    {"id": "aux_clean"},
                                ]
                            },
                            "score": 0.9,
                        },
                        {
                            "resource_id": "infores:z",
                            "path_bindings": {"p0": [{"id": "aux_all_bad"}]},
                            "score": 0.1,
                        },
                    ],
                },
            ],
        }
    }


def decorate_cases():
    return [
        {
            "name": "no_sources_key",
            "inforesid": "infores:aragorn",
            "data": {
                "message": {
                    "knowledge_graph": {
                        "edges": {"e1": {"subject": "a", "object": "b"}}
                    }
                }
            },
        },
        {
            "name": "empty_sources",
            "inforesid": "infores:aragorn",
            "data": {
                "message": {
                    "knowledge_graph": {
                        "edges": {"e1": {"subject": "a", "object": "b", "sources": []}}
                    }
                }
            },
        },
        {
            "name": "has_primary_not_self",
            "inforesid": "infores:aragorn",
            "data": {
                "message": {
                    "knowledge_graph": {
                        "edges": {
                            "e1": {
                                "subject": "a",
                                "object": "b",
                                "sources": [
                                    {
                                        "resource_id": "infores:ctd",
                                        "resource_role": "primary_knowledge_source",
                                    }
                                ],
                            }
                        }
                    }
                }
            },
        },
        {
            "name": "already_self",
            "inforesid": "infores:aragorn",
            "data": {
                "message": {
                    "knowledge_graph": {
                        "edges": {
                            "e1": {
                                "subject": "a",
                                "object": "b",
                                "sources": [
                                    {
                                        "resource_id": "infores:aragorn",
                                        "resource_role": "primary_knowledge_source",
                                    }
                                ],
                            }
                        }
                    }
                }
            },
        },
        {
            "name": "none_inforesid",
            "inforesid": None,
            "data": {
                "message": {
                    "knowledge_graph": {
                        "edges": {"e1": {"subject": "a", "object": "b", "sources": []}}
                    }
                }
            },
        },
        {
            # sources present, none primary, not self: upstream hits an
            # uninitialized has_primary -> raises. The port does not (a
            # declared divergence; the golden records the port's output).
            "name": "no_primary",
            "inforesid": "infores:aragorn",
            "data": {
                "message": {
                    "knowledge_graph": {
                        "edges": {
                            "e1": {
                                "subject": "a",
                                "object": "b",
                                "sources": [
                                    {
                                        "resource_id": "infores:x",
                                        "resource_role": "aggregator_knowledge_source",
                                    }
                                ],
                            }
                        }
                    }
                }
            },
        },
    ]


def scores_cases():
    return [
        {
            "name": "mixed",
            "results": [
                {"analyses": [{"score": 0.9}]},
                {"analyses": [{"score": 0.1}, {"score": 0.3}]},
                {"analyses": [{"score": None}, {"score": 0.5}]},
                {"analyses": [{"score": 0.9}]},  # tie with first
                {"analyses": [{}]},  # single analysis without score
            ],
        },
        {
            "name": "missing_analyses_key",
            "results": [
                {"analyses": [{"score": 0.9}]},
                {"node_bindings": {}},
            ],
        },
        {"name": "empty", "results": []},
        {
            "name": "single",
            "results": [{"analyses": [{"score": 0.42}]}],
        },
        {
            "name": "empty_analyses_list",
            "results": [
                {"analyses": [{"score": 0.9}]},
                {"analyses": []},
            ],
        },
        {
            # ScoreStatCalc reads ordering_components.confidence (Relay PR
            # #891); appraise_confidence then sorts by it
            "name": "with_confidence",
            "results": [
                {
                    "analyses": [{"score": 0.2}],
                    "ordering_components": {"confidence": 0.2},
                },
                {
                    "analyses": [{"score": 0.8}],
                    "ordering_components": {"confidence": 0.8, "novelty": 0.1},
                },
                {
                    "analyses": [{"score": 0.5}],
                    "ordering_components": {"confidence": 0.5},
                },
                # no confidence / not a dict / none: skipped by the stats
                {"analyses": [{"score": 0.4}], "ordering_components": {"novelty": 0.3}},
                {"analyses": [{"score": 0.7}], "ordering_components": []},
                {"analyses": [{"score": 0.6}]},
            ],
        },
    ]


def _rrf_result(*ids, qnodes=("n0", "n1"), trapi2=False):
    """A bare result binding ``ids`` (one id per query node, the last query
    node taking any extra ids), in 1.5 or 2.0 binding form."""
    groups = {q: [] for q in qnodes}
    for i, curie in enumerate(ids):
        groups[qnodes[min(i, len(qnodes) - 1)]].append(curie)
    if trapi2:
        return {"node_bindings": {q: {"ids": g} for q, g in groups.items() if g}}
    return {
        "node_bindings": {
            q: [{"id": c, "attributes": []} for c in g] for q, g in groups.items() if g
        }
    }


ARAGORN = "infores:shepherd-aragorn"
ARAX = "infores:shepherd-arax"


def ranker_fusion_cases(trapi2=False):
    """apply_weighted_rrf inputs (Relay PR #897): the merged ``results``,
    each ranker's own ordered results, and the weights / c (None for
    upstream's defaults). Results are tagged with ``tag`` so the golden
    order is readable; the function ignores it."""

    def r(tag, *ids, **kw):
        result = _rrf_result(*ids, trapi2=trapi2, **kw)
        result["tag"] = tag
        return result

    return [
        {
            "name": "basic",
            "results": [
                r("A", "X:a", "Y:1"),
                r("B", "X:b", "Y:1"),
                r("C", "X:c", "Y:1"),
                r("D", "X:d", "Y:1"),
                r("E", "X:e", "Y:1"),
            ],
            "rankers": {
                ARAGORN: [
                    r("b", "X:b", "Y:1"),
                    r("a", "X:a", "Y:1"),
                    r("z", "X:z", "Y:1"),
                ],
                ARAX: [r("c", "X:c", "Y:1"), r("b", "X:b", "Y:1")],
            },
            "weights": None,
            "c": None,
        },
        {
            # a ranker's later duplicate keeps the first (best) rank; the
            # key is the SET of bound ids, whatever query node binds them
            "name": "duplicates_and_set_keys",
            "results": [
                r("A", "X:a", "Y:1"),
                r("B", "X:b", "Y:1", "Y:2"),
                r("C", "X:c", "Y:1"),
            ],
            "rankers": {
                ARAGORN: [
                    r("c", "X:c", "Y:1"),
                    r("c-again", "X:c", "Y:1"),
                    r("b", "Y:2", "X:b", "Y:1", qnodes=("m0", "m1")),
                ],
            },
            "weights": None,
            "c": None,
        },
        {
            # equal weights and c=0: equal scores share a rank, and ties
            # keep the merged order
            "name": "equal_weights_ties",
            "results": [
                r("A", "X:a", "Y:1"),
                r("B", "X:b", "Y:1"),
                r("C", "X:c", "Y:1"),
                r("D", "X:d", "Y:1"),
            ],
            "rankers": {
                ARAGORN: [r("b", "X:b", "Y:1"), r("a", "X:a", "Y:1")],
                ARAX: [r("a", "X:a", "Y:1"), r("b", "X:b", "Y:1")],
            },
            "weights": {ARAGORN: 0.5, ARAX: 0.5},
            "c": 0,
        },
        {
            # a source without a weight is ignored; a result binding nothing
            # scores 0
            "name": "unweighted_source_and_empty_bindings",
            "results": [
                r("A", "X:a", "Y:1"),
                {"node_bindings": {}, "tag": "empty"},
                r("B", "X:b", "Y:1"),
            ],
            "rankers": {
                "infores:shepherd-bte": [r("a", "X:a", "Y:1")],
                ARAX: [r("b", "X:b", "Y:1")],
            },
            "weights": None,
            "c": None,
        },
        {
            "name": "no_matching_results",
            "results": [r("A", "X:a", "Y:1")],
            "rankers": {ARAGORN: [r("q", "X:q", "Y:1")]},
            "weights": None,
            "c": None,
        },
        {
            "name": "only_unweighted_sources",
            "results": [r("A", "X:a", "Y:1")],
            "rankers": {"infores:shepherd-bte": [r("a", "X:a", "Y:1")]},
            "weights": None,
            "c": None,
        },
        {
            "name": "no_results",
            "results": [],
            "rankers": {ARAGORN: [r("a", "X:a", "Y:1")]},
            "weights": None,
            "c": None,
        },
    ]


def ordering_cases():
    return [
        {
            "name": "standard",
            "results": [
                {
                    "ordering_components": {
                        "novelty": 0.2,
                        "confidence": 0.9,
                        "clinical_evidence": 0.3,
                    }
                },
                {
                    "ordering_components": {
                        "novelty": 0.8,
                        "confidence": 0.1,
                        "clinical_evidence": 0.0,
                    }
                },
                {"ordering_components": {"confidence": 0.5}},
                {},
                {
                    "ordering_components": {
                        "novelty": 0.2,
                        "confidence": 0.9,
                        "clinical_evidence": 0.3,
                    }
                },
            ],
        },
        {
            "name": "all_zero",
            "results": [
                {
                    "ordering_components": {
                        "novelty": 0,
                        "confidence": 0,
                        "clinical_evidence": 0,
                    }
                },
                {},
            ],
        },
        {
            "name": "extremes",
            "results": [
                {
                    "ordering_components": {
                        "novelty": 1.0,
                        "confidence": 1.0,
                        "clinical_evidence": 1.0,
                    }
                },
                {
                    "ordering_components": {
                        "novelty": 0.0,
                        "confidence": 1.0,
                        "clinical_evidence": 0.0,
                    }
                },
                {
                    "ordering_components": {
                        "novelty": 1.0,
                        "confidence": 0.0,
                        "clinical_evidence": 1.0,
                    }
                },
            ],
        },
    ]


def mergedicts_cases():
    return [
        {"name": "disjoint", "dcurrent": {"a": 1}, "dmerged": {"b": 2}},
        {"name": "equal_scalars", "dcurrent": {"a": 1}, "dmerged": {"a": 1}},
        {"name": "scalar_conflict", "dcurrent": {"a": 2}, "dmerged": {"a": 1}},
        {"name": "none_current", "dcurrent": {"a": None}, "dmerged": {"a": 1}},
        {"name": "none_merged", "dcurrent": {"a": 5}, "dmerged": {"a": None}},
        {
            "name": "score_conflict",
            "dcurrent": {"score": 0.5},
            "dmerged": {"score": 0.7},
        },
        {
            "name": "query_ids",
            "dcurrent": {"query_ids": "q2"},
            "dmerged": {"query_ids": "q1"},
        },
        {"name": "name_skipped", "dcurrent": {"name": "x"}, "dmerged": {"name": "y"}},
        {"name": "list_plus_scalar", "dcurrent": {"a": 3}, "dmerged": {"a": [1, 2]}},
        {
            "name": "hashable_lists",
            "dcurrent": {"a": ["x", "y"]},
            "dmerged": {"a": ["y", "z"]},
        },
        {
            "name": "nested_dicts",
            "dcurrent": {"a": {"x": 1, "y": 2}},
            "dmerged": {"a": {"y": 2, "z": 3}},
        },
        {
            "name": "resource_id_lists",
            "dcurrent": {
                "sources": [
                    {"resource_id": "infores:a", "n": 1},
                    {"resource_id": "infores:b", "n": 2},
                ]
            },
            "dmerged": {
                "sources": [
                    {"resource_id": "infores:a", "n": 1},
                    {"resource_id": "infores:c", "n": 3},
                ]
            },
        },
        {
            "name": "qualifier_lists",
            "dcurrent": {
                "qualifiers": [
                    {
                        "qualifier_type_id": "biolink:object_direction_qualifier",
                        "qualifier_value": "up",
                    }
                ]
            },
            "dmerged": {
                "qualifiers": [
                    {
                        "qualifier_type_id": "biolink:object_direction_qualifier",
                        "qualifier_value": "up",
                    }
                ]
            },
        },
        {
            # distinguishes the Relay #883 fix (qualifiers keyed by
            # qualifier_type_id) from the old KeyError-and-bail behavior
            "name": "qualifier_lists_disjoint_types",
            "dcurrent": {
                "qualifiers": [
                    {
                        "qualifier_type_id": "biolink:object_direction_qualifier",
                        "qualifier_value": "up",
                    },
                    {
                        "qualifier_type_id": "biolink:object_aspect_qualifier",
                        "qualifier_value": "activity",
                    },
                ]
            },
            "dmerged": {
                "qualifiers": [
                    {
                        "qualifier_type_id": "biolink:object_direction_qualifier",
                        "qualifier_value": "down",
                    }
                ]
            },
        },
        {
            "name": "qualifier_lists_conflicting_values",
            "dcurrent": {
                "qualifiers": [
                    {
                        "qualifier_type_id": "biolink:object_direction_qualifier",
                        "qualifier_value": "up",
                    }
                ]
            },
            "dmerged": {
                "qualifiers": [
                    {
                        "qualifier_type_id": "biolink:object_direction_qualifier",
                        "qualifier_value": "down",
                    }
                ]
            },
        },
        {
            "name": "attributes_union_lists",
            "dcurrent": {
                "attributes": [
                    {
                        "attribute_type_id": "biolink:publications",
                        "value": ["PMID:2", "PMID:3"],
                    }
                ]
            },
            "dmerged": {
                "attributes": [
                    {
                        "attribute_type_id": "biolink:publications",
                        "value": ["PMID:1", "PMID:2"],
                    }
                ]
            },
        },
        {
            # dict-valued attribute lists are unhashable: upstream's
            # list(set(...)) union raises TypeError, which the attributes
            # branch swallows -- the incoming attribute is silently DROPPED
            # (upstream's own TODO: "check for attributes with values which
            # are dicts")
            "name": "attributes_unhashable_dict_values",
            "dcurrent": {
                "attributes": [
                    {
                        "attribute_type_id": "biolink:has_evidence",
                        "value": [{"pub": "PMID:9", "sentence": "b"}],
                    }
                ]
            },
            "dmerged": {
                "attributes": [
                    {
                        "attribute_type_id": "biolink:has_evidence",
                        "value": [{"pub": "PMID:1", "sentence": "a"}],
                    }
                ]
            },
        },
        {
            "name": "attributes_scalar_value_appends",
            "dcurrent": {
                "attributes": [
                    {
                        "attribute_type_id": "biolink:knowledge_level",
                        "value": "assertion",
                    }
                ]
            },
            "dmerged": {
                "attributes": [
                    {
                        "attribute_type_id": "biolink:knowledge_level",
                        "value": "assertion",
                    }
                ]
            },
        },
        {
            "name": "attributes_new_type_appends",
            "dcurrent": {
                "attributes": [
                    {"attribute_type_id": "biolink:agent_type", "value": ["a"]}
                ]
            },
            "dmerged": {
                "attributes": [
                    {"attribute_type_id": "biolink:publications", "value": ["PMID:1"]}
                ]
            },
        },
        {
            "name": "attributes_multiple_existing_appends",
            "dcurrent": {"attributes": [{"attribute_type_id": "t", "value": ["v3"]}]},
            "dmerged": {
                "attributes": [
                    {"attribute_type_id": "t", "value": ["v1"]},
                    {"attribute_type_id": "t", "value": ["v2"]},
                ]
            },
        },
        {
            "name": "analyses_append",
            "dcurrent": {"analyses": [{"score": 1}]},
            "dmerged": {"analyses": [{"score": 2}]},
        },
        {
            "name": "node_bindings",
            "dcurrent": {
                "node_bindings": {
                    "n0": [{"id": "A", "attributes": []}],
                    "n1": [{"id": "B"}],
                }
            },
            "dmerged": {
                "node_bindings": {
                    "n0": [{"id": "A", "attributes": []}],
                    "n1": [{"id": "C"}],
                }
            },
        },
        {
            "name": "unhashable_lists_concat",
            "dcurrent": {"a": [{"x": 1}]},
            "dmerged": {"a": [{"y": 2}]},
        },
    ]


def response_pathfinder():
    """A pathfinder-shaped response: the echoed query graph carries nodes +
    paths and NO edges key (reasoner-pydantic accepts it via the
    PathfinderQueryGraph arm of Message.query_graph's union), results carry
    PathfinderAnalysis with path_bindings into an auxiliary graph."""
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "n0": {"ids": ["CHEBI:45783"]},
                    "n1": {"ids": ["MONDO:0004979"]},
                },
                "paths": {
                    "p0": {
                        "subject": "n0",
                        "object": "n1",
                        "predicates": ["biolink:related_to"],
                    }
                },
            },
            "knowledge_graph": {
                "nodes": {
                    "CHEBI:45783": {
                        "name": "imatinib",
                        "categories": ["biolink:SmallMolecule"],
                        "attributes": [],
                    },
                    "MONDO:0004979": {
                        "name": "asthma",
                        "categories": ["biolink:Disease"],
                        "attributes": [],
                    },
                    "NCBIGene:3815": {
                        "name": "KIT",
                        "categories": ["biolink:Gene"],
                        "attributes": [],
                    },
                },
                "edges": {
                    "e0": {
                        "subject": "CHEBI:45783",
                        "object": "NCBIGene:3815",
                        "predicate": "biolink:affects",
                        "sources": [
                            {
                                "resource_id": "infores:arax",
                                "resource_role": "primary_knowledge_source",
                            }
                        ],
                        "attributes": [],
                    },
                    "e1": {
                        "subject": "NCBIGene:3815",
                        "object": "MONDO:0004979",
                        "predicate": "biolink:gene_associated_with_condition",
                        "sources": [
                            {
                                "resource_id": "infores:arax",
                                "resource_role": "primary_knowledge_source",
                            }
                        ],
                        "attributes": [],
                    },
                },
            },
            "auxiliary_graphs": {"ag0": {"edges": ["e0", "e1"], "attributes": []}},
            "results": [
                {
                    "node_bindings": {
                        "n0": [{"id": "CHEBI:45783", "attributes": []}],
                        "n1": [{"id": "MONDO:0004979", "attributes": []}],
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:arax",
                            "path_bindings": {"p0": [{"id": "ag0"}]},
                            "score": 0.7,
                        }
                    ],
                }
            ],
        },
        "logs": [],
    }


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    fixtures = {
        "response_aragorn.json": response_aragorn(),
        "response_pathfinder.json": response_pathfinder(),
        "response_arax.json": response_arax(),
        "response_empty.json": {
            "message": {
                "query_graph": QUERY_GRAPH,
                "knowledge_graph": {"nodes": {}, "edges": {}},
                "results": [],
                "auxiliary_graphs": {},
            }
        },
        "response_blocklist.json": response_blocklist(),
        "decorate_cases.json": decorate_cases(),
        "scores_cases.json": scores_cases(),
        "ordering_cases.json": ordering_cases(),
        "mergedicts_cases.json": mergedicts_cases(),
    }
    OUT_TRAPI15.mkdir(parents=True, exist_ok=True)
    for name, data in fixtures.items():
        for path, doc in (
            (OUT_TRAPI15 / name, data),
            (OUT / name, trapi2.corpus_file(name, data)),
        ):
            path.write_text(json.dumps(doc, indent=2) + "\n")
            print(f"wrote {path}")
    # bare results, so the 2.0 form is built directly (bindings only)
    for path, doc in (
        (OUT_TRAPI15 / "ranker_fusion_cases.json", ranker_fusion_cases()),
        (OUT / "ranker_fusion_cases.json", ranker_fusion_cases(trapi2=True)),
    ):
        path.write_text(json.dumps(doc, indent=2) + "\n")
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
