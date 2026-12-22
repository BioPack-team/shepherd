"""The benchmark's synthetic knowledge graph.

A scaled, hub-heavy version of ``tests/unit/arax/expand_parity/universe.py``
with the same module interface, so the parity tests' mock Retriever and
data-file writers work on it unchanged: 11,000 nodes and (by default) 250,000
edges, where low-numbered nodes are hubs (``MONDO:1`` has thousands of edges,
``MONDO:50`` a couple of hundred).
"""

import os, random

CATS = {
    "CHEBI": "biolink:SmallMolecule",
    "MONDO": "biolink:Disease",
    "NCBIGene": "biolink:Gene",
    "HP": "biolink:PhenotypicFeature",
}
PREFIXES = sorted(CATS)
SIZES = {"CHEBI": 4000, "MONDO": 1500, "NCBIGene": 4000, "HP": 1500}
SOURCES = [
    "infores:semmeddb",
    "infores:drugbank",
    "infores:ctd",
    "infores:chembl",
    "infores:text-mining-provider-targeted",
    "infores:hpo-annotations",
]
TRIPLES = [
    ("CHEBI", "biolink:treats", "MONDO"),
    ("CHEBI", "biolink:applied_to_treat", "MONDO"),
    ("CHEBI", "biolink:in_clinical_trials_for", "MONDO"),
    ("CHEBI", "biolink:interacts_with", "NCBIGene"),
    ("CHEBI", "biolink:affects", "NCBIGene"),
    ("NCBIGene", "biolink:gene_associated_with_condition", "MONDO"),
    ("MONDO", "biolink:has_phenotype", "HP"),
    ("NCBIGene", "biolink:interacts_with", "NCBIGene"),
    ("CHEBI", "biolink:has_adverse_event", "HP"),
]
SYMMETRIC = {"biolink:interacts_with"}
SUBCLASS = {}
PRED_PARENTS = {
    "biolink:treats": {"biolink:treats_or_applied_or_studied_to_treat"},
    "biolink:applied_to_treat": {"biolink:treats_or_applied_or_studied_to_treat"},
    "biolink:in_clinical_trials_for": {"biolink:treats_or_applied_or_studied_to_treat"},
}
ERROR_CURIE = "MONDO:999500"
SLOW_CURIE = "MONDO:999504"
N_EDGES = int(os.environ.get("BENCH_EDGES", "250000"))
_CACHE = None


def build(seed=7):
    global _CACHE
    if _CACHE:
        return _CACHE
    r = random.Random(seed)
    nodes = {}
    for p in PREFIXES:
        for i in range(1, SIZES[p] + 1):
            nodes[f"{p}:{i}"] = {
                "name": f"{p} thing {i}",
                "categories": [CATS[p]],
                "attributes": (
                    [
                        {
                            "attribute_type_id": "biolink:description",
                            "value": f"description of {p}:{i} " * 4,
                        }
                    ]
                    if i % 3
                    else []
                ),
            }
    edges = {}

    def pick(p):  # hub-heavy: low numbers are hubs
        return f"{p}:{int(SIZES[p] * r.random() ** 3) + 1}"

    for i in range(N_EDGES):
        sp, pred, op = r.choice(TRIPLES)
        s, o = pick(sp), pick(op)
        if s == o:
            continue
        src = r.choice(SOURCES)
        attrs = [
            {"attribute_type_id": "biolink:original_subject", "value": s},
            {"attribute_type_id": "biolink:original_object", "value": o},
        ]
        if r.random() < 0.5:
            attrs.append(
                {
                    "attribute_type_id": "biolink:publications",
                    "value": [
                        f"PMID:{r.randint(1, 90000)}" for _ in range(r.randint(1, 14))
                    ],
                }
            )
        if r.random() < 0.3:
            attrs.append(
                {
                    "attribute_type_id": "biolink:supporting_text",
                    "value": "some supporting sentence text from a paper " * 3,
                }
            )
        if pred == "biolink:applied_to_treat" and r.random() < 0.6:
            attrs.append(
                {
                    "attribute_type_id": "biolink:number_of_cases",
                    "value": r.randint(1, 60),
                }
            )
        edge = {
            "subject": s,
            "object": o,
            "predicate": pred,
            "sources": [
                {"resource_id": src, "resource_role": "primary_knowledge_source"},
                {
                    "resource_id": "infores:retriever",
                    "resource_role": "aggregator_knowledge_source",
                    "upstream_resource_ids": [src],
                },
            ],
            "attributes": attrs,
        }
        if pred == "biolink:affects" and r.random() < 0.7:
            edge["qualifiers"] = [
                {
                    "qualifier_type_id": "biolink:object_direction_qualifier",
                    "qualifier_value": r.choice(["increased", "decreased"]),
                },
                {
                    "qualifier_type_id": "biolink:object_aspect_qualifier",
                    "qualifier_value": "activity",
                },
            ]
        edges[f"re{i}"] = edge
    _CACHE = (nodes, edges, {})
    return _CACHE
