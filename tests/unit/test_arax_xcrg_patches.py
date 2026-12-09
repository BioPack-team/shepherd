"""The switchable faster versions of xCRG's hot functions
(shepherd_utils/arax_xcrg_patches.py): the answer is the package's own."""

import json
import random
import re
import sqlite3
import struct
from datetime import timedelta

import pytest
import xcrg
from xcrg import ngd, pmid, retriever
from xcrg.runner import Response

from shepherd_utils import arax_tuning, arax_xcrg_patches

GENE = "NCBIGene:999999"
OFF = {"parameters": {"arax_tuning": {"xcrg_unpatched": False}}}
ON = {"parameters": {"arax_tuning": {"xcrg_unpatched": True}}}


@pytest.fixture(autouse=True)
def installed():
    assert arax_xcrg_patches.install()
    yield
    arax_tuning._overrides.clear()
    arax_tuning._costs.clear()
    arax_tuning._remaining.clear()


def _edge(rng, subject, obj, direction, support=None):
    attributes = [
        {
            "attribute_type_id": "biolink:publications",
            "value": [f"PMID:{rng.randrange(10**6)}" for _ in range(rng.randrange(4))],
        },
        {"attribute_type_id": "biolink:evidence_count", "value": rng.randrange(9)},
        {"attribute_type_id": "biolink:has_confidence_score", "value": rng.random()},
    ]
    if support:
        attributes.append(
            {"attribute_type_id": "biolink:support_graphs", "value": support}
        )
    return {
        "subject": subject,
        "object": obj,
        "predicate": "biolink:affects",
        "knowledge_level": "knowledge_assertion",
        "agent_type": "manual_agent",
        "sources": [
            {"resource_id": "infores:ctd", "resource_role": "primary_knowledge_source"}
        ],
        "qualifiers": [
            {
                "qualifier_type_id": "biolink:object_direction_qualifier",
                "qualifier_value": direction,
            }
        ],
        "attributes": attributes,
    }


def _node(name, category, sparse=False):
    node = {"name": name, "categories": [category]}
    if not sparse:
        node["attributes"] = [
            {"attribute_type_id": "biolink:information_content", "value": 50.0}
        ]
    return node


def _answer(query: dict) -> dict:
    """A Retriever answer for xCRG's direct lookup or one TF batch: a few
    chemicals per TF, some results the package filters out (wrong direction,
    subclass edges), edges with support graphs, and nodes that are sparser in
    one answer than in another."""
    qg = query["message"]["query_graph"]
    nodes = {GENE: _node("target", "biolink:Gene")}
    edges, results, aux = {}, [], {}
    if "e0" not in qg["edges"]:
        rng = random.Random("direct")
        for c in range(0, 40, 3):
            chem = f"CHEBI:{c}"
            nodes[chem] = _node(f"chem {c}", "biolink:SmallMolecule", sparse=c % 2)
            edge_id = f"d-{c}"
            wrong_way = c == 9
            edges[edge_id] = _edge(
                rng, GENE if wrong_way else chem, chem if wrong_way else GENE, "x"
            )
            results.append(
                {
                    "node_bindings": {"chem": {"ids": [chem]}, "gene": {"ids": [GENE]}},
                    "analyses": [
                        {
                            "resource_id": "infores:retriever",
                            "edge_bindings": {"direct": {"ids": [edge_id]}},
                        }
                    ],
                }
            )
    else:
        d0 = qg["edges"]["e0"]["constraints"]["qualifiers"][0][
            "biolink:object_direction_qualifier"
        ]
        d1 = qg["edges"]["e1"]["constraints"]["qualifiers"][0][
            "biolink:object_direction_qualifier"
        ]
        for tf in qg["nodes"]["tf"]["ids"]:
            rng = random.Random(f"{tf}:{d0}:{d1}")
            if rng.random() < 0.9:
                continue
            nodes[tf] = _node(tf, "biolink:Gene")
            e1 = f"e1-{tf}-{d1}"
            support_edge = f"s-{tf}-{d1}"
            aux[f"aux-{tf}-{d1}"] = {"edges": [support_edge, "missing-edge"]}
            edges[support_edge] = _edge(rng, tf, GENE, d1)
            edges[e1] = _edge(
                rng, tf, GENE, d1, support=[f"aux-{tf}-{d1}", "aux-missing"]
            )
            for c in rng.sample(range(40), 6):
                chem = f"CHEBI:{c}"
                nodes[chem] = _node(
                    f"chem {c}", "biolink:SmallMolecule", sparse=not c % 2
                )
                e0 = f"e0-{c}-{tf}-{d0}"
                edges[e0] = _edge(rng, chem, tf, d0)
                if rng.random() < 0.1:
                    edges[e0]["predicate"] = "biolink:subclass_of"
                results.append(
                    {
                        "node_bindings": {
                            "chem": {"ids": [chem]},
                            "tf": {"ids": [tf]},
                            "gene": {"ids": [GENE]},
                        },
                        "analyses": [
                            {
                                "resource_id": "infores:retriever",
                                "edge_bindings": {
                                    "e0": {"ids": [e0]},
                                    "e1": {"ids": [e1]},
                                },
                            }
                        ],
                    }
                )
    message = {"knowledge_graph": {"nodes": nodes, "edges": edges}, "results": results}
    if aux:
        message["auxiliary_graphs"] = aux
    return {"status": "Success", "schema_version": "2.0.0", "message": message}


@pytest.fixture
def databases(tmp_path):
    """curie_ngd rows in the layouts the text reader meets: spaced and compact
    JSON, no entry for the gene, an invalid score, a repeated neighbor, a
    neighbor that only contains the gene's CURIE, and no row at all."""
    rows = {
        "CHEBI:0": json.dumps([["NCBIGene:1", 0.9, 3], [GENE, 0.25, 3]]),
        "CHEBI:3": json.dumps([[GENE, 0.5, 3], ["X:1", 0.1, 1]], separators=(",", ":")),
        "CHEBI:6": json.dumps([["NCBIGene:1", 0.9, 3]]),
        "CHEBI:12": json.dumps([[GENE, 0, 3]]),
        "CHEBI:15": json.dumps([[GENE, 0.7, 3], ["X:2", 0.2, 1], [GENE, 0.3, 3]]),
        "CHEBI:18": json.dumps([[GENE + "0", 0.6, 3]]),
        "CHEBI:21": json.dumps([[GENE, "0.45", 3]]),
        "CHEBI:24": json.dumps([[GENE, 1e-3, 3]]),
        "CHEBI:27": "not json",
        GENE: json.dumps([["CHEBI:6", 0.8, 3], ["CHEBI:30", 0.15, 3]]),
    }
    ngd_path = tmp_path / "curie_ngd.sqlite"
    con = sqlite3.connect(ngd_path)
    con.execute("CREATE TABLE curie_ngd (curie TEXT PRIMARY KEY, ngd TEXT)")
    con.executemany("INSERT INTO curie_ngd VALUES (?, ?)", rows.items())
    con.commit()
    con.close()
    pmid_path = tmp_path / "curie_to_pmids.sqlite"
    con = sqlite3.connect(pmid_path)
    con.execute("CREATE TABLE curie_to_pmids (curie TEXT PRIMARY KEY, pmids BLOB)")
    for curie in [GENE] + [f"CHEBI:{c}" for c in range(40)]:
        con.execute(
            "INSERT INTO curie_to_pmids VALUES (?, ?)",
            (curie, struct.pack("<4I", 1, 2, 3, 4)),
        )
    con.commit()
    con.close()
    return ngd_path, pmid_path


def _config(databases):
    ngd_path, pmid_path = databases
    return xcrg.Config(
        retriever_url="http://retriever.test/query",
        curie_ngd_db_file=ngd_path,
        curie_to_pmids_db_file=pmid_path,
        timeout=timedelta(seconds=30),
        tf_batch_size=200,
    )


def _query():
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "chem": {"categories": ["biolink:ChemicalEntity"]},
                    "gene": {"ids": [GENE], "categories": ["biolink:Gene"]},
                },
                "edges": {
                    "t": {
                        "subject": "chem",
                        "object": "gene",
                        "predicates": ["biolink:affects"],
                        "knowledge_type": "inferred",
                        "constraints": {
                            "qualifiers": [
                                {
                                    "biolink:object_aspect_qualifier": "activity_or_abundance",
                                    "biolink:object_direction_qualifier": "decreased",
                                }
                            ]
                        },
                    }
                },
            }
        }
    }


def _run(mocker, databases, tuning):
    async def lookup(ctx, progress, cache, query):
        return 200, Response.from_dict(_answer(query.to_dict()))

    mocker.patch.object(retriever, "_get_trapi_response_from_retriever", lookup)
    ngd._NGD_NEIGHBOR_CACHE.clear()
    pmid._PMID_CACHE.clear()
    with arax_tuning.query_tuning(tuning):
        answer = xcrg.run_query(
            query=_query(), config=_config(databases), reporter=xcrg.Stub_Reporter()
        )
        costs = arax_tuning.costs_ms()["xcrg_unpatched"]
        remaining = arax_tuning._remaining.get("xcrg_unpatched", 0.0)
    # the NGD edges carry the time they were made
    text = re.sub(
        r"\d{4}-\d\d-\d\dT[\d:.]+(\+00:00)?", "T", json.dumps(answer, sort_keys=True)
    )
    return json.loads(text), costs, remaining


def test_the_patched_answer_is_the_packages(mocker, databases):
    unpatched, cost, remaining = _run(mocker, databases, ON)
    assert cost > 0 and remaining == 0
    patched, cost, remaining = _run(mocker, databases, OFF)
    assert cost == 0 and remaining > 0

    message = patched["message"]
    # the case exercises what the patches touch
    assert len(message["results"]) > 10
    assert any(key.startswith("aux-") for key in message["auxiliary_graphs"])
    assert any(
        attribute["attribute_type_id"] == "biolink:support_graphs"
        and attribute["value"][0].startswith("aux-")
        for edge in message["knowledge_graph"]["edges"].values()
        for attribute in edge.get("attributes") or []
    )
    assert patched == unpatched


def test_a_run_records_where_the_replaced_functions_time_went(mocker, databases):
    arax_xcrg_patches.reset()
    _run(mocker, databases, ON)
    unpatched = arax_xcrg_patches.stats()
    arax_xcrg_patches.reset()
    _run(mocker, databases, OFF)
    patched = arax_xcrg_patches.stats()

    for label in ("filter", "merge", "copy_edge", "edge_bindings", "ngd_score"):
        assert patched[f"arax.xcrg.{label}.calls"] > 0
        assert (
            patched[f"arax.xcrg.{label}.calls"] == unpatched[f"arax.xcrg.{label}.calls"]
        )
        assert patched[f"arax.xcrg.{label}.ms"] >= 0
    # only the replacement looks inside the NGD lookups
    assert not any(key.startswith("arax.xcrg.ngd.") for key in unpatched)
    assert patched["arax.xcrg.ngd.from_text"] > 0
    assert patched["arax.xcrg.ngd.sql_ms"] >= 0


def test_a_patched_run_leaves_the_retriever_answers_as_they_came(mocker, databases):
    """Shallow copies share objects with the Retriever answers; nothing the
    package does afterwards may change one in place."""
    kept = []

    async def lookup(ctx, progress, cache, query):
        response = Response.from_dict(_answer(query.to_dict()))
        kept.append((response, response.to_dict()))
        return 200, response

    mocker.patch.object(retriever, "_get_trapi_response_from_retriever", lookup)
    with arax_tuning.query_tuning(OFF):
        xcrg.run_query(
            query=_query(), config=_config(databases), reporter=xcrg.Stub_Reporter()
        )
    assert len(kept) > 1
    for response, before in kept:
        assert response.to_dict() == before


@pytest.mark.parametrize(
    "curie", [f"CHEBI:{c}" for c in (0, 3, 6, 12, 15, 18, 21, 24, 27, 30, 33)]
)
def test_ngd_score_from_the_rows_text_is_the_packages(databases, curie):
    from xcrg.context import Run_Context

    ctx = Run_Context.new(
        query_id="t",
        query=xcrg.runner.Query.from_dict(_query()),
        config=_config(databases),
        reporter=xcrg.Stub_Reporter(),
    )
    scores = {}
    for mode in (ON, OFF):
        ngd._NGD_NEIGHBOR_CACHE.clear()
        with arax_tuning.query_tuning(mode):
            scores[mode is ON] = (
                ngd.get_ngd_score(ctx, curie, GENE),
                ngd.get_ngd_score(ctx, GENE, curie),
                ngd.get_ngd_score(ctx, curie, curie),
            )
    assert scores[True] == scores[False]


@pytest.mark.parametrize("pinned_first", [True, False])
def test_the_pinned_nodes_row_is_read_once(databases, pinned_first):
    """Every answer is scored against the pinned node, whichever end of the
    edge it is: its row is parsed once and then served from the package's
    cache, not read again for each answer."""
    from xcrg.context import Run_Context

    ctx = Run_Context.new(
        query_id="t",
        query=xcrg.runner.Query.from_dict(_query()),
        config=_config(databases),
        reporter=xcrg.Stub_Reporter(),
    )
    answers = [f"CHEBI:{c}" for c in (0, 3, 6, 12, 15, 18, 30, 33)]
    scores = {}
    for mode in (ON, OFF):
        ngd._NGD_NEIGHBOR_CACHE.clear()
        arax_xcrg_patches.reset()
        with arax_tuning.query_tuning(mode):
            scores[mode is ON] = [
                ngd.get_ngd_score(ctx, *((GENE, a) if pinned_first else (a, GENE)))
                for a in answers
            ]
    assert scores[True] == scores[False]
    counts = arax_xcrg_patches.stats()
    assert counts["arax.xcrg.ngd.parsed_once"] == 1
    # the pinned row as text once, and each answer's row at most once
    assert counts["arax.xcrg.ngd.rows"] <= len(answers) + 1


def _scores(databases, tuning, pinned_first, answers, pinned=GENE):
    from xcrg.context import Run_Context

    ctx = Run_Context.new(
        query_id="t",
        query=xcrg.runner.Query.from_dict(_query()),
        config=_config(databases),
        reporter=xcrg.Stub_Reporter(),
    )
    ngd._NGD_NEIGHBOR_CACHE.clear()
    arax_xcrg_patches.reset()
    with arax_tuning.query_tuning({"parameters": {"arax_tuning": tuning}}):
        scores = [
            ngd.get_ngd_score(ctx, *((pinned, a) if pinned_first else (a, pinned)))
            for a in answers
        ]
        return scores, arax_xcrg_patches.stats(), arax_tuning.costs_ms()


@pytest.mark.parametrize("pinned_first", [True, False])
def test_reverse_lookups_are_counted_with_what_they_found(databases, pinned_first):
    """Pairs whose first row has no score go on to the second: counted,
    with how many found one there (the gene's row lacks CHEBI:0, which names
    it; CHEBI:6's row lacks the gene and CHEBI:30 has no row, but the gene
    names both; CHEBI:33 is in neither)."""
    answers = ["CHEBI:0", "CHEBI:6", "CHEBI:30", "CHEBI:33"]
    _, counts, costs = _scores(
        databases, {"xcrg_unpatched": False}, pinned_first, answers
    )

    lookups, found = (2, 1) if pinned_first else (3, 2)
    assert counts["arax.xcrg.ngd.reverse_lookups"] == lookups
    assert counts["arax.xcrg.ngd.reverse_found"] == found
    assert costs["xcrg_ngd_reverse_lookup"] > 0


@pytest.mark.parametrize("unpatched", [True, False])
@pytest.mark.parametrize("pinned_first", [True, False])
def test_without_the_reverse_lookup_one_row_is_read_per_pair(
    databases, mocker, unpatched, pinned_first
):
    """In a symmetric database the score is the same, and after the first
    pairs only the pinned node's row is read."""
    pinned = "NCBIGene:50"
    answers = [f"CHEBI:{c}" for c in range(50, 56)]
    table = {a: [[pinned, 0.1 * n, 3]] for n, a in enumerate(answers[:4], 1)}
    table[answers[4]] = [["X:9", 0.5, 1]]  # a row, but no score with the pinned
    table[pinned] = [[a, 0.1 * n, 3] for n, a in enumerate(answers[:4], 1)]
    con = sqlite3.connect(databases[0])
    con.executemany(
        "INSERT INTO curie_ngd VALUES (?, ?)",
        [(curie, json.dumps(row)) for curie, row in table.items()],
    )
    con.commit()
    con.close()
    tuning = {"xcrg_unpatched": unpatched}
    both, _, _ = _scores(databases, tuning, pinned_first, answers, pinned)
    read = mocker.spy(ngd, "get_ngd_neighbors")
    tuning["xcrg_ngd_reverse_lookup"] = False
    one, counts, costs = _scores(databases, tuning, pinned_first, answers, pinned)

    assert one == both
    assert one[:4] == pytest.approx([0.1, 0.2, 0.3, 0.4]) and one[4:] == [None] * 2
    assert "arax.xcrg.ngd.reverse_lookups" not in counts
    assert costs["xcrg_ngd_reverse_lookup"] == 0
    if not unpatched:
        # the pinned node's row, and at most the first answer's before the
        # pinned node is known to be in every pair
        assert counts["arax.xcrg.ngd.rows"] <= 2
        assert counts["arax.xcrg.ngd.from_cache"] >= len(answers) - 3
    else:
        assert {call.args[2] for call in read.call_args_list} <= {pinned, answers[0]}


def test_another_release_of_the_package_is_left_alone(mocker):
    mocker.patch.object(arax_xcrg_patches, "_installed", False)
    mocker.patch.object(arax_tuning, "_unavailable", set())
    mocker.patch("shepherd_utils.arax_xcrg_patches.metadata.version", return_value="9")
    before = retriever._filter_inferred_response

    assert arax_xcrg_patches.install() is False
    assert retriever._filter_inferred_response is before
    with arax_tuning.query_tuning(OFF):
        assert arax_tuning.enabled("xcrg_unpatched") is True


def test_the_patches_are_for_the_pinned_release():
    pins = [
        line.strip()
        for name in ("workers/arax/requirements.txt", "test-requirements.txt")
        for line in open(name)
        if line.startswith("catrax-xcrg")
    ]
    assert pins == [f"catrax-xcrg=={arax_xcrg_patches.PATCHED_VERSION}"] * 2
