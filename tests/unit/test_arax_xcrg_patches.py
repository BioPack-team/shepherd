"""The faster versions of xCRG's hot functions
(shepherd_utils/arax_xcrg_patches.py): the answer is the package's own."""

import contextlib
import json
import random
import re
import sqlite3
import struct
from datetime import timedelta
from unittest import mock

import pytest
import xcrg
from xcrg import ngd, pmid, retriever
from xcrg.runner import Response

from shepherd_utils import arax_xcrg_patches

GENE = "NCBIGene:999999"
# What stats() counts
LABELS = (
    "filter",
    "merge",
    "copy_edge",
    "edge_bindings",
    "ngd_score",
    "ngd_publications",
)


@pytest.fixture(autouse=True)
def installed():
    assert arax_xcrg_patches.install()
    arax_xcrg_patches.reset()
    arax_xcrg_patches._pmids.clear()


@contextlib.contextmanager
def the_package_as_released():
    """Run the block with the package's own functions back in place."""
    with contextlib.ExitStack() as stack:
        for module, name, original in arax_xcrg_patches.replaced():
            stack.enter_context(mock.patch.object(module, name, original))
        yield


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
    """curie_ngd (one JSON adjacency list per CURIE, the same score in both
    nodes' rows) and curie_to_pmids."""
    scores = {f"CHEBI:{c}": round(0.1 + c / 100, 2) for c in range(0, 40, 3)}
    rows = {GENE: json.dumps([[chem, score, 3] for chem, score in scores.items()])}
    for chem, score in scores.items():
        rows[chem] = json.dumps([["NCBIGene:1", 0.9, 3], [GENE, score, 3]])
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


def _run(mocker, databases):
    async def lookup(ctx, progress, cache, query):
        return 200, Response.from_dict(_answer(query.to_dict()))

    mocker.patch.object(retriever, "_get_trapi_response_from_retriever", lookup)
    ngd._NGD_NEIGHBOR_CACHE.clear()
    pmid._PMID_CACHE.clear()
    answer = xcrg.run_query(
        query=_query(), config=_config(databases), reporter=xcrg.Stub_Reporter()
    )
    # the NGD edges carry the time they were made
    text = re.sub(
        r"\d{4}-\d\d-\d\dT[\d:.]+(\+00:00)?", "T", json.dumps(answer, sort_keys=True)
    )
    return json.loads(text)


def test_the_patched_answer_is_the_packages(mocker, databases):
    with the_package_as_released():
        unpatched = _run(mocker, databases)
    assert arax_xcrg_patches.stats() == {}
    patched = _run(mocker, databases)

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


def test_a_run_counts_the_time_in_each_replaced_function(mocker, databases):
    _run(mocker, databases)
    counts = arax_xcrg_patches.stats()

    assert set(counts) == {
        f"arax.xcrg.{label}.{kind}" for label in LABELS for kind in ("calls", "ms")
    }
    for label in LABELS:
        assert counts[f"arax.xcrg.{label}.calls"] > 0
        assert counts[f"arax.xcrg.{label}.ms"] >= 0
    arax_xcrg_patches.reset()
    assert arax_xcrg_patches.stats() == {}


def test_a_patched_run_leaves_the_retriever_answers_as_they_came(mocker, databases):
    """Shallow copies share objects with the Retriever answers; nothing the
    package does afterwards may change one in place."""
    kept = []

    async def lookup(ctx, progress, cache, query):
        response = Response.from_dict(_answer(query.to_dict()))
        kept.append((response, response.to_dict()))
        return 200, response

    mocker.patch.object(retriever, "_get_trapi_response_from_retriever", lookup)
    xcrg.run_query(
        query=_query(), config=_config(databases), reporter=xcrg.Stub_Reporter()
    )
    assert len(kept) > 1
    for response, before in kept:
        assert response.to_dict() == before


def _context(databases):
    from xcrg.context import Run_Context

    return Run_Context.new(
        query_id="t",
        query=xcrg.runner.Query.from_dict(_query()),
        config=_config(databases),
        reporter=xcrg.Stub_Reporter(),
    )


def _add_ngd_rows(databases, rows: dict) -> None:
    con = sqlite3.connect(databases[0])
    con.executemany(
        "INSERT INTO curie_ngd VALUES (?, ?)",
        [(curie, json.dumps(row)) for curie, row in rows.items()],
    )
    con.commit()
    con.close()


@pytest.mark.parametrize("pinned_first", [True, False])
def test_one_ngd_row_is_read_per_pair_the_pinned_nodes(databases, mocker, pinned_first):
    """Where both rows hold a pair's score, the score is the package's, and
    after the first pair only the pinned node's row is read."""
    pinned = "NCBIGene:50"
    answers = [f"CHEBI:{c}" for c in range(50, 56)]
    rows = {a: [[pinned, 0.1 * n, 3]] for n, a in enumerate(answers[:4], 1)}
    rows[answers[4]] = [["X:9", 0.5, 1]]  # a row, but no score with the pinned
    rows[pinned] = [[a, 0.1 * n, 3] for n, a in enumerate(answers[:4], 1)]
    _add_ngd_rows(databases, rows)
    ctx = _context(databases)
    pairs = [(pinned, a) if pinned_first else (a, pinned) for a in answers]

    ngd._NGD_NEIGHBOR_CACHE.clear()
    with the_package_as_released():
        both_rows = [ngd.get_ngd_score(ctx, *pair) for pair in pairs]
    ngd._NGD_NEIGHBOR_CACHE.clear()
    read = mocker.spy(ngd, "get_ngd_neighbors")
    one_row = [ngd.get_ngd_score(ctx, *pair) for pair in pairs]

    assert one_row == both_rows
    assert one_row[:4] == pytest.approx([0.1, 0.2, 0.3, 0.4])
    assert one_row[4:] == [None, None]
    assert read.call_count == len(pairs)
    # the first answer's, before the pinned node is known to be in every pair
    assert {call.args[2] for call in read.call_args_list} <= {pinned, answers[0]}
    assert [call.args[2] for call in read.call_args_list[1:]] == [pinned] * 5


@pytest.mark.parametrize("pinned_row", [[], None])
def test_the_other_row_is_read_when_the_pinned_nodes_is_empty(databases, pinned_row):
    """The database's asymmetry: a node with one PMID has an empty row, and
    the rows of the nodes it shares the PMID with hold its scores."""
    pinned, answers = "NCBIGene:70", ["CHEBI:70", "CHEBI:71", "CHEBI:72"]
    rows = {a: [[pinned, 0.1 * n, 3]] for n, a in enumerate(answers[:2], 1)}
    rows[answers[2]] = [["X:9", 0.5, 1]]
    if pinned_row is not None:
        rows[pinned] = pinned_row
    _add_ngd_rows(databases, rows)
    ctx = _context(databases)
    pairs = [(pinned, a) for a in answers] + [(a, pinned) for a in answers]

    ngd._NGD_NEIGHBOR_CACHE.clear()
    with the_package_as_released():
        both_rows = [ngd.get_ngd_score(ctx, *pair) for pair in pairs]
    ngd._NGD_NEIGHBOR_CACHE.clear()
    one_row = [ngd.get_ngd_score(ctx, *pair) for pair in pairs]

    assert one_row == both_rows
    assert one_row == pytest.approx([0.1, 0.2, None] * 2)


def test_a_score_missing_from_a_row_with_other_entries_is_not_found(databases):
    """The one difference from the package, which would go on to the
    answer's row, where this score is. The tier0-20260928 database has no
    such pair: there, a row that lacks a score is empty."""
    pinned, first, lopsided = "NCBIGene:60", "CHEBI:60", "CHEBI:61"
    _add_ngd_rows(
        databases,
        {
            pinned: [[first, 0.2, 3]],
            first: [[pinned, 0.2, 3]],
            lopsided: [[pinned, 0.7, 3]],
        },
    )
    ctx = _context(databases)
    pairs = [(first, pinned), (lopsided, pinned)]

    ngd._NGD_NEIGHBOR_CACHE.clear()
    with the_package_as_released():
        assert [ngd.get_ngd_score(ctx, *pair) for pair in pairs] == [0.2, 0.7]
    ngd._NGD_NEIGHBOR_CACHE.clear()
    assert [ngd.get_ngd_score(ctx, *pair) for pair in pairs] == [0.2, None]


def test_ngd_score_of_a_missing_or_repeated_node_is_none(databases):
    ctx = _context(databases)
    assert ngd.get_ngd_score(ctx, GENE, None) is None
    assert ngd.get_ngd_score(ctx, "", GENE) is None
    assert ngd.get_ngd_score(ctx, GENE, GENE) is None


def test_shared_publications_are_the_packages(databases):
    """The same PMIDs in the same order as the package's sets of strings give,
    whatever a row holds."""
    rng = random.Random(3)
    numbers = {
        "sorted": sorted(rng.sample(range(1, 5000), 2000)),
        "unsorted": rng.sample(range(1, 5000), 1500),
        "repeated": [rng.randrange(1, 300) for _ in range(900)],
        "few": [7, 4999, 12, 2**32 - 1],
        "largest": [2**32 - 1, 2**31, 9, 10, 100],
        "none": [],
    }
    rows = {name: struct.pack(f"<{len(n)}I", *n) for name, n in numbers.items()}
    rows["cut short"] = rows["sorted"][:-1]
    rows["text"] = "[1, 2, 3, 4]"
    rows["null"] = None
    con = sqlite3.connect(databases[1])
    con.executemany("INSERT INTO curie_to_pmids VALUES (?, ?)", rows.items())
    con.commit()
    con.close()
    ctx = _context(databases)
    curies = [*rows, "no such row", "", None]
    pairs = [(a, b) for a in curies for b in curies]

    pmid._PMID_CACHE.clear()
    with the_package_as_released():
        expected = [ngd.get_ngd_publications(ctx, *pair) for pair in pairs]
    pmid._PMID_CACHE.clear()

    assert [ngd.get_ngd_publications(ctx, *pair) for pair in pairs] == expected
    assert not pmid._PMID_CACHE  # none of it went through the package's sets
    assert max(len(found or ()) for found in expected) == 30
    assert ["PMID:4294967295"] in expected


def test_without_the_pmid_database_there_are_no_publications(databases, tmp_path):
    ctx = _context((databases[0], tmp_path / "missing.sqlite"))
    assert ngd.get_ngd_publications(ctx, GENE, "CHEBI:3") is None


def test_the_pmid_lists_kept_are_bounded(databases, mocker):
    mocker.patch.object(pmid, "_PMID_CACHE_MAX_ROWS", 3)
    ctx = _context(databases)
    for c in range(10):
        ngd.get_ngd_publications(ctx, GENE, f"CHEBI:{c}")
    kept = [curie for _file, curie in arax_xcrg_patches._pmids]
    assert kept == ["CHEBI:8", GENE, "CHEBI:9"]


def test_another_release_of_the_package_is_left_alone(mocker):
    mocker.patch.object(arax_xcrg_patches, "_installed", False)
    mocker.patch("shepherd_utils.arax_xcrg_patches.metadata.version", return_value="9")
    before = retriever._filter_inferred_response

    assert arax_xcrg_patches.install() is False
    assert retriever._filter_inferred_response is before


def test_the_patches_are_for_the_pinned_release():
    pins = [
        line.strip()
        for name in ("workers/arax/requirements.txt", "test-requirements.txt")
        for line in open(name)
        if line.startswith("catrax-xcrg")
    ]
    assert pins == [f"catrax-xcrg=={arax_xcrg_patches.PATCHED_VERSION}"] * 2
