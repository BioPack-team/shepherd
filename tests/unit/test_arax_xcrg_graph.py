"""The xCRG search graph (shepherd_utils/arax_xcrg_graph.py) and the narrowing
it pays for (shepherd_utils/arax_xcrg_candidates.py): the answer is the
package's own, from a fraction of the work.

The graph here is a gandalf graph like the one Retriever serves, and the
queries run against gandalf in process, so what the narrowed queries ask for is
answered by the same code that answers them in the system.
"""

import contextlib
import json
import random
import re
import sqlite3
import struct
from datetime import timedelta
from importlib.metadata import version
from pathlib import Path
from unittest import mock

import numpy as np
import pytest
import xcrg
from xcrg import ngd, pmid, ranking, retriever
from xcrg.runner import Response

from shepherd_utils import arax_xcrg_candidates, arax_xcrg_graph, arax_xcrg_patches

pytest.importorskip("gandalf", reason="the search graph is built from a gandalf graph")


def _builder():
    """scripts/build_arax_xcrg_graph.py, by path: another `scripts` package
    may be installed."""
    import importlib.util

    path = Path(__file__).resolve().parents[2] / "scripts" / "build_arax_xcrg_graph.py"
    spec = importlib.util.spec_from_file_location("build_arax_xcrg_graph", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


build = _builder()

GENE = "NCBIGene:9999"
# a gene the pinned one has no edges of its own to, reached through its
# subclass child
CHILD_GENE = "NCBIGene:9998"
CHEMICALS = [f"CHEBI:{n}" for n in range(1000)]
# the chemical a pinned-chemical query starts from
PINNED_CHEMICAL = "CHEBI:0"
GENES = [f"NCBIGene:{n}" for n in range(1000, 1800)]
ASPECTS = ["activity_or_abundance", "activity", "abundance", "expression", "synthesis"]
DIRECTIONS = ["increased", "decreased", "upregulated", "downregulated"]
KNOWLEDGE_LEVELS = [
    "knowledge_assertion",
    "logical_entailment",
    "prediction",
    "statistical_association",
    "observation",
    "text_co_occurrence",
]
AGENT_TYPES = [
    "manual_agent",
    "automated_agent",
    "computational_model",
    "text_mining_agent",
]


def _factors(count=40):
    """Transcription factors the package knows, so that its own list holds
    them."""
    import xcrg.constants
    from importlib import resources

    path = resources.files("xcrg.resources").joinpath(xcrg.constants.DEFAULT_TF_FILE)
    with path.open(encoding="utf-8") as file:
        every = json.load(file)["tf"]
    return [tf for tf in every if tf != xcrg.constants.TP53_CURIE][:count]


FACTORS = _factors()
# a factor's subclass child, which Retriever's subclass hop reaches
CHILD_FACTOR = "NCBIGene:9997"


def _edge(rng, subject, obj, aspect=None, direction=None, predicate=None, **extra):
    edge = {
        "subject": subject,
        "object": obj,
        "predicate": predicate or "biolink:affects",
        "primary_knowledge_source": "infores:ctd",
        "knowledge_level": rng.choice(KNOWLEDGE_LEVELS),
        "agent_type": rng.choice(AGENT_TYPES),
        "publications": [
            f"PMID:{rng.randrange(10**6)}" for _ in range(rng.randrange(4))
        ],
        "evidence_count": rng.randrange(9),
        **extra,
    }
    if rng.random() < 0.5:
        edge["has_confidence_score"] = round(rng.random() * rng.choice([1, 9, 90]), 3)
    if rng.random() < 0.3:
        edge["has_supporting_studies"] = {
            f"study{n}": {"has_study_results": [f"r{n}"] * rng.randrange(1, 4)}
            for n in range(rng.randrange(1, 3))
        }
    if aspect:
        edge["object_aspect_qualifier"] = aspect
    if direction:
        edge["object_direction_qualifier"] = direction
    return edge


def _world(tmp_path_factory):
    """A graph with the shape an MVP2 query walks: chemicals that affect
    transcription factors, factors that affect genes, direct chemical-gene
    edges, subclass children at each end, and edges a query does not match."""
    rng = random.Random("xcrg")
    directory = tmp_path_factory.mktemp("graph")
    nodes, edges = [], []

    def node(curie, categories):
        nodes.append({"id": curie, "name": curie, "category": categories})

    chemical = ["biolink:SmallMolecule", "biolink:ChemicalEntity"]
    for curie in CHEMICALS:
        node(curie, chemical)
    for curie in [GENE, CHILD_GENE, CHILD_FACTOR, *FACTORS, *GENES]:
        node(curie, ["biolink:Gene"])

    for factor in FACTORS:
        # the chemicals that affect this factor
        for curie in rng.sample(CHEMICALS, 120):
            edges.append(
                _edge(rng, curie, factor, rng.choice(ASPECTS), rng.choice(DIRECTIONS))
            )
        # and sometimes twice, with another qualifier pair
        for curie in rng.sample(CHEMICALS, 20):
            edges.append(_edge(rng, curie, factor, ASPECTS[0], DIRECTIONS[0]))
        # the genes this factor affects
        for direction in DIRECTIONS:
            if rng.random() < 0.6:
                edges.append(_edge(rng, factor, GENE, rng.choice(ASPECTS), direction))
        for curie in rng.sample(GENES, 120):
            edges.append(
                _edge(rng, factor, curie, rng.choice(ASPECTS), rng.choice(DIRECTIONS))
            )
        # what a query does not match: no qualifiers, another aspect, a
        # predicate outside the affects family, the wrong way round
        edges.append(_edge(rng, rng.choice(CHEMICALS), factor))
        edges.append(
            _edge(
                rng, rng.choice(CHEMICALS), factor, "molecular_interaction", "increased"
            )
        )
        edges.append(
            _edge(
                rng,
                rng.choice(CHEMICALS),
                factor,
                ASPECTS[0],
                DIRECTIONS[0],
                predicate="biolink:related_to",
            )
        )
        edges.append(
            _edge(rng, factor, rng.choice(CHEMICALS), ASPECTS[0], DIRECTIONS[0])
        )
        # and one it does: a descendant of affects
        edges.append(
            _edge(
                rng,
                rng.choice(CHEMICALS),
                factor,
                ASPECTS[0],
                DIRECTIONS[0],
                predicate="biolink:regulates",
            )
        )

    # the direct edges, which the narrowing leaves alone
    for curie in rng.sample(CHEMICALS, 40):
        edges.append(
            _edge(rng, curie, GENE, rng.choice(ASPECTS), rng.choice(DIRECTIONS))
        )

    # a subclass child of the pinned gene, with edges of its own
    edges.append(_edge(rng, CHILD_GENE, GENE, predicate="biolink:subclass_of"))
    for factor in FACTORS[:10]:
        edges.append(
            _edge(rng, factor, CHILD_GENE, rng.choice(ASPECTS), rng.choice(DIRECTIONS))
        )
    # a subclass child of a factor, likewise
    edges.append(_edge(rng, CHILD_FACTOR, FACTORS[0], predicate="biolink:subclass_of"))
    for curie in rng.sample(CHEMICALS, 30):
        edges.append(
            _edge(rng, curie, CHILD_FACTOR, rng.choice(ASPECTS), rng.choice(DIRECTIONS))
        )
    edges.append(_edge(rng, CHILD_FACTOR, GENE, ASPECTS[0], DIRECTIONS[0]))
    # and chemicals that are subclasses of other chemicals
    for child, parent in zip(CHEMICALS[1:20:2], CHEMICALS[2:21:2]):
        edges.append(_edge(rng, child, parent, predicate="biolink:subclass_of"))

    # the chemical a pinned-chemical query starts from
    for factor in FACTORS:
        for direction in DIRECTIONS:
            if rng.random() < 0.7:
                edges.append(
                    _edge(rng, PINNED_CHEMICAL, factor, rng.choice(ASPECTS), direction)
                )

    (directory / "nodes.jsonl").write_text(
        "\n".join(json.dumps(node) for node in nodes), encoding="utf-8"
    )
    for n, edge in enumerate(edges):
        edge["id"] = f"edge-{n}"
    (directory / "edges.jsonl").write_text(
        "\n".join(json.dumps(edge) for edge in edges), encoding="utf-8"
    )
    return directory, edges


@pytest.fixture(scope="session")
def world(tmp_path_factory):
    """The gandalf graph, and the search graph built from it."""
    from gandalf.loader import build_graph_from_jsonl

    directory, edges = _world(tmp_path_factory)
    graph = build_graph_from_jsonl(directory / "edges.jsonl", directory / "nodes.jsonl")
    mmap_dir = directory / "mmap"
    graph.save_mmap(mmap_dir)
    out = directory / "search"
    build.build(
        build.parse_args(
            ["--graph", str(mmap_dir), "--out", str(out), "--workers", "1"]
        ),
        bmt=build.make_toolkit(),
        part_edges=500,
    )
    return (
        build.load_graph(mmap_dir),
        arax_xcrg_graph.SearchGraph(str(out)),
        edges,
        mmap_dir,
    )


@pytest.fixture
def search_graph(world):
    return world[1]


@pytest.fixture(autouse=True)
def _fresh():
    """Each test starts with the package as it is released, and with nothing
    remembered from the last query."""
    arax_xcrg_candidates.reset()
    yield
    for module, name, original in arax_xcrg_candidates.replaced():
        setattr(module, name, original)
    arax_xcrg_candidates._installed = False
    arax_xcrg_candidates._replaced.clear()
    arax_xcrg_candidates._settings.clear()
    arax_xcrg_candidates.reset()
    arax_xcrg_graph._graphs.clear()


@pytest.fixture
def databases(tmp_path):
    """An NGD database that scores a tenth of the pairs, and the PMID database
    beside it."""
    rng = random.Random("ngd")
    rows: dict[str, list] = {}
    for curie in CHEMICALS + GENES:
        if rng.random() < 0.1:
            rows.setdefault(GENE, []).append([curie, round(rng.random(), 3), 3])
            rows.setdefault(PINNED_CHEMICAL, []).append(
                [curie, round(rng.random(), 3), 3]
            )
    ngd_path = tmp_path / "curie_ngd.sqlite"
    con = sqlite3.connect(ngd_path)
    con.execute("CREATE TABLE curie_ngd (curie TEXT PRIMARY KEY, ngd TEXT)")
    con.executemany(
        "INSERT INTO curie_ngd VALUES (?, ?)",
        [(curie, json.dumps(row)) for curie, row in rows.items()],
    )
    con.commit()
    con.close()
    pmid_path = tmp_path / "curie_to_pmids.sqlite"
    con = sqlite3.connect(pmid_path)
    con.execute("CREATE TABLE curie_to_pmids (curie TEXT PRIMARY KEY, pmids BLOB)")
    con.executemany(
        "INSERT INTO curie_to_pmids VALUES (?, ?)",
        [(curie, struct.pack("<4I", 1, 2, 3, 4)) for curie in [GENE] + CHEMICALS],
    )
    con.commit()
    con.close()
    return ngd_path, pmid_path


def _config(databases, **extra):
    ngd_path, pmid_path = databases
    return xcrg.Config(
        retriever_url="http://retriever.test/query",
        curie_ngd_db_file=ngd_path,
        curie_to_pmids_db_file=pmid_path,
        timeout=timedelta(seconds=300),
        tf_batch_size=200,
        **extra,
    )


def _query(aspect="activity_or_abundance", direction="increased", pinned=GENE):
    """An inferred MVP2 query, as ARAX's template builds it."""
    chemical = {"categories": ["biolink:ChemicalEntity"]}
    gene = {"categories": ["biolink:Gene"]}
    if pinned == GENE:
        gene["ids"] = [pinned]
    else:
        chemical["ids"] = [pinned]
    return {
        "message": {
            "query_graph": {
                "nodes": {"chem": chemical, "gene": gene},
                "edges": {
                    "t": {
                        "subject": "chem",
                        "object": "gene",
                        "predicates": ["biolink:affects"],
                        "knowledge_type": "inferred",
                        "constraints": {
                            "qualifiers": [
                                {
                                    "biolink:object_aspect_qualifier": aspect,
                                    "biolink:object_direction_qualifier": direction,
                                }
                            ]
                        },
                    }
                },
            }
        }
    }


class _Stream:
    """One streamed HTTP answer, as xcrg.retriever.process_http_response reads
    it."""

    def __init__(self, body: bytes):
        self.status_code = 200
        self.is_error = False
        self.headers = {"Content-Length": str(len(body))}
        self.num_bytes_downloaded = len(body)
        self._body = body

    async def aiter_bytes(self):
        yield self._body

    def raise_for_status(self):
        pass


@contextlib.contextmanager
def _gandalf(world, sent=None, release=None):
    """Retriever, answering from the gandalf graph in this process. The stand-in
    goes in at the HTTP call, so every line of the package's own runs."""
    from gandalf.search.lookup import lookup

    graph = world[0]
    bmt = build.make_toolkit()

    def answer(body: dict) -> bytes:
        if sent is not None:
            sent.append(body)
        parameters = body.get("parameters") or {}
        response = lookup(
            graph,
            body,
            bmt=bmt,
            subclass=parameters.get("subclass", True),
            subclass_depth=parameters.get("subclass_depth", 1),
            subclass_qnodes=parameters.get("subclass_qnodes"),
        )
        response.setdefault("status", "Success")
        response.setdefault("schema_version", "2.0.0")
        if release:
            response["data_release_versions"] = {"translator_kg": release}
        # Retriever echoes the parameters it was given
        response["parameters"] = parameters
        return json.dumps(response).encode()

    class _Client:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        def stream(self, method, url, json=None):
            body = answer(json)

            @contextlib.asynccontextmanager
            async def streaming():
                yield _Stream(body)

            return streaming()

    with mock.patch.object(retriever.httpx, "AsyncClient", _Client):
        yield


def _run(world, databases, query=None, sent=None, release=None, **config):
    ngd._NGD_NEIGHBOR_CACHE.clear()
    pmid._PMID_CACHE.clear()
    with _gandalf(world, sent, release):
        answer = xcrg.run_query(
            query=query or _query(),
            config=_config(databases, **config),
            reporter=xcrg.Stub_Reporter(),
        )
    # the NGD edges carry the time they were made
    text = re.sub(
        r"\d{4}-\d\d-\d\dT[\d:.]+(\+00:00)?", "T", json.dumps(answer, sort_keys=True)
    )
    return json.loads(text)


def _bound(result, qid="chem") -> str:
    binding = result["node_bindings"][qid]
    return binding["ids"][0] if isinstance(binding, dict) else binding[0]["id"]


def _answers(response, qid="chem") -> list[str]:
    return [_bound(result, qid) for result in response["message"]["results"]]


def _install(search_graph, limit=500):
    directory = search_graph.directory
    arax_xcrg_graph._graphs[directory] = search_graph
    assert arax_xcrg_candidates.install(directory, limit)


# --------------------------------------------------------------- the scores


def _package_score(edge: dict) -> float:
    """What the package scores an edge, from the edge as Retriever serves
    it."""
    from gandalf.normalize import normalize_edge
    from translator_tom import Edge

    normalized = normalize_edge(edge)
    normalized.pop("id", None)
    # as the loader stores them (gandalf.trapi.prune_retrieval_sources)
    for source in normalized["sources"]:
        if not source["upstream_resource_ids"]:
            source.pop("upstream_resource_ids")
    for empty in [key for key in ("qualifiers", "attributes") if not normalized[key]]:
        normalized.pop(empty)
    statement = ranking.get_qualified_stmt(Edge.from_dict(normalized))
    return float(ranking.Custom_Ranker().score_qualified_stmt(statement))


def test_the_search_graph_scores_each_edge_as_the_package_does(world):
    _graph, search, edges, _dir = world
    qualified = [
        edge
        for edge in edges
        if edge.get("object_aspect_qualifier") in ASPECTS
        and edge.get("object_direction_qualifier") in DIRECTIONS
        and edge["predicate"] in ("biolink:affects", "biolink:regulates")
    ]
    assert len(qualified) > 1000
    assert search.meta["qualified_edges"] == len(qualified)

    # one edge of each distinct statement, which is what the score depends on
    seen, checked = set(), 0
    for edge in qualified:
        key = (
            len(edge["publications"]),
            edge["evidence_count"],
            edge.get("has_confidence_score"),
            edge["knowledge_level"],
            edge["agent_type"],
            json.dumps(edge.get("has_supporting_studies"), sort_keys=True),
        )
        if key in seen:
            continue
        seen.add(key)
        checked += 1
        subject = search.index(edge["subject"])
        start, end = search.offsets[subject], search.offsets[subject + 1]
        obj = search.index(edge["object"])
        aspect = arax_xcrg_graph.bits_of(
            search.meta["qualifiers"]["aspects"], [edge["object_aspect_qualifier"]]
        )
        direction = arax_xcrg_graph.bits_of(
            search.meta["qualifiers"]["directions"],
            [edge["object_direction_qualifier"]],
        )
        found = [
            float(search.scores[slot])
            for slot in range(start, end)
            if search.targets[slot] == obj
            and search.aspect[slot] == aspect
            and search.direction[slot] == direction
        ]
        assert (
            found
        ), f"{edge['subject']} -> {edge['object']} is not in the search graph"
        expected = _package_score(edge)
        assert any(score == pytest.approx(expected, rel=1e-6) for score in found), (
            edge,
            found,
            expected,
        )
    assert checked > 100


def test_a_composite_edges_score_is_the_packages(search_graph):
    """What Retriever binds in place of an edge that ends at a subclass child
    of a pinned node (gandalf.search.lookup._inferred_edge)."""
    assert search_graph.composite_score == pytest.approx(
        _package_score(
            {
                "subject": "a",
                "object": "b",
                "predicate": "biolink:affects",
                "primary_knowledge_source": "infores:x",
                "knowledge_level": "logical_entailment",
                "agent_type": "automated_agent",
            }
        )
    )
    assert search_graph.ngd_score_factor == 10000
    assert search_graph.package_version == version("catrax-xcrg")


# ----------------------------------------------------------- the candidates


def _candidates(search_graph, limit=500, **extra):
    options = dict(
        pinned=GENE,
        pinned_is_subject=False,
        aspect="activity_or_abundance",
        direction="increased",
        answer_categories=["biolink:ChemicalEntity"],
        factor_curies=FACTORS + ["NCBIGene:404"],
        limit=limit,
    )
    options.update(extra)
    return arax_xcrg_graph.candidates(search_graph, **options)


def test_the_candidates_are_every_chemical_the_two_hop_queries_answer_with(
    world, databases, search_graph
):
    """Nothing the package's own queries find is missing from the search
    graph's candidates."""
    sent = []
    every = _run(world, databases, sent=sent, max_results=100_000)
    found = _candidates(search_graph, limit=100_000)

    assert len(every["message"]["results"]) > 500
    assert not set(_answers(every)) - set(found.curies) - _direct(world, sent)


def _direct(world, sent) -> set:
    """The chemicals the direct (one-hop) query answered with, which the
    narrowing keeps whatever their score."""
    from gandalf.search.lookup import lookup

    one_hop = next(
        body for body in sent if "e0" not in body["message"]["query_graph"]["edges"]
    )
    response = lookup(world[0], one_hop, bmt=build.make_toolkit())
    return {_bound(result) for result in response["message"]["results"]}


def test_the_candidates_are_narrowed_only_when_there_is_something_to_narrow(
    search_graph,
):
    many = _candidates(search_graph, limit=500)
    assert many.narrowed
    assert many.considered > 500
    assert 500 <= many.kept < many.considered

    everything = _candidates(search_graph, limit=100_000)
    assert not everything.narrowed
    assert everything.kept == everything.considered

    unknown = _candidates(search_graph, pinned="CHEBI:404040")
    assert not unknown.narrowed and "not in the search graph" in unknown.reason
    assert not _candidates(search_graph, direction="sideways").narrowed
    assert not _candidates(search_graph, aspect="molecular_interaction").narrowed
    assert not _candidates(search_graph, factor_curies=["NCBIGene:404"]).narrowed
    # a category the answers do not have
    assert not _candidates(search_graph, answer_categories=["biolink:Protein"]).narrowed


def test_the_kept_candidates_reach_past_the_limit_by_the_ngd_margin(search_graph):
    """Every candidate left out scores below every one kept, by more than the
    NGD term the search graph does not know."""
    found = _candidates(search_graph, limit=500)
    assert found.kept > 500
    assert found.cut > 0

    scored = _scores(search_graph)
    kept = [scored[curie] for curie in found.curies]
    left = [score for curie, score in scored.items() if curie not in set(found.curies)]
    assert min(kept) >= found.cut - search_graph.ngd_score_factor
    assert max(left) < found.cut - search_graph.ngd_score_factor
    # and the ones kept are the best ones
    assert min(kept) >= max(left)


def _scores(search_graph) -> dict:
    """Every candidate's score, by walking the paths in Python."""
    graph = search_graph
    aspect = graph.aspect_bits["activity_or_abundance"]
    factors = {graph.index(curie) for curie in FACTORS} - {None}
    children = {
        child: factor
        for factor in factors
        for child in graph.children(factor).tolist()
        if child not in factors
    }
    pinned = graph.index(GENE)
    pinned_nodes = {pinned: False}
    for child in graph.children(pinned).tolist():
        pinned_nodes[child] = True

    def edges_of(node, incoming, direction):
        offsets, others, scores, aspects, directions = graph.side(incoming)
        for slot in range(offsets[node], offsets[node + 1]):
            if not (aspects[slot] & aspect and directions[slot] & direction):
                continue
            yield int(others[slot]), float(scores[slot])

    support: dict[int, float] = {}
    for e0, e1 in arax_xcrg_graph.TEMPLATES["increased"]:
        # the pinned gene's own hop is e1, and e0 reaches the candidates
        near_bits = graph.direction_bits[e1]
        far_bits = graph.direction_bits[e0]
        reached: dict[int, float] = {}
        for node, is_child in pinned_nodes.items():
            for middle, score in edges_of(node, True, near_bits):
                if middle not in factors and middle not in children:
                    continue
                composite = is_child or middle in children
                reached[middle] = reached.get(middle, 0.0) + (
                    graph.composite_score if composite else score
                )
        for middle, near_score in reached.items():
            seen = set()
            for candidate, score in edges_of(middle, True, far_bits):
                if (
                    "biolink:ChemicalEntity"
                    not in graph.category_sets[graph.category_set[candidate]]
                ):
                    continue
                composite = middle in children
                support[candidate] = support.get(candidate, 0.0) + (
                    graph.composite_score if composite else score
                )
                if candidate not in seen:
                    seen.add(candidate)
                    support[candidate] = support[candidate] + near_score
    return {graph.curie(node): score * 0.5 for node, score in support.items()}


def test_the_candidates_scores_are_the_paths_walked_one_by_one(search_graph):
    found = _candidates(search_graph, limit=100_000)
    expected = _scores(search_graph)

    assert set(found.curies) == set(expected)
    assert [expected[curie] for curie in found.curies] == sorted(
        expected.values(), reverse=True
    )


# --------------------------------------------------------- the whole answer


@pytest.mark.parametrize("direction", ["increased", "decreased"])
def test_the_narrowed_answer_is_the_packages(world, databases, direction):
    query = _query(direction=direction)
    whole = _run(world, databases, query=query)

    _install(world[1], limit=500)
    sent = []
    narrowed = _run(world, databases, query=query, sent=sent)

    assert len(whole["message"]["results"]) == 500
    assert narrowed == whole
    stats = arax_xcrg_candidates.stats()
    assert stats["arax.xcrg.candidates.narrowed"]
    assert stats["arax.xcrg.candidates.kept"] < stats["arax.xcrg.candidates.considered"]
    # the two-hop queries went out with the answers pinned, and the direct one
    # did not
    two_hop = [body for body in sent if "e0" in body["message"]["query_graph"]["edges"]]
    direct = [
        body for body in sent if "e0" not in body["message"]["query_graph"]["edges"]
    ]
    # the package's own list of 486 factors, in batches of 200, twice over
    assert len(two_hop) == 6 and len(direct) == 1
    assert not direct[0]["message"]["query_graph"]["nodes"]["chem"].get("ids")
    for body in two_hop:
        pinned = body["message"]["query_graph"]["nodes"]["chem"]["ids"]
        assert len(pinned) == stats["arax.xcrg.candidates.pinned"]
        # and leaving the candidates' own subclass children to Retriever's
        # pinned nodes
        assert body["parameters"]["subclass_qnodes"] == ["gene", "tf"]


def test_the_narrowed_answer_is_the_packages_for_a_pinned_chemical(world, databases):
    query = _query(pinned=PINNED_CHEMICAL)
    whole = _run(world, databases, query=query)

    _install(world[1], limit=500)
    narrowed = _run(world, databases, query=query)

    assert len(whole["message"]["results"]) == 500
    assert narrowed == whole
    assert arax_xcrg_candidates.stats()["arax.xcrg.candidates.narrowed"]


def test_the_answer_is_the_packages_with_the_patches_as_the_worker_runs_them(
    world, databases
):
    whole = _run(world, databases)
    assert arax_xcrg_patches.install()
    arax_xcrg_patches.reset()
    _install(world[1], limit=500)

    assert _run(world, databases) == whole


def test_a_query_the_search_graph_cannot_narrow_is_answered_as_it_is(world, databases):
    """A pinned node the search graph does not hold: the package's own
    queries go out untouched."""
    query = _query()
    query["message"]["query_graph"]["nodes"]["gene"]["ids"] = ["NCBIGene:404040"]
    whole = _run(world, databases, query=query)

    _install(world[1], limit=500)
    sent = []
    narrowed = _run(world, databases, query=query, sent=sent)

    assert narrowed == whole
    assert not arax_xcrg_candidates.stats()["arax.xcrg.candidates.narrowed"]
    for body in sent:
        assert not body["message"]["query_graph"]["nodes"]["chem"].get("ids")


def test_a_query_answered_from_another_release_is_not_narrowed(
    world, databases, caplog
):
    """A search graph built from another knowledge graph scores the wrong
    edges, so the package's own queries go out instead."""
    _install(world[1], limit=500)
    with mock.patch.object(world[1], "release", "tier0-20260928"):
        sent = []
        answer = _run(world, databases, sent=sent, release="tier0-20270101")

    assert len(answer["message"]["results"]) == 500
    assert "not narrowed until it is built again" in caplog.text
    for body in sent:
        assert not body["message"]["query_graph"]["nodes"]["chem"].get("ids")
    stats = arax_xcrg_candidates.stats()
    assert not stats["arax.xcrg.candidates.narrowed"]
    assert "tier0-20270101" in stats["arax.xcrg.candidates.reason"]


def test_a_query_answered_from_the_same_release_is_narrowed(world, databases):
    _install(world[1], limit=500)
    with mock.patch.object(world[1], "release", "tier0-20260928"):
        _run(world, databases, release="tier0-20260928")
    assert arax_xcrg_candidates.stats()["arax.xcrg.candidates.narrowed"]


def test_the_candidates_subclass_children_are_counted(world, databases):
    """The world holds chemicals that are subclasses of other chemicals, both
    with paths of their own: the ones whose answer would change if Retriever
    expanded the node the narrowing pins."""
    graph = world[1]
    found = _candidates(graph, limit=500)
    assert arax_xcrg_candidates._foldable(graph, found.curies) > 0

    _install(graph, limit=500)
    _run(world, databases)
    # Retriever echoed subclass_qnodes, so it did not expand them
    assert (
        arax_xcrg_candidates.stats().get("arax.xcrg.candidates.unexpanded_children", 0)
        == 0
    )


def test_an_edge_the_package_cannot_score_is_counted_and_scored_without_it(world):
    """catrax-xcrg 1.0.1.dev2 raises on a knowledge level or agent type its own
    enums do not hold, so a query that meets such an edge fails today."""
    scorer = build.Scorer.__new__(build.Scorer)
    from xcrg import ranking

    scorer.ranker = ranking.Custom_Ranker()
    scorer.statement = ranking.Qualified_Statement
    scorer.cache = {}
    scorer.unscorable = 0

    # not_provided is what gandalf's loader stores for an edge with no agent
    # type of its own, and the package's Agent_Type has no such member
    known = scorer.score_of((1, 2, 3, 0.5, "knowledge_assertion", "manual_agent"))
    unknown = scorer.score_of((1, 2, 3, 0.5, "knowledge_assertion", "not_provided"))
    assert scorer.unscorable == 1
    assert 0 < unknown < known
    # and the same statement is scored once
    scorer.score_of((1, 2, 3, 0.5, "knowledge_assertion", "not_provided"))
    assert scorer.unscorable == 1
    assert scorer.score_of((1, 2, 3, 0.5, "made_up", "made_up")) > 0
    assert scorer.unscorable == 2


def test_nothing_is_narrowed_without_a_search_graph(tmp_path):
    assert not arax_xcrg_candidates.install(str(tmp_path / "nowhere"), 2000)
    assert not arax_xcrg_candidates.replaced()
    assert arax_xcrg_candidates.stats() == {}


def test_a_search_graph_scored_by_another_version_is_not_used(world, caplog):
    graph = world[1]
    with mock.patch.object(graph, "package_version", "0.0.1"):
        arax_xcrg_graph._graphs[graph.directory] = graph
        assert not arax_xcrg_candidates.install(graph.directory, 2000)
    assert "build it again" in caplog.text
    assert not arax_xcrg_candidates.replaced()


def test_a_graph_release_of_its_own_is_reported(search_graph):
    assert arax_xcrg_graph.other_release(search_graph, {}) is None
    with mock.patch.object(search_graph, "release", "tier0-20260928"):
        answer = {"data_release_versions": {"translator_kg": "tier0-20260928"}}
        assert arax_xcrg_graph.other_release(search_graph, answer) is None
        answer = {"data_release_versions": {"translator_kg": "tier0-20270101"}}
        assert arax_xcrg_graph.other_release(search_graph, answer) == "tier0-20270101"


def test_the_search_graphs_files_are_read_through_and_checked(search_graph, tmp_path):
    assert arax_xcrg_graph.is_present(search_graph.directory)
    assert not arax_xcrg_graph.is_present(str(tmp_path))
    assert not arax_xcrg_graph.is_present("")
    assert arax_xcrg_graph.open_graph(str(tmp_path)) is None
    read = search_graph.read_through()
    assert read == sum(
        (Path(search_graph.directory) / name).stat().st_size
        for name in arax_xcrg_graph.FILES
    )

    meta = json.loads((Path(search_graph.directory) / "meta.json").read_text())
    meta["version"] = arax_xcrg_graph.VERSION + 1
    (tmp_path / "meta.json").write_text(json.dumps(meta))
    with pytest.raises(ValueError, match="Build it again"):
        arax_xcrg_graph.SearchGraph(str(tmp_path))


def test_the_builder_will_not_overwrite_a_search_graph(world, tmp_path):
    graph = world[1]
    args = build.parse_args(
        ["--graph", "nowhere", "--out", graph.directory, "--workers", "1"]
    )
    with pytest.raises(SystemExit, match="exists"):
        build.build(args)


def test_a_build_from_other_files_is_refused(world, tmp_path):
    """The parts a run leaves behind are used by the next one, and only if it
    is building the same thing."""
    mmap_dir = world[3]
    (tmp_path / "work" / "prepared.json").parent.mkdir(parents=True)
    (tmp_path / "work" / "prepared.json").write_text("{}")
    args = build.parse_args(
        [
            "--graph",
            str(mmap_dir),
            "--out",
            str(tmp_path / "out"),
            "--work",
            str(tmp_path / "work"),
        ]
    )
    with pytest.raises(SystemExit, match="holds a build from other files"):
        build.build(args, bmt=build.make_toolkit())
    assert not (tmp_path / "out").exists()
