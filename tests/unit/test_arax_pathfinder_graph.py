"""ARAX's pathfinder over a graph scored beforehand
(scripts/build_arax_pathfinder_graph.py, shepherd_utils/arax_pathfinder_graph.py)
gives what catrax-pathfinder gives when it asks gandalf and scores per query."""

import argparse
import asyncio
import json
import logging
import random
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pytest

pytest.importorskip("gandalf")

# test_arax_pathfinder puts stand-ins in their place; these tests need the
# package itself.
for _name in [n for n in sys.modules if n.split(".")[0] == "pathfinder"]:
    if getattr(sys.modules[_name], "__file__", None) is None:
        del sys.modules[_name]

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import build_arax_pathfinder_graph as builder  # noqa: E402
import requests  # noqa: E402
from gandalf import CSRGraph, lookup  # noqa: E402
from gandalf.loader import build_graph_from_jsonl  # noqa: E402
from pathfinder.core import BidirectionalPathFinder as bidirectional  # noqa: E402
from pathfinder.core.repo.repo_factory import get_repo  # noqa: E402
from pathfinder.Pathfinder import Pathfinder  # noqa: E402

from shepherd_utils import arax_pathfinder_graph as search_graph  # noqa: E402

NODES = 400
MAX_DEGREE = 120
CATEGORIES = [
    ["biolink:Gene", "biolink:NamedThing"],
    ["biolink:NamedThing", "biolink:ChemicalEntity", "biolink:SmallMolecule"],
    ["biolink:Disease"],  # not listed as a NamedThing, so never a neighbour
    ["biolink:PhenotypicFeature", "biolink:NamedThing"],
    ["biolink:NotInTheModel", "biolink:NamedThing"],
]
PREDICATES = [
    "biolink:affects",
    "biolink:treats",
    "biolink:interacts_with",
    "biolink:gene_associated_with_condition",
    "biolink:subclass_of",
    "biolink:not_in_the_model",
]


class Bmt:
    """As much of the Biolink toolkit as these lookups use."""

    def get_descendants(self, name, **_):
        below = {
            "biolink:NamedThing": [c for cs in CATEGORIES for c in cs],
            "biolink:ChemicalEntity": ["biolink:SmallMolecule"],
        }
        return [name, *below.get(name, [])]


def _write_kgx(directory, rng):
    hubs = [f"HUB:{n}" for n in range(3)]
    ids = [f"X.{rng.choice('ab')}:{n}" for n in range(NODES)] + hubs
    with open(directory / "nodes.jsonl", "w") as file:
        for n, curie in enumerate(ids):
            node = {
                "id": curie,
                "name": f"Name {n}é",
                "category": rng.choice(CATEGORIES),
            }
            if rng.random() < 0.9:
                node["information_content"] = rng.choice([50, 68.9, 69, 80, 95, 100])
            file.write(json.dumps(node) + "\n")
    pairs = [(rng.choice(ids), rng.choice(ids)) for _ in range(9000)]
    pairs += [(hub, rng.choice(ids)) for hub in hubs for _ in range(150)]
    pairs += [(curie, curie) for curie in ids[:20]]
    # Several edges of a pair, in both directions
    pairs += [(b, a) for a, b in pairs[:600]] + pairs[:300]
    with open(directory / "edges.jsonl", "w") as file:
        for n, (subject, object_) in enumerate(pairs):
            edge = {
                "id": f"e{n}",
                "subject": subject,
                "object": object_,
                "predicate": rng.choice(PREDICATES),
                "sources": [
                    {
                        "resource_id": "infores:made-up",
                        "resource_role": "primary_knowledge_source",
                    }
                ],
                "knowledge_level": "knowledge_assertion",
                "agent_type": "manual_agent",
            }
            file.write(json.dumps(edge) + "\n")
    return ids


def _write_databases(directory, ids, rng):
    ngd, degrees = directory / "ngd.sqlite", directory / "degrees.sqlite"
    con = sqlite3.connect(ngd)
    con.execute(
        "CREATE TABLE curie_ngd (curie TEXT PRIMARY KEY, ngd TEXT, pmid_length INTEGER)"
    )
    for curie in [*rng.sample(ids, 300), "NOT:IN_THE_GRAPH"]:
        near = rng.sample(ids, rng.choice([0, 5, 200]))
        # Not the same score in both nodes' rows
        row = [[n, rng.random(), 3] for n in near]
        length = rng.choice([1, 7, 4000])
        con.execute(
            "INSERT INTO curie_ngd VALUES (?,?,?)", (curie, json.dumps(row), length)
        )
    con.commit()
    con.close()
    from importlib.resources import files

    path = files("pathfinder.resources") / "node_degree_category_by_indices.pkl"
    import pickle

    known = list(pickle.loads(path.read_bytes()))
    con = sqlite3.connect(degrees)
    con.execute("CREATE TABLE neighbors (id TEXT PRIMARY KEY, neighbor_counts TEXT)")
    for curie in [*ids, "NOT:IN_THE_GRAPH"]:
        counts = {c: rng.randrange(1, 900) for c in rng.sample(known, 9)}
        counts |= {"biolink:NamedThing": rng.randrange(1, 5000), "biolink:Other": 4}
        con.execute("INSERT INTO neighbors VALUES (?,?)", (curie, json.dumps(counts)))
    con.commit()
    con.close()
    return ngd, degrees


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    """A made-up knowledge graph in gandalf's format, the two databases, and
    the search graph built from them."""
    directory = tmp_path_factory.mktemp("world")
    rng = random.Random(5)
    ids = _write_kgx(directory, rng)
    graph = build_graph_from_jsonl(
        str(directory / "edges.jsonl"), str(directory / "nodes.jsonl")
    )
    graph.save_mmap(directory / "gandalf")
    ngd, degrees = _write_databases(directory, ids, rng)
    args = argparse.Namespace(
        graph=directory / "gandalf",
        ngd=ngd,
        degrees=degrees,
        out=directory / "search",
        work=directory / "work",
        workers=1,
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(builder, "MAX_NODE_DEGREE", MAX_DEGREE)
        builder.build(args, bmt=Bmt(), part_edges=2500)
    return argparse.Namespace(
        ids=ids,
        args=args,
        gandalf=CSRGraph.load_mmap(directory / "gandalf"),
        graph=search_graph.SearchGraph(str(args.out)),
    )


@pytest.fixture
def retriever(world, monkeypatch):
    """Retriever's answers, from gandalf in this process, to the package's
    requests."""

    class Response:
        text = ""

        def __init__(self, body):
            self.body = body

        def raise_for_status(self):
            pass

        def json(self):
            return self.body

    def post(url, json, **_):
        parameters = json["parameters"]
        response = lookup(
            world.gandalf,
            json,
            bmt=Bmt(),
            subclass=parameters["subclass"],
            dehydrated=parameters.get("dehydrated", False),
            filter_config=parameters.get("filter_config"),
            pairs=parameters.get("pairs"),
            exclude_results=parameters.get("exclude_results", False),
        )
        return Response(response)

    monkeypatch.setattr(requests, "post", post)
    return post


def _package_repo(world):
    args = world.args
    return get_repo(
        "retriever:http://r",
        f"sqlite:{args.ngd}",
        f"sqlite:{args.degrees}",
        MAX_DEGREE,
        "t",
    )


def test_every_nodes_neighbours_are_the_packages(world, retriever):
    repo, graph = _package_repo(world), world.graph
    assert len(graph) == len(world.ids)
    seen = 0
    for curie in world.ids:
        edges, _ = repo.get_edges(curie)
        node = graph.index(curie)
        slots = slice(graph.offsets[node], graph.offsets[node + 1])
        near = graph.neighbors[slots].tolist()
        assert [graph.curie(n) for n in near] == [e.target.id for e in edges]
        ours = graph.weights[slots]
        assert ours.tolist() == [np.float32(e.compute_weight()) for e in edges]
        for n, edge in zip(near, edges):
            assert graph.name(n) == edge.target.name
            assert graph.category_names[graph.categories[n]] == edge.target.category
        seen += len(near)
    assert seen == len(graph.neighbors) > 5000
    # The filters were in play: neighbours left out for each reason
    everywhere = set(graph.neighbors.tolist())
    assert not everywhere & {graph.index(f"HUB:{n}") for n in range(3)}
    assert len(everywhere) < 0.8 * len(world.ids)


class _InThisProcess:
    """The executor the package runs its two search sides in."""

    def __init__(self, **_):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def submit(self, function, *args):
        value = function(*args)
        return argparse.Namespace(result=lambda: value)


def _package_paths(world, source, target, categories, curies, synonyms, monkeypatch):
    args = world.args
    monkeypatch.setattr(bidirectional, "ProcessPoolExecutor", _InThisProcess)
    monkeypatch.setattr(
        bidirectional, "child_bootstrap", lambda _: (bidirectional.tracer, None)
    )
    finder = bidirectional.BidirectionalPathFinder(
        "retriever:http://r",
        f"sqlite:{args.ngd}",
        f"sqlite:{args.degrees}",
        search_graph.TOP_K,
        MAX_DEGREE,
        logging.getLogger("test"),
        "t",
    )
    paths, _ = finder.find_all_paths(source, target, 4)
    package = Pathfinder("", "", "", curies, synonyms, logging.getLogger("test"), "t")
    kept = package.remove_block_list(paths, 4)
    if categories:
        kept = package.filter_with_constraint(kept, categories)
    return paths, [
        (tuple(n.id for n in path.node_list()), path.compute_weight()) for path in kept
    ]


EVERYTHING = {c for cs in CATEGORIES for c in cs}


def _linked(graph):
    """Two nodes with an edge between them and a neighbour in common."""

    def near(node):
        return set(graph.neighbors[graph.offsets[node] : graph.offsets[node + 1]])

    for a in range(len(graph)):
        for b in near(a) - {a}:
            if a in near(b) and near(a) & near(b) - {a, b}:
                return graph.curie(a), graph.curie(b)


@pytest.mark.parametrize(
    "ends, categories",
    [((0, 1), EVERYTHING), ((5, 9), EVERYTHING), ((-1, 7), EVERYTHING)]
    + [((2, 11), {"biolink:Gene"}), (None, set())],
)
def test_a_search_finds_the_packages_paths(
    world, retriever, monkeypatch, ends, categories
):
    rng = random.Random(8)
    graph = world.graph
    source, target = (world.ids[n] for n in ends) if ends else _linked(graph)
    blocked = set(rng.sample(world.ids, 25)) - {source, target}
    synonyms = {graph.name(graph.index(c)).lower() for c in rng.sample(world.ids, 25)}
    _, package = _package_paths(
        world, source, target, categories, blocked, synonyms, monkeypatch
    )

    def ours(limit):
        nodes = graph.index(source), graph.index(target)
        found, _ = search_graph.search(
            graph, *nodes, categories, blocked, synonyms, limit
        )
        return [(tuple(map(graph.curie, path)), score) for path, score in found]

    everything = ours(10**9)
    found, expected = dict(everything), dict(package)
    assert len(found) == len(everything)
    assert [score for _, score in everything] == sorted(found.values(), reverse=True)

    # A path of four edges is joined at its middle only.
    long = {path for path in expected if len(path) == 5}
    assert len(long) > 50
    assert {path for path in found if len(path) == 5} == long
    for path in long:
        assert found[path] == pytest.approx(expected[path], rel=1e-6)
    # A shorter one can be joined at each of its nodes, where its edges may
    # have been scored from their other ends (this NGD database is not
    # symmetric), and the category is looked for at that node. The package
    # keeps the path it happens to join first; the search, the best.
    short = {path for path in expected if len(path) < 5}
    assert short <= set(found)
    if categories in (EVERYTHING, set()):
        assert short | long == set(found)
    for path in short:
        assert found[path] >= expected[path] * (1 - 1e-6)
    if not categories:
        assert {len(path) for path in short} == {2, 3, 4}

    for limit in (1, 10, 60):
        assert ours(limit) == everything[:limit]


@pytest.fixture
def worker(world, retriever, monkeypatch):
    """The worker, with Retriever's lookups and rehydration from gandalf in
    this process."""
    from gandalf import enrich_knowledge_graph
    from workers.arax_pathfinder import worker

    calls = []

    class Client:
        def __init__(self, **_):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def post(self, url, json=None, content=None, headers=None):
            query = json or worker.orjson.loads(content)
            calls.append((url, query))
            if url == worker.settings.kg_rehydrate_url:
                body = enrich_knowledge_graph(query, world.gandalf)
            else:
                body = retriever(url, query).json()
            return argparse.Namespace(
                raise_for_status=lambda: None,
                json=lambda: body,
                content=worker.orjson.dumps(body),
            )

    monkeypatch.setattr(worker.httpx, "Client", Client)
    monkeypatch.setattr(worker, "Pathfinder", Pathfinder)
    monkeypatch.setattr(worker, "get_descendants", lambda _: EVERYTHING)
    monkeypatch.setattr(worker, "get_blocked_list", lambda _: (set(), set()))
    worker.calls = calls
    yield worker
    del worker.calls


def _analyses(result, aux_graphs):
    return [
        (sorted(aux_graphs[a["path_bindings"]["p0"][0]["id"]]["edges"]), a["score"])
        for a in result["analyses"]
    ]


def test_the_workers_two_routes_give_the_same_answer(world, worker, monkeypatch):
    ends = (world.ids[0], world.ids[1]), ("a", "b")
    log = logging.getLogger("test")
    # Every path, so that a tie at the cut can't tell them apart
    monkeypatch.setattr(worker, "MAX_PATHFINDER_PATHS", 10**6)
    ours = worker.search_scored_graph(
        world.graph, *ends, ["biolink:NamedThing"], 30, log
    )
    (url, query), *others = worker.calls
    assert url == worker.settings.sync_kg_retrieval_url and not others
    assert query["parameters"]["exclude_results"] is True

    monkeypatch.setattr(bidirectional, "ProcessPoolExecutor", _InThisProcess)
    monkeypatch.setattr(
        bidirectional, "child_bootstrap", lambda _: (bidirectional.tracer, None)
    )
    paths = str(world.args.ngd), str(world.args.degrees)
    monkeypatch.setattr(worker, "arax_pathfinder_sqlite_paths", lambda: paths)
    monkeypatch.setattr(worker.arax_pathfinder_patches, "install", lambda: False)
    monkeypatch.setattr(worker, "NODE_DEGREE_THRESHOLD", MAX_DEGREE)
    package = worker.search_with_package(*ends, ["biolink:NamedThing"], log)

    # By their edges: the scores and so the order are compared above
    found, expected = _analyses(*ours[:2]), _analyses(*package[:2])
    assert len(expected) > 500
    assert sorted(e for e, _ in found) == sorted(e for e, _ in expected)
    scores = [score for _, score in found]
    assert scores == sorted(scores, reverse=True)
    strip = {"analyses": None}
    assert ours[0] | strip == package[0] | strip
    assert ours[2]["nodes"].keys() == package[2]["nodes"].keys()
    assert ours[2]["edges"].keys() == package[2]["edges"].keys()
    for edge_id, edge in ours[2]["edges"].items():
        assert edge == package[2]["edges"][edge_id]
    for curie, node in ours[2]["nodes"].items():
        # The package's route is left with the most specific category only
        theirs = package[2]["nodes"][curie]
        assert set(theirs["categories"]) <= set(node["categories"])
        assert node | {"categories": None} == theirs | {"categories": None}


def test_a_node_outside_the_graph_has_no_paths(world, worker):
    result, aux_graphs, knowledge_graph = worker.search_scored_graph(
        world.graph,
        (world.ids[0], "NOT:IN_THE_GRAPH"),
        ("a", "b"),
        ["biolink:NamedThing"],
        30,
        logging.getLogger("test"),
    )
    assert result["analyses"] == [] and aux_graphs == {}
    assert knowledge_graph == {"nodes": {}, "edges": {}}
    assert not worker.calls


def test_a_path_retriever_has_no_edges_for_is_dropped():
    edges = {
        "e1": {"subject": "A", "object": "M"},
        "e2": {"subject": "B", "object": "M"},
        "e3": {"subject": "A", "object": "N"},
    }
    knowledge_graph = {"nodes": {c: {} for c in "ABMN"}, "edges": edges}
    result, aux_graphs, kept, dropped = search_graph.package_result(
        [(("A", "N", "B"), 0.9), (("A", "M", "B"), 0.8)],
        [("n0", "A"), ("n1", "B")],
        knowledge_graph,
    )
    assert dropped == 1
    assert aux_graphs == {"aux_1": {"edges": ["e1", "e2"], "attributes": []}}
    assert [a["score"] for a in result["analyses"]] == [0.8]
    assert kept["nodes"].keys() == set("ABM") and kept["edges"].keys() == {"e1", "e2"}


def _args(world, directory, **changes):
    given = vars(world.args) | {"out": directory / "out", "work": directory / "work"}
    return argparse.Namespace(**(given | changes))


def test_a_build_goes_on_from_where_it_stopped(world, tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "MAX_NODE_DEGREE", MAX_DEGREE)
    score_part, done = builder.score_part, []

    def stops(part):
        if len(done) == 2:
            raise KeyboardInterrupt
        done.append(part[0])
        return score_part(part)

    args = _args(world, tmp_path)
    monkeypatch.setattr(builder, "score_part", stops)
    with pytest.raises(KeyboardInterrupt):
        builder.build(args, bmt=Bmt(), part_edges=2500)
    assert not args.out.exists()
    written = [path.stat().st_mtime_ns for path in done]

    # A build from other inputs can't pick these parts up
    with pytest.raises(SystemExit, match="other files"):
        builder.build(args, bmt=Bmt(), part_edges=5000)

    # In two processes this time, as it is run
    monkeypatch.setattr(builder, "score_part", score_part)
    args.workers = 2
    builder.build(args, bmt=Bmt(), part_edges=2500)
    assert [path.stat().st_mtime_ns for path in done] == written
    for name in search_graph.FILES:
        if name != "meta.json":
            built = (args.out / name).read_bytes()
            assert built == (world.args.out / name).read_bytes(), name

    with pytest.raises(SystemExit, match="exists"):
        builder.build(args, bmt=Bmt(), part_edges=2500)


def test_a_graph_of_another_version_is_refused(world, tmp_path):
    (tmp_path / "meta.json").write_text(json.dumps({"version": 0}))
    with pytest.raises(ValueError, match="Build it again"):
        search_graph.SearchGraph(str(tmp_path))
    assert search_graph.open_graph(str(tmp_path)) is None
    assert search_graph.open_graph(str(world.args.out)) is not None


def test_a_rename_waits_for_another_program_to_let_go(tmp_path, monkeypatch):
    written, target = tmp_path / "out.partial", tmp_path / "out"
    written.mkdir()
    replace, refusals = Path.replace, [PermissionError("in use")] * 2

    def refuses_twice(self, to):
        if refusals:
            raise refusals.pop()
        return replace(self, to)

    monkeypatch.setattr(builder.time, "sleep", lambda _: None)
    monkeypatch.setattr(Path, "replace", refuses_twice)
    builder.move(written, target)
    assert target.is_dir() and not written.exists()

    refusals.append(PermissionError("in use"))
    with pytest.raises(SystemExit, match="is complete"):
        builder.move(target, written, patience=0)
    assert target.is_dir()


@pytest.mark.parametrize(
    "built, served, warns",
    [
        ("v1", {"translator_kg": "v2"}, True),
        ("v1", {"translator_kg": "v1"}, False),
        ("v1", None, False),
        (None, {"translator_kg": "v2"}, False),
    ],
)
def test_a_search_graph_of_another_release_is_reported(
    world, worker, monkeypatch, caplog, built, served, warns
):
    graph = search_graph.SearchGraph(str(world.args.out))
    assert graph.release is None  # the made-up graph has no metadata
    monkeypatch.setattr(graph, "release", built)
    post = worker.httpx.Client.post

    def with_release(self, *args, **kwargs):
        response = post(self, *args, **kwargs)
        body = response.json() | {"data_release_versions": served}
        response.content = worker.orjson.dumps(body)
        return response

    monkeypatch.setattr(worker.httpx.Client, "post", with_release)
    ends = (world.ids[0], world.ids[1]), ("a", "b")
    with caplog.at_level(logging.WARNING, logger="test"):
        result, *_ = worker.search_scored_graph(
            graph, *ends, ["biolink:NamedThing"], 30, logging.getLogger("test")
        )
    assert len(result["analyses"]) == 500
    assert ("release v1, and Retriever is serving v2" in caplog.text) == warns


@pytest.mark.parametrize("has_graph, slots", [(True, 6), (False, 2)])
def test_a_search_graph_lets_queries_share_a_cpu(
    worker, monkeypatch, mocker, has_graph, slots
):
    monkeypatch.delenv("POOL_MAX_WORKERS", raising=False)
    monkeypatch.setattr("shepherd_utils.cpu.available_cpu_count", lambda: 2)
    for name in dir(worker):
        if name.startswith("ensure_arax"):
            mocker.patch.object(worker, name)
    if hasattr(worker, "arax_pathfinder_patches"):
        mocker.patch.object(worker, "arax_pathfinder_patches")
    graph = mocker.MagicMock(release="1") if has_graph else None
    if has_graph:
        graph.read_through.return_value = 1
    mocker.patch.object(worker.arax_pathfinder_graph, "open_graph", return_value=graph)
    mocker.patch.object(worker, "load_biolink")
    pool = mocker.patch.object(worker, "ProcessPoolManager")
    loop = mocker.patch.object(worker, "run_poll_loop")
    asyncio.run(worker.poll_for_tasks())
    assert pool.call_args.args[0] == slots
    assert loop.call_args.args[3] == slots
