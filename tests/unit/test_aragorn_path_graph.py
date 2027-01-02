"""Tests for the path graph aragorn.pathfinder answers from.

``search`` is checked against the search it replaces, over random graphs;
``build_aragorn_path_graph`` and ``score`` against score_paths' own reading and
features of the same paths, taken from the TRAPI edges they stand for; and the
worker's route with Redis, the pools and Retriever mocked.
"""

import json
import logging
import random
import sys
import tarfile
from pathlib import Path
from types import SimpleNamespace

import httpx
import numpy as np
import orjson
import pytest

from shepherd_utils import aragorn_path_graph as path_graph
from shepherd_utils import data_download
from shepherd_utils.config import settings
from shepherd_utils.query_errors import QueryError
from tests.unit import test_score_paths as score_tests  # puts scorer on the path
from tests.unit.test_aragorn_pathfinder_paths import random_graph, write_graph
from workers.aragorn_pathfinder import worker
from workers.aragorn_pathfinder.worker import search_paths

import scorer

sys.path.insert(0, str(Path(__file__).parents[2] / "scripts"))
import build_aragorn_path_graph as builder  # noqa: E402

logger = logging.getLogger(__name__)
WIDTH = 6
CATEGORIES = [
    # The deepest of these is SmallMolecule; Retriever serves Gene
    [
        "biolink:BiologicalEntity",
        "biolink:Gene",
        "biolink:NamedThing",
        "biolink:SmallMolecule",
    ],
    ["biolink:SmallMolecule", "biolink:NamedThing"],
    ["biolink:Disease", "biolink:NamedThing"],
]
PREDICATES = [
    "biolink:related_to",
    "biolink:interacts_with",
    "biolink:affects",
    "biolink:causes",
    "biolink:related_to",
    "biolink:interacts_with",
    "biolink:treats",
    "biolink:broken",  # no inverse: cannot be walked backwards
    "biolink:subclass_of",
]


class SumModel:
    """A reranker whose score depends on every input and on their order."""

    def score_tokens(self, node_t, edge_t, n_hops, scalars, extra):
        node_t, edge_t, scalars = map(np.asarray, (node_t, edge_t, scalars))
        hops = edge_t.shape[1]
        raw = (
            (node_t.sum(2) * np.arange(1, hops + 2)).sum(1)
            + (edge_t.sum(2) * np.arange(2, hops + 2)).sum(1)
            + scalars.sum(1)
        )
        return score_tests._Output((raw / 10).astype(np.float32))


@pytest.fixture(scope="module")
def release(tmp_path_factory):
    """A small KGX release, the search graph over it and its embeddings."""
    rng = random.Random(3)
    directory = tmp_path_factory.mktemp("release")
    n = 40
    adjacency = random_graph(directory / "search_graph", n, 500, seed=5)
    curies = [f"X:{i}" for i in range(n)]
    (directory / "search_graph" / "nodes.txt").write_text("\n".join(curies) + "\n")
    nodes = [{"id": c, "category": CATEGORIES[i % 3]} for i, c in enumerate(curies)]
    edges = []
    for u in adjacency:
        for v in adjacency[u]:
            if u > v:
                continue
            for _ in range(rng.choice([1, 1, 2, 3])):
                a, b = rng.sample([u, v], 2)
                edge = {
                    "subject": curies[a],
                    "object": curies[b],
                    "predicate": rng.choice(PREDICATES),
                }
                if edge["predicate"] == "biolink:affects" and rng.random() < 0.6:
                    edge["object_aspect_qualifier"] = "activity"
                    edge["object_direction_qualifier"] = "increased"
                    edge["qualified_predicate"] = "biolink:causes"
                if rng.random() < 0.15:
                    edge["negated"] = True
                edges.append(edge)
    # Neither is in the search graph
    edges.append({**edges[0], "subject": "X:elsewhere"})

    numbers = np.random.default_rng(0)

    def vector(size=WIDTH):
        return numbers.standard_normal(size, dtype=np.float32).tobytes()

    store = {
        scorer.MODEL_KEY: b"model",
        scorer.CONFIG_KEY: json.dumps(
            {
                "token_dim": WIDTH,
                "scalar_names": score_tests.make_config()["scalar_names"],
                "length_scale": {"2": [0.1, 1.2], "3": [0.2, 1.1], "4": [0.3, 0.9]},
                "node_context": True,
                "edge_context": True,
                "biolink_version": "4.4.4",
            }
        ).encode(),
    }
    for curie in curies[:-1]:  # the last has no vector
        # In sixteenths, so a node's token is exact in float16
        store[scorer.lmdb_key(scorer.NODE, curie)] = (
            np.round(np.frombuffer(vector(), np.float32) * 16) / 16
        ).tobytes()
        store[scorer.lmdb_key(scorer.NODE_CONTEXT, curie)] = vector(4)
    for i, name in enumerate(("Gene", "SmallMolecule", "Disease")):
        store[scorer.lmdb_key(scorer.CATEGORY, f"biolink:{name}")] = np.full(
            WIDTH, i, np.float32
        ).tobytes()
    for edge in edges[:-1:2]:
        store[scorer.edge_context_key(edge["subject"], edge["object"])] = vector(5)

    class Phrases(dict):
        """A vector for any phrase but one."""

        def get(self, key, default=None):
            if key.startswith(b"phrase:") and key not in self:
                self[key] = None if key == b"phrase:treated by" else vector()
            return super().get(key, default)

    return SimpleNamespace(
        directory=directory,
        adjacency=adjacency,
        curies=curies,
        nodes=nodes,
        edges=edges,
        txn=score_tests.FakeTxn(Phrases(store)),
    )


@pytest.fixture(scope="module")
def graph(release):
    out = release.directory / "path_graph"
    out.mkdir()
    release.counts = builder.build(
        release.directory / "search_graph",
        release.txn,
        score_tests.BMT,
        release.nodes,
        release.edges,
        out,
        "r1",
    )
    return path_graph.PathGraph(out)


def path_tuples(paths):
    return [
        tuple(nodes[: hops + 1])
        for nodes, hops in zip(paths.nodes.tolist(), paths.hops.tolist())
    ]


def from_csr(directory):
    """A search graph's own CSR in the path graph's order, enough to search."""
    offsets, neighbors, weights = (
        np.load(directory / f"{name}.npy")
        for name in ("offsets", "neighbors", "weights")
    )
    row = np.repeat(np.arange(len(offsets) - 1), np.diff(offsets))
    order = np.lexsort((weights, row))
    return SimpleNamespace(
        offsets=offsets,
        neighbors=neighbors[order].astype(np.int32),
        weights=weights[order].astype(np.float32),
    )


# --- search ------------------------------------------------------------------


@pytest.mark.parametrize("first_pass", [1, 20, 10**6])
@pytest.mark.parametrize("seed", range(4))
def test_search_finds_what_search_paths_finds(tmp_path, monkeypatch, seed, first_pass):
    """Whether or not a first pass bounds the search."""
    monkeypatch.setattr(path_graph, "FIRST_PASS", first_pass)
    random_graph(tmp_path, 60, 400, seed=seed)
    graph = from_csr(tmp_path)
    for source, target in ((0, 1), (2, 30), (7, 59)):
        for limit in (5, 25, 10_000):
            expected, _ = search_paths(str(tmp_path), source, target, limit)
            assert path_tuples(path_graph.search(graph, source, target, limit)) == (
                expected
            )


def test_search_gives_every_hop_its_slot(tmp_path):
    adjacency = random_graph(tmp_path, 40, 200, seed=1)
    graph = from_csr(tmp_path)
    rows = np.repeat(np.arange(40), np.diff(graph.offsets))
    paths = path_graph.search(graph, 0, 2, 500)
    assert {2, 3, 4} <= set(paths.hops.tolist())
    for nodes, slots, backward, cost in zip(
        path_tuples(paths), paths.slots.tolist(), paths.backward.tolist(), paths.cost
    ):
        total = 0
        for u, v, slot, back in zip(nodes, nodes[1:], slots, backward):
            ends = int(rows[slot]), int(graph.neighbors[slot])
            assert ends == ((v, u) if back else (u, v))
            total += adjacency[u][v]
        assert cost == pytest.approx(total, rel=1e-5)


def test_search_between_unconnected_nodes_is_empty(tmp_path):
    write_graph(tmp_path, 6, [(0, 1, 1.0), (2, 3, 1.0)])
    graph = from_csr(tmp_path)
    for source, target in ((0, 2), (0, 5), (0, 0), (4, 5)):
        assert len(path_graph.search(graph, source, target, 10)) == 0


def test_through_drops_the_cheapest_paths_without_an_allowed_node(tmp_path):
    """The limit is on paths, of which some then go through an allowed node, as
    for a workflow that scores its paths itself."""
    random_graph(tmp_path, 60, 400, seed=2)
    graph = from_csr(tmp_path)
    paths = path_graph.search(graph, 1, 2, 40)
    allowed = np.arange(60) % 7 == 1  # which the source, node 1, is too
    expected = [p for p in path_tuples(paths) if any(allowed[n] for n in p[1:-1])]
    assert 0 < len(expected) < len(paths)
    assert path_tuples(path_graph.through(paths, allowed)) == expected
    assert path_graph.through(paths, None) is paths


# --- the build and the scores ------------------------------------------------


# A protein-coding gene's list as the KGX release has it
GENE_AND_PROTEIN = (
    "biolink:BiologicalEntity",
    "biolink:Gene",
    "biolink:GeneOrGeneProduct",
    "biolink:NamedThing",
    "biolink:Polypeptide",
    "biolink:Protein",
)


class Biolink:
    """Of gene and protein, the protein is the deeper class."""

    below = {
        "biolink:NamedThing": set(GENE_AND_PROTEIN),
        "biolink:BiologicalEntity": set(GENE_AND_PROTEIN) - {"biolink:NamedThing"},
        "biolink:GeneOrGeneProduct": {"biolink:Gene", "biolink:Protein"},
        "biolink:Polypeptide": {"biolink:Polypeptide", "biolink:Protein"},
    }

    def get_descendants(self, category, formatted):
        assert formatted
        if category == "biolink:Unknown":
            raise ValueError("not a valid biolink component")
        return sorted(self.below.get(category, {category}))


@pytest.mark.parametrize(
    "categories, served",
    [
        (GENE_AND_PROTEIN, ("biolink:Gene",)),
        (GENE_AND_PROTEIN[::-1], ("biolink:Protein",)),
        (("biolink:NamedThing",), ("biolink:NamedThing",)),
        ((), ()),
        (("biolink:Unknown", "biolink:Gene"), ("biolink:Unknown",)),
    ],
)
def test_a_node_reads_as_the_category_retriever_serves(categories, served):
    assert builder.served_category(Biolink(), categories) == served


def test_a_path_graph_of_another_format_is_refused(tmp_path, graph):
    for name in path_graph.FILES:
        (tmp_path / name).symlink_to(graph.directory / name)
    config = json.loads((graph.directory / "config.json").read_text())
    del config["format"]
    (tmp_path / "config.json").unlink()
    (tmp_path / "config.json").write_text(json.dumps(config))
    with pytest.raises(RuntimeError, match="build it again"):
        path_graph.PathGraph(tmp_path)


def trapi_edges(release):
    """The release's edges as Retriever returns them."""
    out = {}
    for i, edge in enumerate(release.edges):
        trapi = {k: edge[k] for k in ("subject", "object", "predicate")}
        trapi["qualifiers"] = [
            {"qualifier_type_id": f"biolink:{slot}", "qualifier_value": edge[slot]}
            for slot in scorer.READING_SLOTS
            if slot in edge
        ]
        if edge.get("negated"):
            trapi["attributes"] = [
                {"attribute_type_id": "biolink:negated", "value": True}
            ]
        out[f"e{i}"] = trapi
    return out


def test_scores_are_the_ones_score_paths_gives(release, graph):
    """Every path between several pairs, scored from the path graph and by
    score_paths from the TRAPI edges of its hops: the same scores, and the
    same paths refused."""
    edges = trapi_edges(release)
    by_pair = {}
    for edge_id, edge in edges.items():
        if edge["predicate"] not in scorer.ONTOLOGY_PREDICATES:
            pair = frozenset((edge["subject"], edge["object"]))
            by_pair.setdefault(pair, []).append(edge_id)
    kgraph = {
        "nodes": {
            n["id"]: {
                "categories": list(
                    builder.served_category(score_tests.BMT, tuple(n["category"]))
                )
            }
            for n in release.nodes
        },
        "edges": edges,
    }
    compared = refused = 0
    for source, target in ((0, 1), (3, 9), (12, 39), (20, 4), (6, 7), (8, 30)):
        paths = path_graph.search(graph, source, target, 10_000)
        readable = path_graph.walkable(graph, paths)
        scores = np.zeros(len(paths))
        scores[readable] = path_graph.score(
            graph, paths.take(readable), SumModel(), chunk_size=7
        )
        aux, analyses = {}, []
        for i, nodes in enumerate(path_tuples(paths)):
            curies = [release.curies[n] for n in nodes]
            aux[f"p{i}"] = {
                "edges": [
                    e
                    for hop in zip(curies, curies[1:])
                    for e in by_pair.get(frozenset(hop), ["none"])
                ]
            }
            analyses.append({"path_bindings": {"p0": {"ids": [f"p{i}"]}}})
        message = {
            "message": {
                "query_graph": {"paths": {"p0": {"subject": "s", "object": "t"}}},
                "knowledge_graph": kgraph,
                "auxiliary_graphs": aux,
                "results": [
                    {
                        "node_bindings": {
                            "s": {"ids": [release.curies[source]]},
                            "t": {"ids": [release.curies[target]]},
                        },
                        "analyses": analyses,
                    }
                ],
            }
        }
        scorer.score_message(
            message, release.txn, SumModel(), graph.config, score_tests.BMT, 1024
        )
        expected = np.array([a["score"] for a in analyses])
        np.testing.assert_allclose(scores, expected, atol=1e-6)
        assert ((expected == 0) == ~readable).all()
        compared += int(readable.sum())
        refused += int((~readable).sum())
    assert compared > 50 and refused > 50


def test_build_counts_what_it_could_not_read(release, graph):
    assert release.counts["nodes"] == 40
    assert release.counts["nodes without a vector"] == 1
    assert release.counts["phrases without a vector"] >= 1
    assert 0 < release.counts["slots that cannot be read"] < release.counts["slots"]
    assert graph.config["release"] == "r1"
    assert (graph.directory / "model.pt").read_bytes() == b"model"
    assert graph.curies() == release.curies
    assert sorted(p.name for p in graph.directory.iterdir()) == sorted(path_graph.FILES)


def test_build_tells_apart_sets_of_statements():
    pairs = np.array([5, 5, 7, 7, 9, 5, 11, 11])
    codes = np.array([1, 0, 0, 1, 0, 1, 2, 0], dtype=np.int32)
    pair, which, sets = builder.group_pairs(pairs, codes, 4)
    assert pair.tolist() == [5, 7, 9, 11]
    assert [sets[i] for i in which] == [[0, 1], [0, 1], [0], [0, 2]]


def test_in_category(graph):
    assert graph.in_category(None) is None
    assert graph.in_category("biolink:NamedThing") is None
    assert graph.in_category("biolink:Gene").tolist() == [i % 3 == 0 for i in range(40)]


def test_search_and_score_keeps_the_best(graph):
    paths, scores, scored, _ = path_graph.search_and_score(
        graph, SumModel(), 0, 1, 10_000, None, 10
    )
    assert len(paths) == len(scores) == 10 < scored
    assert scores.tolist() == sorted(scores.tolist(), reverse=True)
    _, every, *_ = path_graph.search_and_score(
        graph, SumModel(), 0, 1, 10_000, None, 10_000
    )
    assert every[:10].tolist() == scores.tolist()


# --- the worker's route ------------------------------------------------------


class InlinePool:
    async def run(self, loop, fn, *args):
        return fn(*args)


DEFAULT_WORKFLOW = [{"id": step} for step in worker.WHOLE_WORKFLOW]
DEFAULT_WORKFLOW[2] = {
    "id": "filter_analyses_top_n",
    "parameters": {"max_analyses": 5},
}


@pytest.fixture
def route(mocker, release, graph):
    """The worker on the path graph, with Retriever answering from the
    release. ``run`` returns what it saved, the task and the lookups."""
    edges = {
        k: e
        for k, e in trapi_edges(release).items()
        if e["predicate"] not in scorer.ONTOLOGY_PREDICATES
    }
    nodes = {n["id"]: {"categories": n["category"]} for n in release.nodes}
    sent = []

    async def post(self, url, content, headers):
        lookup = orjson.loads(content)
        sent.append((url, lookup))
        ends = lookup["message"]["query_graph"]["nodes"]
        left, right = set(ends["n0"]["ids"]), set(ends["n1"]["ids"])
        found = {
            k: dict(e)
            for k, e in edges.items()
            if (e["subject"] in left and e["object"] in right)
            or (e["object"] in left and e["subject"] in right)
        }
        used = {e[end] for e in found.values() for end in ("subject", "object")}
        body = {
            "message": {
                "knowledge_graph": {
                    "nodes": {c: nodes[c] for c in used if c in nodes},
                    "edges": found,
                }
            }
        }
        return httpx.Response(
            state.status, content=orjson.dumps(body), request=httpx.Request("POST", url)
        )

    mocker.patch("httpx.AsyncClient.post", post)
    mocker.patch.object(worker, "_path_graph", (graph, SumModel(), None))
    mocker.patch.object(worker, "NODE_CURIES", release.curies)
    mocker.patch.object(
        worker, "NODE_INDEX", {c: i for i, c in enumerate(release.curies)}
    )
    mocker.patch.object(worker, "POOL", InlinePool())
    mocker.patch.object(worker, "SCORE_POOL", InlinePool())
    save = mocker.patch.object(worker, "save_response_sync")

    async def run(source, target, workflow=DEFAULT_WORKFLOW, constraints=None):
        path = {"subject": "n0", "object": "n1"}
        if constraints:
            path["constraints"] = constraints
        query = {
            "message": {
                "query_graph": {
                    "nodes": {"n0": {"ids": [source]}, "n1": {"ids": [target]}},
                    "paths": {"p0": path},
                }
            },
            "parameters": {"timeout": 5},
        }
        mocker.patch.object(
            worker, "get_message", new_callable=mocker.AsyncMock, return_value=query
        )
        fields = {
            "query_id": "qid",
            "response_id": "rid",
            "workflow": json.dumps(workflow),
            "metadata": "{}",
        }
        task = ["1-0", fields]
        metadata = await worker.shadowfax(task, logger)
        saved = save.call_args.args[1]["message"] if save.called else None
        return SimpleNamespace(metadata=metadata, task=task, saved=saved, sent=sent)

    state = SimpleNamespace(run=run, status=200)
    return state


async def test_the_whole_answer_in_one_step(route, release, graph):
    done = await route.run("X:0", "X:1")

    # Nothing is left of the workflow but this step, and nothing to rehydrate
    assert json.loads(done.task[1]["workflow"]) == [{"id": "aragorn.pathfinder"}]
    assert json.loads(done.metadata) == {}
    (result,) = done.saved["results"]
    scores = [a["score"] for a in result["analyses"]]
    assert len(scores) == 5
    assert scores == sorted(scores, reverse=True)
    _, best, *_ = path_graph.search_and_score(
        graph, SumModel(), 0, 1, worker.MAX_PATHS, None, 5
    )
    direct = 1 in release.adjacency[0]
    assert scores == ([1.0] if direct else []) + best.tolist()[: 5 - direct]
    # Only what the kept paths use is in the answer
    used = {
        e
        for a in result["analyses"]
        for e in done.saved["auxiliary_graphs"][a["path_bindings"]["p0"]["ids"][0]][
            "edges"
        ]
    }
    assert set(done.saved["knowledge_graph"]["edges"]) == used
    assert done.saved["query_graph"]["paths"]


async def test_lookups_ask_for_whole_edges_from_the_sync_route(route):
    done = await route.run("X:0", "X:1")
    assert 2 <= len(done.sent) <= 4
    for url, lookup in done.sent:
        assert url == settings.sync_kg_retrieval_url
        assert "dehydrated" not in lookup["parameters"]
        assert "callback" not in lookup


async def test_a_required_category_is_kept_to(route, release):
    done = await route.run(
        "X:0",
        "X:1",
        constraints=[{"required_intermediate_categories": ["biolink:Disease"]}],
    )
    (result,) = done.saved["results"]
    edges = done.saved["knowledge_graph"]["edges"]
    assert result["analyses"]
    for analysis in result["analyses"]:
        aux = analysis["path_bindings"]["p0"]["ids"][0]
        through = {
            edges[e][end]
            for e in done.saved["auxiliary_graphs"][aux]["edges"]
            for end in ("subject", "object")
        } - {"X:0", "X:1"}
        assert any(int(curie[2:]) % 3 == 2 for curie in through)


async def test_a_node_outside_the_graph_gets_the_direct_edge_lookup(route):
    done = await route.run("X:0", "X:elsewhere")
    assert len(done.sent) == 1
    assert json.loads(done.task[1]["workflow"]) == [{"id": "aragorn.pathfinder"}]


async def test_a_failed_lookup_fails_the_query(route):
    route.status = 503
    with pytest.raises(QueryError) as raised:
        await route.run("X:0", "X:1")
    assert raised.value.status_code == 502


@pytest.mark.parametrize(
    "workflow, wanted",
    [
        (DEFAULT_WORKFLOW, 5),
        ([{"id": step} for step in worker.WHOLE_WORKFLOW], 500),
        (DEFAULT_WORKFLOW[:2], None),
        ([{"id": "aragorn.pathfinder"}], None),
        (None, None),
        (
            [
                DEFAULT_WORKFLOW[0],
                {
                    "id": "sort_results_score",
                    "parameters": {"ascending_or_descending": "ascending"},
                },
                *DEFAULT_WORKFLOW[2:],
            ],
            None,
        ),
    ],
)
def test_analyses_wanted(workflow, wanted):
    """Only the default workflow is answered whole."""
    task = ["1-0", {"workflow": json.dumps(workflow)}]
    assert worker.analyses_wanted(task) == wanted


async def test_another_workflow_runs_step_by_step(route, mocker, release):
    """It searches the path graph, and scores nothing."""
    submit = mocker.patch.object(
        worker, "submit_lookups", new_callable=mocker.AsyncMock
    )
    mocker.patch.object(worker, "wait_for_callbacks", new_callable=mocker.AsyncMock)
    build = mocker.patch.object(worker, "build_paths_task", return_value=[])
    workflow = [{"id": "aragorn.pathfinder"}, {"id": "filter_kgraph_orphans"}]

    done = await route.run("X:0", "X:1", workflow=workflow)

    assert json.loads(done.metadata) == {"rehydrate": True}
    assert json.loads(done.task[1]["workflow"]) == workflow
    assert all(each["parameters"]["dehydrated"] for each in submit.call_args.args[0])
    plan = build.call_args.args[1]
    assert "scores" not in plan
    expected, _ = search_paths(
        str(release.directory / "search_graph"), 0, 1, worker.MAX_PATHS
    )
    assert plan["node_paths"] == [[release.curies[n] for n in p] for p in expected]


def test_merge_answers_joins_a_support_graph_two_lookups_give():
    answers = [
        orjson.dumps(
            {
                "message": {
                    "knowledge_graph": {"nodes": {node: {}}, "edges": {}},
                    "auxiliary_graphs": {"a": {"edges": held}},
                }
            }
        )
        for node, held in (("X:1", ["e1", "e2"]), ("X:2", ["e2", "e3"]))
    ]
    answers.append(b'{"message": {}, "logs": [{"level": "ERROR", "message": "KP"}]}')
    merged, logs = worker.merge_answers(answers, {"q": 1}, logger)
    assert logs == [{"level": "ERROR", "message": "[lookup 3] KP"}]
    assert merged["auxiliary_graphs"] == {"a": {"edges": ["e1", "e2", "e3"]}}
    assert set(merged["knowledge_graph"]["nodes"]) == {"X:1", "X:2"}


# --- finding it ----------------------------------------------------------------


async def test_the_worker_does_not_start_without_a_path_graph(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "pathfinder_path_graph_dir", str(tmp_path / "none"))
    monkeypatch.setattr(settings, "pathfinder_path_graph_url", "")
    assert data_download.ensure_pathfinder_path_graph(logger) is False
    with pytest.raises(RuntimeError, match="PATHFINDER_PATH_GRAPH_URL"):
        await worker.poll_for_tasks()


def test_part_of_a_path_graph_is_an_error(tmp_path, monkeypatch, graph):
    monkeypatch.setattr(settings, "pathfinder_path_graph_url", "")
    monkeypatch.setattr(settings, "pathfinder_path_graph_dir", str(graph.directory))
    assert data_download.ensure_pathfinder_path_graph(logger) is True
    (tmp_path / "nodes.txt").write_text("")
    monkeypatch.setattr(settings, "pathfinder_path_graph_dir", str(tmp_path))
    with pytest.raises(RuntimeError, match="lacks"):
        data_download.ensure_pathfinder_path_graph(logger)


def test_queries_scoring_together_share_the_cpus(monkeypatch):
    monkeypatch.setattr(worker, "available_cpu_count", lambda: 4)
    with worker.score_threads() as first:
        with worker.score_threads() as second, worker.score_threads() as third:
            assert (first, second, third) == (4, 2, 1)
    with worker.score_threads() as alone:
        assert alone == 4


def test_a_sampled_bound_changes_nothing(tmp_path, monkeypatch):
    """The estimate of how much a bound reads only decides the passes."""
    random_graph(tmp_path, 60, 900, seed=9)
    offsets = np.load(tmp_path / "offsets.npy")
    assert offsets[1] - offsets[0] > 3 * 2
    monkeypatch.setattr(path_graph, "FIRST_PASS", 20)
    expected, _ = search_paths(str(tmp_path), 0, 1, 40)
    graph = from_csr(tmp_path)
    for estimate in (lambda *a: 0, lambda *a: 10**9, lambda *a: int(a[-1] * 50)):
        monkeypatch.setattr(
            path_graph,
            "_work",
            lambda *a, e=estimate: 10**7 if a[-1] == np.inf else e(*a),
        )
        assert path_tuples(path_graph.search(graph, 0, 1, 40)) == expected


def test_the_path_graph_is_downloaded_from_its_url(tmp_path, monkeypatch, graph):
    archive = tmp_path / "path_graph.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for name in path_graph.FILES:
            tar.add(graph.directory / name, arcname=name)
    target = tmp_path / "path_graph"
    monkeypatch.setattr(settings, "pathfinder_path_graph_dir", str(target))
    monkeypatch.setattr(settings, "pathfinder_path_graph_url", archive.as_uri())
    assert data_download.ensure_pathfinder_path_graph(logger) is True
    assert path_graph.PathGraph(target).curies() == graph.curies()


def test_threads_change_no_score(graph):
    paths = path_graph.search(graph, 0, 1, 10_000)
    paths = paths.take(path_graph.walkable(graph, paths))
    alone = path_graph.score(graph, paths, SumModel(), threads=1, chunk_size=3)
    shared = path_graph.score(graph, paths, SumModel(), threads=4, chunk_size=3)
    assert len(alone) > 6 and alone.tolist() == shared.tolist()
