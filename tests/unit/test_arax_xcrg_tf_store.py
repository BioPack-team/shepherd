"""xCRG with its fixed TF edges on disk (shepherd_utils/arax_xcrg_tf_store.py)
gives the answers its two-hop lookups do."""

import asyncio
import functools
import json
import os
import random
import sqlite3

import httpx
import pytest
import xcrg
from xcrg import ngd, pmid

from shepherd_utils import arax_xcrg_compact, arax_xcrg_tf_store
from shepherd_utils.config import settings
from tests.unit import test_arax_xcrg_patches as package_case
from tests.unit.test_arax_xcrg_patches import (  # noqa: F401 (fixtures)
    GENE,
    databases,
    installed,
)

ASPECT = "biolink:object_aspect_qualifier"
DIRECTION = "biolink:object_direction_qualifier"
ISOFORM = "UniProtKB:ISO-1"
CHEMICAL = "CHEBI:3"


def _tfs() -> list[str]:
    ctx = package_case._query()
    parsed = arax_xcrg_compact.Query.from_dict(ctx)
    return arax_xcrg_compact.Run_Context.new(
        query_id="q",
        query=parsed,
        config=xcrg.Config(
            retriever_url="http://r",
            curie_ngd_db_file="x",
            curie_to_pmids_db_file="x",
        ),
        reporter=xcrg.Stub_Reporter(),
    ).tf_list


class Graph:
    """A Retriever over a small random graph. One TF has an isoform: edges
    found on it are bound to the TF through a support graph, and a two-hop path
    has to use the isoform on both sides."""

    def __init__(self):
        rng = random.Random(7)
        self.tfs = _tfs()
        self.parent = {ISOFORM: self.tfs[0]}
        self.edges = {}
        chemicals = [f"CHEBI:{c}" for c in range(40)]
        genes = [GENE, "NCBIGene:5", "NCBIGene:6"]
        for tf in [ISOFORM, *self.tfs[:25]]:
            for direction in ("increased", "decreased"):
                for source, target in [
                    *((c, tf) for c in rng.sample(chemicals, 6)),
                    *((tf, g) for g in genes if rng.random() < 0.6),
                ]:
                    self._add(rng, source, target, direction)
        for chemical in chemicals[::4]:
            self._add(rng, chemical, GENE, "decreased")
        self.requests = []
        self.version = "2026-09-28"
        self.status = "Success"

    def _add(self, rng, source, target, direction):
        edge = package_case._edge(rng, source, target, direction)
        self.edges[f"e{len(self.edges)}"] = edge

    def _found(self, qedge, nodes):
        """(edge id, subject, object, node used for the TF) for one hop."""
        want = qedge["constraints"]["qualifiers"][0][DIRECTION]
        for key, edge in self.edges.items():
            if edge["qualifiers"][0]["qualifier_value"] != want:
                continue
            ends = []
            for side in ("subject", "object"):
                node, curie = nodes[qedge[side]], edge[side]
                prefix = "CHEBI" if "Chemical" in node["categories"][0] else "NCBIGene"
                bound = self.parent.get(curie, curie) if node.get("ids") else curie
                if node.get("ids"):
                    ends.append(bound if bound in node["ids"] else None)
                else:
                    ends.append(curie if curie.startswith(prefix) else None)
            if all(ends):
                yield key, edge, ends[0], ends[1]

    def answer(self, query: dict) -> dict:
        self.requests.append(query)
        graph = query["message"]["query_graph"]
        nodes, edges, aux, results = {}, {}, {}, []

        def bind(key, edge, source, target) -> str:
            for curie in (edge["subject"], edge["object"], source, target):
                chemical = curie.startswith("CHEBI")
                nodes[curie] = package_case._node(
                    curie, "biolink:SmallMolecule" if chemical else "biolink:Gene"
                )
            edges[key] = edge
            if (edge["subject"], edge["object"]) == (source, target):
                return key
            edges["sub"] = {
                **edge,
                "subject": ISOFORM,
                "object": self.parent[ISOFORM],
                "predicate": "biolink:subclass_of",
                "attributes": [],
            }
            aux[f"aux_{key}"] = {"edges": [key, "sub"]}
            edges[f"{key}_sub"] = {
                **edge,
                "subject": source,
                "object": target,
                "attributes": [
                    {
                        "attribute_type_id": "biolink:support_graphs",
                        "value": [f"aux_{key}"],
                    }
                ],
            }
            return f"{key}_sub"

        def result(bindings, bound):
            return {
                "node_bindings": {q: {"ids": [c]} for q, c in bindings.items()},
                "analyses": [
                    {
                        "resource_id": "infores:retriever",
                        "edge_bindings": {q: {"ids": ids} for q, ids in bound.items()},
                    }
                ],
            }

        groups: dict = {}
        if len(graph["edges"]) == 1:
            [(qkey, qedge)] = graph["edges"].items()
            for key, edge, source, target in self._found(qedge, graph["nodes"]):
                ids = groups.setdefault((source, target), {qkey: []})
                ids[qkey].append(bind(key, edge, source, target))
            for (source, target), ids in groups.items():
                results.append(
                    result({qedge["subject"]: source, qedge["object"]: target}, ids)
                )
        else:
            e0, e1 = graph["edges"]["e0"], graph["edges"]["e1"]
            second = list(self._found(e1, graph["nodes"]))
            for key, edge, source, tf in self._found(e0, graph["nodes"]):
                for key2, edge2, _, target in second:
                    if edge["object"] == edge2["subject"]:  # the same real node
                        ids = groups.setdefault(
                            (source, tf, target), {"e0": [], "e1": []}
                        )
                        for qkey, one in (
                            ("e0", bind(key, edge, source, tf)),
                            ("e1", bind(key2, edge2, tf, target)),
                        ):
                            if one not in ids[qkey]:
                                ids[qkey].append(one)
            for (source, tf, target), ids in groups.items():
                results.append(
                    result({e0["subject"]: source, "tf": tf, e1["object"]: target}, ids)
                )
        message = {
            "query_graph": graph,
            "knowledge_graph": {"nodes": nodes, "edges": edges},
            "results": results,
        }
        if aux:
            message["auxiliary_graphs"] = aux
        response = {"message": message, "status": self.status}
        if self.version:
            response["data_release_versions"] = {"translator_kg": self.version}
        return json.loads(json.dumps(response))


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    monkeypatch.setattr(arax_xcrg_tf_store, "_leave_until", {})
    monkeypatch.setattr(arax_xcrg_compact, "RETRY_DELAY", 0)


@pytest.fixture
def graph(mocker):
    graph = Graph()
    transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200, json=graph.answer(json.loads(request.read()))
        )
    )
    mocker.patch.object(
        httpx, "AsyncClient", functools.partial(httpx.AsyncClient, transport=transport)
    )
    return graph


@pytest.fixture
def store(graph, tmp_path):
    path = str(tmp_path / "tf.sqlite")
    built = asyncio.run(
        arax_xcrg_tf_store.build(
            path, "http://retriever.test/query", arax_xcrg_tf_store.package_tfs()
        )
    )
    assert built["pairs"] > 100
    assert built["graph_version"] == graph.version
    assert not os.path.exists(f"{path}.part")
    graph.requests.clear()
    return path


def _by_answer(response: dict) -> list:
    """Each answer, in order, with what supports it. Support graph ids hash the
    order of their edges, which the two ways of joining don't share."""
    message = response["message"]
    edges = message["knowledge_graph"]["edges"]
    out = []
    for result in message["results"]:
        direct, support = set(), set()
        for analysis in result["analyses"]:
            for binding in analysis["edge_bindings"].values():
                for key in binding["ids"]:
                    if key.startswith("xcrg_inferred_edge"):
                        [graphs] = [
                            a["value"]
                            for a in edges[key]["attributes"]
                            if a["attribute_type_id"] == "biolink:support_graphs"
                        ]
                        for graph_id in graphs:
                            support.update(
                                message["auxiliary_graphs"][graph_id]["edges"]
                            )
                    else:
                        direct.add(key)
        assert (direct | support) <= edges.keys()
        out.append((json.dumps(result["node_bindings"]), direct, support))
    return out


def _queries():
    pinned_gene = package_case._query()
    pinned_chemical = package_case._query()
    nodes = pinned_chemical["message"]["query_graph"]["nodes"]
    nodes["chem"]["ids"] = [CHEMICAL]
    del nodes["gene"]["ids"]
    return {"gene": pinned_gene, "chemical": pinned_chemical}


@pytest.mark.parametrize("pinned", ["gene", "chemical"])
def test_the_store_gives_the_two_hop_lookups_answer(
    databases, graph, store, pinned
):  # noqa: F811
    query, config = _queries()[pinned], package_case._config(databases)
    reporter = xcrg.Stub_Reporter()
    ngd._NGD_NEIGHBOR_CACHE.clear()
    pmid._PMID_CACHE.clear()
    expected = _by_answer(arax_xcrg_compact.run_query(query, config, reporter))
    graph.requests.clear()

    answer = _by_answer(arax_xcrg_tf_store.run_query(query, config, reporter, store))

    assert len(expected) > (20 if pinned == "gene" else 1)
    assert any(support for _, _, support in expected)
    assert sorted(answer, key=lambda a: a[0]) == sorted(expected, key=lambda a: a[0])
    assert len(graph.requests) == 3
    # The isoform's edges are part of what is compared
    if pinned == "gene":
        assert any(k.endswith("_sub") for _, _, s in expected for k in s)


def test_the_store_is_only_for_the_queries_it_was_built_for():
    queries = _queries()
    assert arax_xcrg_tf_store.pinned_hop(queries["gene"]) == "chem_tf"
    assert arax_xcrg_tf_store.pinned_hop(queries["chemical"]) == "tf_gene"
    narrower = queries["gene"]
    narrower["message"]["query_graph"]["nodes"]["chem"]["categories"] = ["biolink:Drug"]
    assert arax_xcrg_tf_store.pinned_hop(narrower) is None


def _try(databases, path, pinned="gene"):
    return arax_xcrg_tf_store.try_query(
        _queries()[pinned],
        package_case._config(databases),
        xcrg.Stub_Reporter(),
        path,
    )


def test_a_file_that_describes_the_graph_is_used(databases, graph, store):  # noqa: F811
    assert _try(databases, store)["message"]["results"]
    assert len(graph.requests) == 3


@pytest.mark.parametrize("version", ["2026-10-05", None])
def test_a_file_for_another_graph_is_not_used(
    databases, graph, store, version, monkeypatch
):  # noqa: F811
    graph.version = version
    assert _try(databases, store) is None
    assert len(graph.requests) == 3
    # and the next queries don't make three lookups to find out again...
    assert _try(databases, store) is None
    assert len(graph.requests) == 3
    # ...until it is time to look again
    graph.version = "2026-09-28"
    monkeypatch.setattr(arax_xcrg_tf_store, "_leave_until", {store: 0})
    assert _try(databases, store)["message"]["results"]


def test_a_pinned_gene_that_is_a_tf_uses_the_file(
    databases, graph, store
):  # noqa: F811
    query = _queries()["gene"]
    query["message"]["query_graph"]["nodes"]["gene"]["ids"] = [graph.tfs[3]]
    answer = arax_xcrg_tf_store.try_query(
        query, package_case._config(databases), xcrg.Stub_Reporter(), store
    )
    assert answer["message"]["results"]
    assert len(graph.requests) == 3


@pytest.mark.parametrize(
    "name, value", [("format", "0"), ("xcrg_version", "0"), ("tf_list", '["X:1"]')]
)
def test_a_file_built_with_something_else_is_not_used(
    databases, graph, store, name, value
):  # noqa: F811
    con = sqlite3.connect(store)
    con.execute("UPDATE meta SET value = ? WHERE key = ?", (value, name))
    con.commit()
    con.close()
    assert _try(databases, store) is None
    assert graph.requests == []


@pytest.mark.parametrize("content", [None, b"", b"<html>404</html>" * 100])
def test_a_missing_or_broken_file_is_not_used(
    databases, graph, tmp_path, content
):  # noqa: F811
    path = tmp_path / "tf.sqlite"
    if content is not None:
        path.write_bytes(content)
    assert _try(databases, str(path)) is None
    assert graph.requests == []
    assert path.exists() == (content is not None)


def _build(graph, path):
    return asyncio.run(
        arax_xcrg_tf_store.build(str(path), "http://retriever.test/query", graph.tfs)
    )


def test_a_file_needs_one_known_graph_version(graph, tmp_path, monkeypatch):
    graph.version = None
    with pytest.raises(arax_xcrg_tf_store.Unusable):
        _build(graph, tmp_path / "a.sqlite")
    answer, versions = graph.answer, iter("ab" * 100)

    def changing(query):  # the graph is replaced during the build
        graph.version = next(versions)
        return answer(query)

    monkeypatch.setattr(graph, "answer", changing)
    with pytest.raises(arax_xcrg_tf_store.Unusable):
        _build(graph, tmp_path / "b.sqlite")
    assert os.listdir(tmp_path) == []


def test_a_partial_answer_does_not_make_a_file(graph, tmp_path):
    graph.status = "Timeout"
    with pytest.raises(RuntimeError, match="Timeout"):
        _build(graph, tmp_path / "a.sqlite")
    assert not (tmp_path / "a.sqlite").exists()


@pytest.mark.parametrize("failure", [502, 503, httpx.ConnectError, httpx.ReadError])
@pytest.mark.parametrize("times", [1, 2])
def test_a_lookup_that_fails_is_asked_again_once(
    databases, graph, store, monkeypatch, failure, times
):  # noqa: F811
    post, left = httpx.AsyncClient.func.post, [times]

    async def flaky(self, url, **kwargs):
        # the direct lookup is the only one without the TF list
        if "tf" not in json.dumps(kwargs["json"]["message"]) and left[0]:
            left[0] -= 1
            if isinstance(failure, int):
                return httpx.Response(failure, request=httpx.Request("POST", url))
            raise failure("gone")
        return await post(self, url, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient.func, "post", flaky)

    if times == 1:
        assert _try(databases, store)["message"]["results"]
    else:
        with pytest.raises(httpx.HTTPError):
            _try(databases, store)


def test_a_timeout_is_not_asked_again(
    databases, graph, store, monkeypatch
):  # noqa: F811
    asked = []

    async def slow(self, url, **kwargs):
        asked.append(kwargs)
        raise httpx.ReadTimeout("slow")

    monkeypatch.setattr(httpx.AsyncClient.func, "post", slow)
    with pytest.raises(httpx.ReadTimeout):
        _try(databases, store)
    assert len(asked) <= 3


@pytest.fixture
def connect(databases, graph, monkeypatch):  # noqa: F811
    """ARAX's connect(action=xcrg), with the TF file at a given path."""
    from shepherd_utils.arax import ARAX_connect
    from shepherd_utils.arax.ARAX_messenger import ARAXMessenger
    from shepherd_utils.arax.ARAX_response import ARAXResponse

    config = package_case._config(databases)
    monkeypatch.setattr(settings, "arax_kp_cache_enabled", False)
    monkeypatch.setattr(
        ARAX_connect, "get_xcrg_retriever_url", lambda _: config.retriever_url
    )
    monkeypatch.setattr(
        ARAX_connect, "get_curie_ngd_path", lambda: str(config.curie_ngd_db_file)
    )
    monkeypatch.setattr(
        ARAX_connect,
        "get_curie_to_pmids_path",
        lambda: str(config.curie_to_pmids_db_file),
    )

    def run(path, last=True):
        monkeypatch.setattr(arax_xcrg_tf_store, "file_path", lambda: path)
        response = ARAXResponse()
        messenger = ARAXMessenger()
        messenger.create_envelope(response)
        message = _queries()["gene"]["message"]
        response.envelope.message = messenger.from_dict(message)
        connect = ARAX_connect.ARAXConnect()
        connect.is_last_step = last
        connect.apply(response, {"action": "xcrg"})
        assert response.status == "OK", response.show()
        return response

    return run


def test_arax_asks_for_every_lookup_when_the_file_is_stale(connect, graph, store):
    fresh = connect(store)
    assert len(graph.requests) == 3
    graph.requests.clear()

    graph.version = "2026-10-05"
    stale = connect(store)
    assert len(graph.requests) == 3 + 7
    assert any("TF edge file is not used" in m["message"] for m in stale.messages)
    graph.requests.clear()
    again = connect(store)
    assert len(graph.requests) == 7

    for response in (stale, again):
        assert response.total_results_count == fresh.total_results_count > 20


def test_without_a_file_arax_asks_for_every_lookup(connect, graph, tmp_path):
    response = connect(str(tmp_path / "none.sqlite"))
    assert len(graph.requests) == 7
    assert response.total_results_count > 20
    assert not any("TF edge file" in m["message"] for m in response.messages)


@pytest.mark.parametrize("last", [True, False])
def test_a_later_step_gets_arax_objects(connect, store, last):
    """The answer stays plain dicts only when nothing in the plan reads it."""
    from shepherd_utils.arax.openapi_server.models.edge import Edge

    response = connect(store, last)
    graph = response.envelope.message.knowledge_graph
    kinds = {type(edge) for edge in graph.edges.values()}
    assert kinds == ({dict} if last else {Edge})


def test_the_worker_starts_without_the_file(mocker):
    from shepherd_utils import data_download
    from workers.arax import worker

    ensure = mocker.patch.object(worker, "ensure_arax_dbs", side_effect=OSError("404"))
    logger = mocker.Mock()

    worker.ensure_tf_edges(logger)
    ensure.assert_called_once_with([data_download.ARAX_XCRG_TF_EDGES], logger)
    assert "404" in logger.warning.call_args.args[0]


@pytest.fixture
def shared_file(monkeypatch, tmp_path):
    """A file in arax_dbs_dir, and an empty local disk."""
    from shepherd_utils import data_download

    monkeypatch.setattr(settings, "arax_dbs_dir", str(tmp_path / "shared"))
    monkeypatch.setattr(
        data_download.tempfile, "gettempdir", lambda: str(tmp_path / "local")
    )
    path = data_download.arax_db_path(data_download.ARAX_XCRG_TF_EDGES)
    os.makedirs(os.path.dirname(path))
    with open(path, "wb") as f:
        f.write(b"x" * ((1 << 22) + 5))
    return path


def test_the_worker_copies_the_file_to_its_own_disk(mocker, shared_file, tmp_path):
    from workers.arax import worker

    mocker.patch.object(worker, "ensure_arax_dbs")
    logger = mocker.Mock()
    assert arax_xcrg_tf_store.file_path() == shared_file
    worker.ensure_tf_edges(logger)
    logger.warning.assert_not_called()
    local = arax_xcrg_tf_store.file_path()
    assert local.startswith(str(tmp_path / "local"))
    assert os.listdir(os.path.dirname(local)) == [os.path.basename(local)]
    assert os.path.getsize(local) == os.path.getsize(shared_file)

    # A restart keeps it, and a new release's file replaces it
    made = os.stat(local).st_ino
    worker.ensure_tf_edges(logger)
    assert os.stat(local).st_ino == made
    with open(shared_file, "wb") as f:
        f.write(b"new")
    worker.ensure_tf_edges(logger)
    with open(local, "rb") as f:
        assert f.read() == b"new"


def test_without_a_copy_queries_read_the_shared_file(mocker, shared_file):
    from shepherd_utils import data_download
    from workers.arax import worker

    mocker.patch.object(worker, "ensure_arax_dbs")
    logger = mocker.Mock()
    worker.ensure_tf_edges(logger)
    with open(shared_file, "wb") as f:
        f.write(b"new")  # so the copy is outdated
    mocker.patch.object(data_download.shutil, "copy2", side_effect=OSError("disk full"))
    worker.ensure_tf_edges(logger)
    assert "disk full" in logger.warning.call_args.args[0]
    assert arax_xcrg_tf_store.file_path() == shared_file


def test_equal_scores_are_ordered_by_curie():
    """However the answers were found, and whatever order their edges were
    summed in."""
    answers = []
    for curie, score in (
        ("C:2", 0.1 + 0.2 + 0.3),
        ("C:1", 0.3 + 0.2 + 0.1),
        ("C:3", 9),
    ):
        answer = arax_xcrg_compact._Answer(curie, GENE)
        answer.score = score
        answers.append(answer)
    assert answers[0].score != answers[1].score
    for order in (answers, answers[::-1]):
        ranked = sorted(order, key=arax_xcrg_compact.rank_key)
        assert [a.source for a in ranked] == ["C:3", "C:1", "C:2"]
