"""shepherd_utils/arax_pathfinder_patches.py: the pathfinder's neighbour
pmid_length lookup, answered from memory, returns what the package's query
returns."""

import contextlib
import json
import pickle
import queue
import random
import shutil
import sqlite3
import sys
import threading
import time
from importlib import metadata
from pathlib import Path
from unittest import mock

import pytest

# test_arax_pathfinder.py stands a stub in for the package when it is the
# first to want it; these tests need the package itself.
for _name in [n for n in sys.modules if n.split(".")[0] == "pathfinder"]:
    if getattr(sys.modules[_name], "__file__", None) is None:
        del sys.modules[_name]

from pathfinder.core import BidirectionalPathFinder  # noqa: E402
from pathfinder.core import BreadthFirstSearch  # noqa: E402
from pathfinder.core.model.Edge import Edge  # noqa: E402
from pathfinder.core.model.Node import Node  # noqa: E402
from pathfinder.core.model.Path import Path as SearchPath  # noqa: E402
from pathfinder.core.model.PathContainer import PathContainer  # noqa: E402
from pathfinder.core.repo import RetrieverRepo  # noqa: E402
from pathfinder.core.repo.NGDRepository import NGDRepository  # noqa: E402
from pathfinder.core.repo.NodeDegreeRepo import NodeDegreeRepo  # noqa: E402

from shepherd_utils import arax_pathfinder_patches as patches  # noqa: E402

REQUIREMENTS = Path(__file__).resolve().parents[2] / "workers/arax_pathfinder"


@pytest.fixture
def ngd_db(tmp_path):
    """curie_ngd as the pathfinder reads it: pmid_length after the adjacency
    list, many nodes sharing a pmid_length, some curies with no row."""
    rng = random.Random(7)
    path = tmp_path / "curie_ngd.sqlite"
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE curie_ngd (curie TEXT PRIMARY KEY, ngd TEXT, pmid_length INTEGER)"
    )
    prefixes = ["NCBIGene", "CHEBI", "MONDO", "UMLS", "PUBCHEM.COMPOUND"]
    rows = [
        (
            f"{rng.choice(prefixes)}:{n}",
            json.dumps(
                [[f"X:{rng.randrange(50)}", rng.random(), 2]] * rng.randrange(4)
            ),
            rng.choice([1, 1, 1, 2, 5, 5, 40, 900, 15000]),
        )
        for n in range(3000)
    ]
    con.executemany("INSERT INTO curie_ngd VALUES (?, ?, ?)", rows)
    con.commit()
    con.close()
    patches._lengths.clear()
    yield str(path), [row[0] for row in rows]
    patches._lengths.clear()


@pytest.fixture
def installed():
    assert patches.install()
    yield
    assert NGDRepository.get_curies_pmid_length.__name__ == "get_curies_pmid_length"


def the_package_as_released(owner=NGDRepository):
    (found,) = [r for r in patches.replaced() if r[0] is owner]
    return mock.patch.object(owner, found[1], found[2])


CATEGORIES = [f"biolink:{c}" for c in ("NamedThing", "Gene", "Drug", "Disease", "Ω")]


@pytest.fixture
def degree_db(tmp_path):
    """The tier0 overlay database's neighbors table: a JSON object of counts
    per node, some empty, beside another table the pathfinder never reads."""
    rng = random.Random(11)
    path = tmp_path / "overlay.sqlite"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE neighbors (id TEXT PRIMARY KEY, neighbor_counts TEXT)")
    con.execute("CREATE TABLE other (x)")
    rows = []
    for n in range(2500):
        chosen = rng.sample(CATEGORIES, rng.randrange(len(CATEGORIES) + 1))
        counts = {c: rng.choice([0, 1, 7, 12345, 3_000_000_000]) for c in chosen}
        rows.append(
            (f"{rng.choice(['MONDO', 'CHEBI', 'UMLS'])}:{n}", json.dumps(counts))
        )
    con.executemany("INSERT INTO neighbors VALUES (?, ?)", rows)
    con.commit()
    con.close()
    patches._degrees.clear()
    yield str(path), [row[0] for row in rows]
    patches._degrees.clear()


def test_degrees_from_memory_are_the_packages(degree_db, installed):
    path, curies = degree_db
    rng = random.Random(3)
    repo = NodeDegreeRepo(path)
    assert patches.ensure_degrees(path)
    assert len(patches.load_degrees(path)) == 2500  # as the worker does
    asks = [
        [],
        [curies[0]],
        rng.sample(curies, 1200),
        rng.sample(curies, 30) + ["NO:ROW"] + curies[:5] + ["NO:OTHER"],
        curies[:20] + curies[:20],
    ]
    for ask in asks:
        for batch_size in (10000, 7):
            with the_package_as_released(NodeDegreeRepo):
                expected = repo.get_degrees_by_node(list(ask), batch_size)
            with mock.patch.object(sqlite3, "connect", side_effect=AssertionError):
                got = repo.get_degrees_by_node(list(ask), batch_size)
            assert got == expected
            assert list(got) == list(expected)  # filled in the same order
            for curie in got:
                assert list(got[curie].items()) == list(expected[curie].items())
                assert all(type(v) is int for v in got[curie].values())
    # a caller changing its answer does not change the next one
    got[curies[0]]["biolink:Changed"] = 1
    assert "biolink:Changed" not in repo.get_degrees_by_node([curies[0]])[curies[0]]


def test_without_the_degrees_file_the_packages_query_runs(degree_db, installed):
    path, curies = degree_db
    repo = NodeDegreeRepo(path)
    assert patches.load_degrees(path) is None
    with the_package_as_released(NodeDegreeRepo):
        expected = repo.get_degrees_by_node(curies[:40] + ["NO:ROW"])
    assert repo.get_degrees_by_node(curies[:40] + ["NO:ROW"]) == expected


def test_degrees_are_rewritten_when_the_database_changes(degree_db):
    path, curies = degree_db
    assert patches.ensure_degrees(path)
    written = Path(patches.degrees_path(path)).stat().st_mtime_ns
    assert patches.ensure_degrees(path)
    assert Path(patches.degrees_path(path)).stat().st_mtime_ns == written

    con = sqlite3.connect(path)
    con.execute("INSERT INTO neighbors VALUES ('NEW:1', '{\"biolink:Gene\": 4}')")
    con.commit()
    con.close()
    assert patches.ensure_degrees(path)
    assert patches.load_degrees(path).get("NEW:1") == {"biolink:Gene": 4}


def test_a_count_that_is_not_a_whole_number_leaves_the_package_alone(degree_db, caplog):
    path, _ = degree_db
    con = sqlite3.connect(path)
    con.execute("INSERT INTO neighbors VALUES ('ODD:1', '{\"biolink:Gene\": 1.5}')")
    con.commit()
    con.close()
    assert not patches.ensure_degrees(path)
    assert "Could not write" in caplog.text
    assert patches.load_degrees(path) is None
    assert not list(Path(path).parent.glob("*.partial*"))


def test_the_patched_version_is_the_pinned_one():
    pins = (REQUIREMENTS / "requirements.txt").read_text()
    assert f"{patches.PACKAGE}=={patches.PATCHED_VERSION}" in pins
    assert metadata.version(patches.PACKAGE) == patches.PATCHED_VERSION


def test_another_version_is_left_unpatched(monkeypatch, caplog):
    monkeypatch.setattr(patches, "_installed", False)
    monkeypatch.setattr(patches.metadata, "version", lambda name: "9.9.9")
    assert not patches.install()
    assert "runs unpatched" in caplog.text


@pytest.mark.parametrize("limit", [-1, 1, 7, 250, 5000])
def test_lengths_from_memory_are_the_packages(ngd_db, installed, limit):
    path, curies = ngd_db
    rng = random.Random(limit)
    repo = NGDRepository(path)
    assert patches.ensure_pmid_lengths(path)
    assert len(patches.load_pmid_lengths(path)) == 3000  # as the worker does
    asks = [
        [],
        curies[:5],
        rng.sample(curies, 2500),  # more than one chunk of 900
        rng.sample(curies, 40) + ["NO:ROW", "NO:OTHER"],
        curies[:30] + curies[:30],  # repeated
    ]
    for ask in asks:
        with the_package_as_released():
            expected = repo.get_curies_pmid_length(list(ask), limit)
        with mock.patch.object(sqlite3, "connect", side_effect=AssertionError):
            got = repo.get_curies_pmid_length(list(ask), limit)
        assert got == expected


def test_without_the_file_the_packages_query_runs(ngd_db, installed):
    path, curies = ngd_db
    repo = NGDRepository(path)
    assert patches.load_pmid_lengths(path) is None
    with the_package_as_released():
        expected = repo.get_curies_pmid_length(curies[:50])
    assert repo.get_curies_pmid_length(curies[:50]) == expected


def test_the_file_is_written_once_and_again_when_the_database_changes(ngd_db):
    path, curies = ngd_db
    assert patches.ensure_pmid_lengths(path)
    written = Path(patches.sidecar_path(path)).stat().st_mtime_ns
    assert patches.ensure_pmid_lengths(path)
    assert Path(patches.sidecar_path(path)).stat().st_mtime_ns == written
    assert patches.load_pmid_lengths(path)[curies[0]] is not None

    con = sqlite3.connect(path)
    con.execute("INSERT INTO curie_ngd VALUES ('NEW:1', '[]', 77)")
    con.commit()
    con.close()
    assert not patches._is_current(path)
    assert patches.ensure_pmid_lengths(path)
    assert patches.load_pmid_lengths(path)["NEW:1"] == 77


def test_a_database_that_cannot_be_read_leaves_the_package_alone(tmp_path, caplog):
    assert not patches.ensure_pmid_lengths(str(tmp_path / "missing.sqlite"))
    assert "Could not write" in caplog.text
    assert not list(tmp_path.glob("*.partial"))


def test_a_spawned_search_process_gets_the_replacements(installed):
    """The pathfinder hands its search processes this module's entry point,
    which installs before running the package's."""
    assert BidirectionalPathFinder.run_bfs_process is patches.run_bfs_process
    original = [o for _, name, o in patches.replaced() if name == "run_bfs_process"]
    with mock.patch.object(patches, "_replaced", [(None, "run_bfs_process", print)]):
        assert patches.run_bfs_process() is None
    assert original and original[0].__module__ == BidirectionalPathFinder.__name__


def test_small_counts_are_held_as_32_bit_and_read_back_the_same(tmp_path):
    path = str(tmp_path / "overlay.sqlite")
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE neighbors (id TEXT PRIMARY KEY, neighbor_counts TEXT)")
    rows = {"A:1": {"biolink:Gene": 2**31 - 1, "biolink:Drug": 0}, "B:1": {}}
    con.executemany(
        "INSERT INTO neighbors VALUES (?, ?)",
        [(curie, json.dumps(counts)) for curie, counts in rows.items()],
    )
    con.commit()
    con.close()
    patches._degrees.pop(path, None)
    assert patches.ensure_degrees(path)
    degrees = patches.load_degrees(path)
    assert degrees.counts.dtype.itemsize == 4
    assert {curie: degrees.get(curie) for curie in rows} == rows
    assert degrees.get("NO:ROW") is None
    patches._degrees.pop(path, None)


def _everything_as_released():
    stack = contextlib.ExitStack()
    for owner, name, original in patches.replaced():
        stack.enter_context(mock.patch.object(owner, name, original))
    return stack


def _described(paths):
    return [
        (
            str(path),
            path.path_limit,
            path.node.id if path.node else None,
            [
                (
                    *(
                        (n.id, n.name, n.degree, n.category)
                        for n in (edge.source, edge.target)
                    ),
                    edge.weight,
                    edge.weight_bar,
                )
                for edge in path.edges
            ],
        )
        for path in paths
    ]


def _search_side(start, seed, universe=400, fan=60, top=12):
    """What one search process returns: the paths of one and two hops from
    ``start``, by the node they end at."""
    rng = random.Random(seed)
    container = PathContainer()

    def node(n):
        return Node(f"N:{n}", f"name {n}", rng.randrange(1, 5000), "Gene")

    first = SearchPath.from_curie(2, Node(start, start, 100, "Disease"))
    container.add_new_path(first)
    one_hop = []
    for n in rng.sample(range(universe), fan):
        edge = Edge(first.node, node(n), rng.random(), rng.random())
        one_hop.append(first.make_new_path(edge))
        container.add_new_path(one_hop[-1])
    for path in one_hop[:top]:
        for n in rng.sample(range(universe), fan):
            target = node(n)
            if target not in path.node_set():
                edge = Edge(path.edges[-1].target, target, rng.random(), None)
                container.add_new_path(path.make_new_path(edge, 0))
    return container


def _joined(mocker):
    """find_all_paths over two made-up search results."""
    sides = {"A:1": _search_side("A:1", 1), "B:1": _search_side("B:1", 2)}

    class Searches:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def submit(self, function, hops, node_id, *args):
            return mock.Mock(result=lambda: (sides[node_id], {}))

    mocker.patch.object(
        BidirectionalPathFinder, "ProcessPoolExecutor", lambda **kwargs: Searches()
    )
    finder = BidirectionalPathFinder.BidirectionalPathFinder(
        "retriever:http://x", "sqlite:a", "sqlite:b", 75, 10000, mock.Mock(), "dev"
    )
    paths, _ = finder.find_all_paths("A:1", "B:1", hops_numbers=4)
    return sides, paths


def test_the_paths_found_and_joined_are_the_packages(installed, mocker):
    with _everything_as_released():
        package_sides, package_paths = _joined(mocker)
    sides, paths = _joined(mocker)

    assert len(paths) > 500
    assert {len(path.edges) for path in paths} == {2, 3, 4}
    assert _described(paths) == _described(package_paths)  # in the same order
    for start in sides:
        for end, found in sides[start].path_dict.items():
            assert _described(found) == _described(package_sides[start].path_dict[end])


def test_a_search_side_is_the_same_after_pickling_and_smaller(installed):
    with _everything_as_released():
        package = pickle.dumps(_search_side("A:1", 1))
    patched = pickle.dumps(_search_side("A:1", 1))

    assert len(patched) < len(package)
    for mine, theirs in zip(
        pickle.loads(patched).path_dict.values(),
        pickle.loads(package).path_dict.values(),
    ):
        assert _described(mine) == _described(theirs)


@pytest.mark.parametrize("path_limit", [None, 0, 3])
def test_a_longer_path_leaves_the_path_it_extends_as_it_was(installed, path_limit):
    start, middle, end = (Node(f"N:{n}", f"n{n}", n + 1, "Gene") for n in range(3))
    path = SearchPath.from_curie(2, start).make_new_path(Edge(start, middle, 0.5, 0.25))
    before = _described([path])
    edge = Edge(middle, end, 0.1, None)

    longer = path.make_new_path(edge, path_limit)
    with _everything_as_released():
        expected = path.make_new_path(edge, path_limit)

    assert _described([longer]) == _described([expected])
    assert type(longer) is SearchPath
    assert longer.edges is not path.edges
    assert _described([path]) == before
    longer.edges.append(Edge(end, start, 0.9, 0.9))
    assert _described([path]) == before


class _Expansions:
    """A stand-in for the pathfinder's repo: get_edges asks Retriever as
    RetrieverRepo does, then does its own work. Counts how many threads are
    in each part at once."""

    def __init__(self, mocker, fail_on=None):
        self.lock = threading.Lock()
        self.working = self.most_working = 0
        self.asking = self.most_asking = 0
        self.fail_on = fail_on
        module = RetrieverRepo.requests  # the package's, or the stand-in for it
        mocker.patch.object(getattr(module, "_requests", module), "post", self.answer)

    def answer(self, url, **kwargs):
        with self.lock:
            self.asking += 1
            self.most_asking = max(self.most_asking, self.asking)
        time.sleep(0.05)
        with self.lock:
            self.asking -= 1
        return url

    def work(self):
        with self.lock:
            self.working += 1
            self.most_working = max(self.most_working, self.working)
        time.sleep(0.002)
        with self.lock:
            self.working -= 1

    def get_edges(self, curie):
        self.work()
        assert RetrieverRepo.requests.post(curie, timeout=1) == curie
        if curie == self.fail_on:
            raise ValueError("no answer")
        self.work()
        source = Node(curie)
        if curie == "START":
            targets = [Node(f"N:{n}") for n in range(12)]
        else:
            targets = [Node(f"{curie}/{n}") for n in range(3)]
        return [Edge(source, target, 0.5, 0.5) for target in targets], {}


def _search(repo):
    container, paths = PathContainer(), queue.Queue()
    first = SearchPath.from_curie(2, Node("START"))
    paths.put(first)
    container.add_new_path(first)
    BreadthFirstSearch.traverse(repo, paths, container, 75)
    return sorted(str(p) for found in container.path_dict.values() for p in found)


def test_expansions_take_turns_and_their_retriever_requests_overlap(installed, mocker):
    repo = _Expansions(mocker)
    found = _search(repo)

    assert repo.most_working == 1
    assert repo.most_asking > 1
    assert len(found) == 1 + 12 + 36

    with _everything_as_released():
        package = _Expansions(mocker)
        assert _search(package) == found
    assert package.most_working > 1


def test_a_failed_expansion_gives_its_turn_back(installed, mocker):
    with pytest.raises(RuntimeError, match="no answer"):
        _search(_Expansions(mocker, fail_on="N:3"))
    assert not patches._turn.locked()
    assert len(_search(_Expansions(mocker))) == 49


def test_a_request_outside_an_expansion_is_the_packages(installed, mocker):
    post = mocker.patch.object(RetrieverRepo.requests._requests, "post")
    assert RetrieverRepo.requests.post("url", json={}) is post.return_value
    post.assert_called_once_with("url", json={})
    assert not patches._turn.locked()
    assert RetrieverRepo.requests.exceptions.HTTPError.__name__ == "HTTPError"


@pytest.fixture
def mapped(tmp_path, monkeypatch, ngd_db, degree_db):
    """Both tables laid out as arrays, on a disk of the test's own."""
    monkeypatch.setattr(patches.tempfile, "tempdir", str(tmp_path / "local"))
    (tmp_path / "local").mkdir()
    assert patches.ensure_pmid_lengths(ngd_db[0])
    assert patches.ensure_degrees(degree_db[0])
    assert patches.ensure_mapped(ngd_db[0], degree_db[0])
    yield ngd_db, degree_db
    patches._lengths.clear()
    patches._degrees.clear()


@pytest.mark.parametrize("limit", [-1, 7, 5000])
def test_mapped_lengths_are_the_packages(mapped, installed, limit):
    (path, curies), _ = mapped
    rng = random.Random(limit)
    repo = NGDRepository(path)
    lengths = patches.load_pmid_lengths(path)
    assert isinstance(lengths, patches.MappedLengths) and len(lengths) == 3000
    assert curies[0] in lengths and "NO:ROW" not in lengths
    asks = [
        [],
        curies[:5],
        rng.sample(curies, 2500),
        rng.sample(curies, 40) + ["NO:ROW", "NO:OTHER"],
        curies[:30] + curies[:30],
        ["NO:ROW"],
    ]
    for ask in asks:
        with the_package_as_released():
            expected = repo.get_curies_pmid_length(list(ask), limit)
        with mock.patch.object(sqlite3, "connect", side_effect=AssertionError):
            got = repo.get_curies_pmid_length(list(ask), limit)
        assert got == expected
        assert all(type(length) is int for _, length in got)


def test_mapped_degrees_are_the_packages(mapped, installed):
    _, (path, curies) = mapped
    rng = random.Random(3)
    repo = NodeDegreeRepo(path)
    degrees = patches.load_degrees(path)
    assert isinstance(degrees, patches.MappedDegrees) and len(degrees) == 2500
    assert degrees.get("NO:ROW") is None
    asks = [
        [],
        [curies[0]],
        rng.sample(curies, 1200),
        rng.sample(curies, 30) + ["NO:ROW"] + curies[:5] + ["NO:OTHER"],
        curies[:20] + curies[:20],
    ]
    for ask in asks:
        for batch_size in (10000, 7):
            with the_package_as_released(NodeDegreeRepo):
                expected = repo.get_degrees_by_node(list(ask), batch_size)
            with mock.patch.object(sqlite3, "connect", side_effect=AssertionError):
                got = repo.get_degrees_by_node(list(ask), batch_size)
            assert got == expected
            assert list(got) == list(expected)
            for curie in got:
                assert list(got[curie].items()) == list(expected[curie].items())
                assert all(type(v) is int for v in got[curie].values())
    got[curies[0]]["biolink:Changed"] = 1
    assert "biolink:Changed" not in repo.get_degrees_by_node([curies[0]])[curies[0]]


def test_arrays_of_a_database_that_changed_are_not_used(mapped):
    (ngd_path, _), (degree_path, _) = mapped
    written = Path(patches.mapped_path(ngd_path, "pmid_length"), "meta.json")
    before = written.stat().st_mtime_ns
    assert patches.ensure_mapped(ngd_path, degree_path)  # nothing to do
    assert written.stat().st_mtime_ns == before

    con = sqlite3.connect(ngd_path)
    con.execute("INSERT INTO curie_ngd VALUES ('NEW:1', '[]', 77)")
    con.commit()
    con.close()
    patches._lengths.clear()
    assert patches.load_pmid_lengths(ngd_path) is None  # neither file is current

    assert patches.ensure_pmid_lengths(ngd_path)
    assert patches.ensure_mapped(ngd_path, degree_path)
    assert patches.load_pmid_lengths(ngd_path)["NEW:1"] == 77
    assert isinstance(patches.load_degrees(degree_path), patches.MappedDegrees)


def test_without_the_files_beside_the_databases_nothing_is_laid_out(
    tmp_path, monkeypatch, ngd_db, degree_db, caplog
):
    monkeypatch.setattr(patches.tempfile, "tempdir", str(tmp_path / "local"))
    assert not patches.ensure_mapped(ngd_db[0], degree_db[0])
    assert caplog.text.count("Could not lay out") == 2
    assert patches.load_pmid_lengths(ngd_db[0]) is None
    assert patches.load_degrees(degree_db[0]) is None
    assert not list((tmp_path / "local").rglob("*.npy"))


def test_two_curies_with_one_hash_are_not_laid_out(mapped, monkeypatch, caplog):
    (ngd_path, _), (degree_path, _) = mapped
    import numpy as np

    shutil.rmtree(patches.mapped_path(ngd_path, "pmid_length"))
    monkeypatch.setattr(
        patches, "_hashes", lambda curies: np.ones((len(curies), 2), dtype=np.uint64)
    )
    assert not patches.ensure_mapped(ngd_path, degree_path)
    assert "share a hash" in caplog.text
    assert isinstance(patches.load_pmid_lengths(ngd_path), dict)  # read as before
    assert not list(Path(patches.mapped_path(ngd_path, "x")).parent.glob("*.partial"))
