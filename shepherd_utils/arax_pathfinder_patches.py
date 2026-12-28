"""Faster neighbour lookups for ARAX's pathfinder (catrax-pathfinder).

For every node it expands, the pathfinder looks up two things about each of
the node's neighbours, up to 10,000 of them, and through the worker's mount
each lookup is a slow read. Profiled inside the worker's container, the two
were 94% of an expansion, and expansions are most of a pathfinder query.

- ``NGDRepository.get_curies_pmid_length``: the neighbour's ``pmid_length``
  from the NGD database. In ``curie_ngd`` that column is stored after
  ``ngd``, the node's whole adjacency list as text, so SQLite has to walk the
  list's pages to reach it: a neighbour with a long list costs hundreds of
  page reads for one integer (81% of an expansion, 2.1 ms a neighbour).
- ``NodeDegreeRepo.get_degrees_by_node``: the neighbour's number of
  neighbours per Biolink category, a JSON object per node in the tier0
  overlay database's ``neighbors`` table (12.5% of an expansion, 0.33 ms a
  neighbour).

Here both are answered from memory. The worker writes two small files beside
the databases, once per database file (``ensure_pmid_lengths``,
``ensure_degrees``): ``(curie, pmid_length)``, and the degrees as arrays
(1.77 million nodes' counts are 930 MB as JSON text and a few hundred MB
as arrays). What the replacements return is what the package's queries
return.

The pathfinder starts two search processes for every query, and under the
worker's pool they are spawned, not forked: each starts with nothing loaded.
Reading the two files into each of them took 4 s of every query's search (13
s under load), on top of the pool child's own copy. So the worker also lays
the two tables out as arrays in a directory on the container's own disk
(``ensure_mapped``), which every process maps instead of reading: the pages
are the kernel's, shared by all of them, and opening them takes
milliseconds. A node is found by a 128-bit hash of its CURIE. Without that
directory the files beside the databases are read as before.

The package also deep-copies every path it extends or joins:

- ``Path.make_new_path``: a search extends a path by one edge on a deep copy
  of it, edges and nodes included, for every one of the 100,000 or so paths
  of a side.
- ``BidirectionalPathFinder.find_all_paths``: the join deep-copies one
  side's path for every pair of paths that meet (56% of the join, profiled
  on made-up results of a real query's size).

Nothing in the package changes an edge or a node once it is made, and a path
only ever gets a new edge list. So here the copies are shallow: a new path
has its own list of the same edges. The paths are the package's, edge for
edge and in the same order; they also cost less to send back from the search
processes, which pickle a shared edge once.

And a search runs its expansions on four threads (``traverse``), though all
but the Retriever request of an expansion is Python that holds the
interpreter lock: the threads take turns at it and pay for every handover.
On made-up data, 76 expansions' local work took 49 s and 84 s of CPU on four
threads, and 19 s and 31 s on one. Here an expansion (``process_path``) runs
one at a time, and gives its turn up only while it waits for Retriever
(``RetrieverRepo``'s ``requests.post``), so the requests still overlap.

The right fix is in the databases' build (``pmid_length`` before ``ngd``, or
in a table of its own) or in the package (reading each table once); this is
for the files and the release there are. It is written against one release:
with any other version installed nothing is replaced and a warning says so.
"""

import copy
import hashlib
import json
import logging
import os
import shutil
import sqlite3
import tempfile
import threading
import time
import types
from importlib import metadata

PACKAGE = "catrax-pathfinder"
PATCHED_VERSION = "3.1.0"
SIDECAR_SUFFIX = ".pmid_length.sqlite"
DEGREES_SUFFIX = ".degrees.npz"

logger = logging.getLogger(__name__)

_installed = False
# (module or class, name, the package's own) for each replacement
_replaced: list[tuple[object, str, object]] = []
# NGD database path -> {curie: pmid_length}, or None when there is no file
_lengths: dict[str, dict | None] = {}
# degree database path -> Degrees, or None when there is no file
_degrees: dict[str, "Degrees | None"] = {}
# Held by the one thread of a search process that is running an expansion's
# Python
_turn = threading.Lock()
_thread = threading.local()


def sidecar_path(ngd_path: str) -> str:
    return f"{ngd_path}{SIDECAR_SUFFIX}"


def _source_stamp(ngd_path: str) -> str:
    stat = os.stat(ngd_path)
    return f"{stat.st_size}:{stat.st_mtime_ns}"


def _is_current(ngd_path: str) -> bool:
    """Whether the file beside ``ngd_path`` was written from it as it is."""
    path = sidecar_path(ngd_path)
    if not os.path.exists(path):
        return False
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            row = con.execute("SELECT value FROM source WHERE key = 'stamp'").fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return False
    return row is not None and row[0] == _source_stamp(ngd_path)


def ensure_pmid_lengths(ngd_path: str, log: logging.Logger = logger) -> bool:
    """Write the ``(curie, pmid_length)`` file beside the NGD database, unless
    one written from this database is there. One pass over the database, which
    reads all of it; once per database file. Returns whether the file is
    there; on failure the package's own query is used."""
    try:
        if _is_current(ngd_path):
            return True
        started = time.perf_counter()
        log.info("Writing %s from %s", sidecar_path(ngd_path), ngd_path)
        partial = f"{sidecar_path(ngd_path)}.{os.getpid()}.partial"
        if os.path.exists(partial):
            os.remove(partial)
        source = sqlite3.connect(f"file:{ngd_path}?mode=ro", uri=True)
        out = sqlite3.connect(partial)
        try:
            out.execute(
                "CREATE TABLE pmid_length (curie TEXT PRIMARY KEY, pmid_length)"
                " WITHOUT ROWID"
            )
            out.execute("CREATE TABLE source (key TEXT PRIMARY KEY, value TEXT)")
            rows = source.execute("SELECT curie, pmid_length FROM curie_ngd")
            out.executemany("INSERT INTO pmid_length VALUES (?, ?)", rows)
            out.execute(
                "INSERT INTO source VALUES ('stamp', ?)", (_source_stamp(ngd_path),)
            )
            out.commit()
            count = out.execute("SELECT COUNT(*) FROM pmid_length").fetchone()[0]
        finally:
            out.close()
            source.close()
        os.replace(partial, sidecar_path(ngd_path))
        _lengths.pop(ngd_path, None)
        log.info(
            "pmid_length of %s nodes written in %.1f s",
            f"{count:,}",
            time.perf_counter() - started,
        )
        return True
    except Exception as error:  # the lookup then stays the package's
        log.warning("Could not write %s: %s", sidecar_path(ngd_path), error)
        return False


def load_pmid_lengths(ngd_path: str) -> dict | None:
    """The ``pmid_length`` of a database's nodes, opened once per process:
    the arrays mapped from the container's disk when ``ensure_mapped`` laid
    them out, else a dict read from the file beside the database; None when
    there is neither."""
    if ngd_path not in _lengths:
        lengths = None
        try:
            if _mapped_is_current(ngd_path, "pmid_length"):
                lengths = MappedLengths(mapped_path(ngd_path, "pmid_length"))
            elif _is_current(ngd_path):
                path = sidecar_path(ngd_path)
                con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
                try:
                    lengths = dict(con.execute("SELECT * FROM pmid_length"))
                finally:
                    con.close()
        except Exception as error:
            logger.warning("Could not read %s: %s", sidecar_path(ngd_path), error)
        _lengths[ngd_path] = lengths
    return _lengths[ngd_path]


def mapped_path(db_path: str, kind: str) -> str:
    """The directory of arrays for a database, on the container's own disk."""
    name = hashlib.sha1(os.path.abspath(db_path).encode()).hexdigest()[:16]
    root = os.path.join(tempfile.gettempdir(), "shepherd_arax_pathfinder")
    return os.path.join(root, f"{name}.{kind}")


def _hashes(curies):
    """Two 64-bit numbers per CURIE, as an (n, 2) array."""
    import numpy as np

    digest = hashlib.blake2b
    joined = b"".join(digest(c.encode(), digest_size=16).digest() for c in curies)
    return np.frombuffer(joined, dtype=np.uint64).reshape(-1, 2)


class _Index:
    """Which row a CURIE has, from arrays mapped from disk: the CURIEs'
    first hashes, sorted (no two alike: the directory is not written
    otherwise), their second hashes and their rows."""

    def __init__(self, directory):
        import numpy as np

        self.first = np.load(os.path.join(directory, "first.npy"), mmap_mode="r")
        self.second = np.load(os.path.join(directory, "second.npy"), mmap_mode="r")
        self.row = np.load(os.path.join(directory, "row.npy"), mmap_mode="r")

    def __len__(self) -> int:
        return len(self.first)

    def rows(self, curies):
        """For each CURIE its row, and whether it has one."""
        import numpy as np

        if not len(self.first):
            return np.zeros(len(curies), dtype=np.int64), np.zeros(len(curies), bool)
        hashes = _hashes(curies)
        at = np.searchsorted(self.first, hashes[:, 0])
        at[at == len(self.first)] = 0
        found = (self.first[at] == hashes[:, 0]) & (self.second[at] == hashes[:, 1])
        return self.row[at], found


def _write_index(directory, ids):
    import numpy as np

    hashes = _hashes(ids)
    order = np.argsort(hashes[:, 0], kind="stable")
    first = hashes[order, 0]
    if len(first) > 1 and (first[1:] == first[:-1]).any():
        raise ValueError("two CURIEs share a hash")
    np.save(os.path.join(directory, "first.npy"), first)
    np.save(os.path.join(directory, "second.npy"), hashes[order, 1])
    np.save(os.path.join(directory, "row.npy"), order.astype(np.int64))


def _mapped_is_current(db_path: str, kind: str) -> bool:
    try:
        with open(os.path.join(mapped_path(db_path, kind), "meta.json")) as file:
            return json.load(file)["stamp"] == _source_stamp(db_path)
    except (OSError, ValueError, KeyError):
        return False


def _write_mapped(db_path: str, kind: str, write, meta: dict) -> None:
    """Fill a new directory with ``write(directory)`` and put it in place."""
    target = mapped_path(db_path, kind)
    partial = f"{target}.{os.getpid()}.partial"
    shutil.rmtree(partial, ignore_errors=True)
    os.makedirs(partial)
    try:
        write(partial)
        with open(os.path.join(partial, "meta.json"), "w") as file:
            json.dump({**meta, "stamp": _source_stamp(db_path)}, file)
        shutil.rmtree(target, ignore_errors=True)
        os.replace(partial, target)
    finally:
        shutil.rmtree(partial, ignore_errors=True)


class MappedLengths:
    """``pmid_length`` by CURIE, from arrays mapped from disk."""

    def __init__(self, directory):
        import numpy as np

        self.index = _Index(directory)
        self.lengths = np.load(os.path.join(directory, "lengths.npy"), mmap_mode="r")

    def __len__(self) -> int:
        return len(self.index)

    def many(self, curies) -> dict:
        """``{curie: pmid_length}`` for those of the CURIEs that have a row."""
        if not curies:
            return {}
        rows, found = self.index.rows(curies)
        lengths = self.lengths[rows].tolist()
        return {c: n for c, n, has in zip(curies, lengths, found.tolist()) if has}

    def __contains__(self, curie) -> bool:
        return curie in self.many([curie])

    def __getitem__(self, curie):
        return self.many([curie])[curie]


class MappedDegrees:
    """Every node's neighbour count per category, from arrays mapped from
    disk (as ``Degrees`` holds them in memory)."""

    def __init__(self, directory):
        import numpy as np

        self.index = _Index(directory)
        for name in ("offsets", "categories", "counts"):
            path = os.path.join(directory, f"{name}.npy")
            setattr(self, name, np.load(path, mmap_mode="r"))
        with open(os.path.join(directory, "meta.json")) as file:
            self.names = json.load(file)["names"]

    def __len__(self) -> int:
        return len(self.index)

    def many(self, curies) -> dict:
        """``{curie: {category: count}}`` (new dicts) for those of the CURIEs
        that have a row."""
        if not curies:
            return {}
        rows, found = self.index.rows(curies)
        starts = self.offsets[rows].tolist()
        ends = self.offsets[rows + 1].tolist()
        names, categories, counts = self.names, self.categories, self.counts
        out = {}
        for curie, start, end, has in zip(curies, starts, ends, found.tolist()):
            if has and curie not in out:
                out[curie] = {
                    names[category]: count
                    for category, count in zip(
                        categories[start:end].tolist(), counts[start:end].tolist()
                    )
                }
        return out

    def get(self, curie):
        return self.many([curie]).get(curie)


def ensure_mapped(ngd_path: str, degree_path: str, log: logging.Logger = logger):
    """Lay the two tables out as arrays on the container's own disk, from the
    files beside the databases, unless that is done for these databases.
    Seconds, once per container. Returns whether both are there; a table
    without its directory is read into each process as before."""
    import numpy as np

    done = True
    started = time.perf_counter()
    try:
        if not _mapped_is_current(ngd_path, "pmid_length"):
            _lengths.pop(ngd_path, None)
            lengths = load_pmid_lengths(ngd_path)
            if not isinstance(lengths, dict):
                raise ValueError(f"no {sidecar_path(ngd_path)}")
            values = list(lengths.values())
            if any(type(value) is not int for value in values):
                raise ValueError("a pmid_length is not a whole number")

            def write(directory):
                _write_index(directory, list(lengths))
                np.save(os.path.join(directory, "lengths.npy"), np.array(values))

            _write_mapped(ngd_path, "pmid_length", write, {})
            _lengths.pop(ngd_path, None)
            log.info("pmid_length of %s nodes laid out for mapping", f"{len(values):,}")
    except Exception as error:
        done = False
        log.warning("Could not lay out the pmid_length of %s: %s", ngd_path, error)
    try:
        if not _mapped_is_current(degree_path, "degrees"):
            _degrees.pop(degree_path, None)
            degrees = load_degrees(degree_path)
            if not isinstance(degrees, Degrees):
                raise ValueError(f"no {degrees_path(degree_path)}")

            def write(directory):
                _write_index(directory, list(degrees.rows))
                for name in ("offsets", "categories", "counts"):
                    np.save(
                        os.path.join(directory, f"{name}.npy"), getattr(degrees, name)
                    )

            _write_mapped(degree_path, "degrees", write, {"names": degrees.names})
            _degrees.pop(degree_path, None)
            log.info("Degrees of %s nodes laid out for mapping", f"{len(degrees):,}")
    except Exception as error:
        done = False
        log.warning("Could not lay out the degrees of %s: %s", degree_path, error)
    log.info("Lookup arrays ready in %.1f s", time.perf_counter() - started)
    return done


def degrees_path(degree_path: str) -> str:
    return f"{degree_path}{DEGREES_SUFFIX}"


class Degrees:
    """Every node's neighbour count per category, as arrays: node ``n``'s
    categories and counts are ``categories[offsets[n]:offsets[n + 1]]``, in
    the order of its JSON object."""

    def __init__(self, ids, offsets, categories, counts, names):
        self.rows = {curie: n for n, curie in enumerate(ids)}
        self.offsets = offsets
        self.categories = categories
        self.counts = counts
        self.names = names

    def __len__(self) -> int:
        return len(self.rows)

    def get(self, curie: str) -> dict | None:
        """The node's ``{category: count}`` (a new dict), or None without a
        row."""
        row = self.rows.get(curie)
        if row is None:
            return None
        start, end = self.offsets[row], self.offsets[row + 1]
        names = self.names
        return {
            names[category]: count
            for category, count in zip(
                self.categories[start:end].tolist(), self.counts[start:end].tolist()
            )
        }


def _smallest(counts):
    """The counts as 32-bit integers when they all fit: half the memory."""
    import numpy as np

    if len(counts) and (counts.min() < -(2**31) or counts.max() >= 2**31):
        return counts
    return counts.astype(np.int32)


def _degrees_are_current(degree_path: str) -> bool:
    import numpy as np

    path = degrees_path(degree_path)
    if not os.path.exists(path):
        return False
    try:
        with np.load(path) as arrays:
            return str(arrays["stamp"]) == _source_stamp(degree_path)
    except Exception:
        return False


def ensure_degrees(degree_path: str, log: logging.Logger = logger) -> bool:
    """Write the degrees beside the tier0 overlay database as arrays, unless
    a file written from this database is there. One pass over its
    ``neighbors`` table; once per database file. Returns whether the file is
    there; on failure the package's own query is used."""
    import array
    import json

    try:
        import numpy as np

        if _degrees_are_current(degree_path):
            return True
        started = time.perf_counter()
        log.info("Writing %s from %s", degrees_path(degree_path), degree_path)
        ids, names, index = [], [], {}
        offsets = array.array("q", [0])
        categories, counts = array.array("H"), array.array("q")
        source = sqlite3.connect(f"file:{degree_path}?mode=ro", uri=True)
        try:
            for curie, text in source.execute(
                "SELECT id, neighbor_counts FROM neighbors"
            ):
                by_category = json.loads(text)
                for category, count in by_category.items():
                    if type(count) is not int:
                        raise ValueError(f"{curie}: {category} is {count!r}")
                    number = index.get(category)
                    if number is None:
                        number = index[category] = len(names)
                        names.append(category)
                    categories.append(number)
                    counts.append(count)
                ids.append(curie)
                offsets.append(len(categories))
        finally:
            source.close()
        partial = f"{degrees_path(degree_path)}.{os.getpid()}.partial.npz"
        np.savez(
            partial,
            ids=np.array(ids, dtype=str),
            offsets=np.frombuffer(offsets, dtype=np.int64),
            categories=np.frombuffer(categories, dtype=np.uint16),
            counts=_smallest(np.frombuffer(counts, dtype=np.int64)),
            names=np.array(names, dtype=str),
            stamp=np.array(_source_stamp(degree_path)),
        )
        os.replace(partial, degrees_path(degree_path))
        _degrees.pop(degree_path, None)
        log.info(
            "Degrees of %s nodes written in %.1f s",
            f"{len(ids):,}",
            time.perf_counter() - started,
        )
        return True
    except Exception as error:  # the lookup then stays the package's
        log.warning("Could not write %s: %s", degrees_path(degree_path), error)
        return False


def load_degrees(degree_path: str) -> Degrees | None:
    """The degrees of a database, read once per process; None when the file
    beside the database is missing or not written from it."""
    if degree_path not in _degrees:
        degrees = None
        try:
            import numpy as np

            if _mapped_is_current(degree_path, "degrees"):
                degrees = MappedDegrees(mapped_path(degree_path, "degrees"))
            elif _degrees_are_current(degree_path):
                with np.load(degrees_path(degree_path)) as arrays:
                    degrees = Degrees(
                        arrays["ids"].tolist(),
                        arrays["offsets"],
                        arrays["categories"],
                        arrays["counts"],
                        arrays["names"].tolist(),
                    )
        except Exception as error:
            logger.warning("Could not read %s: %s", degrees_path(degree_path), error)
        _degrees[degree_path] = degrees
    return _degrees[degree_path]


def install() -> bool:
    """Put the replacements in place (once per process). Returns whether they
    are; False leaves the package as it is."""
    global _installed
    if _installed:
        return True
    try:
        version = metadata.version(PACKAGE)
    except metadata.PackageNotFoundError:
        version = None
    if version != PATCHED_VERSION:
        logger.warning(
            "The pathfinder's faster lookup is written for %s %s, not %s: the "
            "package runs unpatched",
            PACKAGE,
            PATCHED_VERSION,
            version,
        )
        return False
    try:
        from pathfinder.core import BidirectionalPathFinder as bidirectional
        from pathfinder.core import BreadthFirstSearch as search
        from pathfinder.core.model.Path import Path
        from pathfinder.core.repo import RetrieverRepo as retriever
        from pathfinder.core.repo.NGDRepository import NGDRepository
        from pathfinder.core.repo.NodeDegreeRepo import NodeDegreeRepo
    except ImportError as error:
        logger.warning("The pathfinder package runs unpatched: %s", error)
        return False

    name = "get_curies_pmid_length"
    original = getattr(NGDRepository, name)
    _replaced.append((NGDRepository, name, original))
    setattr(NGDRepository, name, _from_memory(original))
    name = "get_degrees_by_node"
    original = getattr(NodeDegreeRepo, name)
    _replaced.append((NodeDegreeRepo, name, original))
    setattr(NodeDegreeRepo, name, _degrees_from_memory(original))
    name = "make_new_path"
    _replaced.append((Path, name, getattr(Path, name)))
    setattr(Path, name, make_new_path)
    # The join calls copy.deepcopy on a path and then only appends to the
    # copy's edge list: it is given a shallow copy (Path.__copy__ makes a new
    # list of the same edges).
    _replaced.append((bidirectional, "copy", bidirectional.copy))
    bidirectional.copy = types.SimpleNamespace(deepcopy=copy.copy)
    name = "process_path"
    original = getattr(search, name)
    _replaced.append((search, name, original))
    setattr(search, name, _one_at_a_time(original))
    _replaced.append((retriever, "requests", retriever.requests))
    retriever.requests = _RequestsOutOfTurn(retriever.requests)
    # A search process that is spawned, not forked, starts from the package as
    # released: it is given this module's entry point, which installs first.
    _replaced.append((bidirectional, "run_bfs_process", bidirectional.run_bfs_process))
    bidirectional.run_bfs_process = run_bfs_process
    _installed = True
    return True


def replaced() -> list[tuple[object, str, object]]:
    """(owner, name, the package's own function) for each replacement, so a
    test or benchmark can put the package's back."""
    return list(_replaced)


def run_bfs_process(*args, **kwargs):
    """The package's search-process entry point, with the replacements in
    place in that process."""
    install()
    for owner, name, original in _replaced:
        if name == "run_bfs_process":
            return original(*args, **kwargs)
    from pathfinder.core import BidirectionalPathFinder as bidirectional

    return bidirectional.run_bfs_process(*args, **kwargs)


def make_new_path(self, last_edge, path_limit=None):
    """As the package's: this path with one more edge, and one hop less to
    go unless ``path_limit`` says otherwise. The new path has its own edge
    list; the edges and nodes in it are this path's, not copies."""
    new_path = type(self).__new__(type(self))
    new_path.edges = self.edges + [last_edge]
    new_path.node = self.node
    if path_limit is not None:
        new_path.path_limit = path_limit
    else:
        new_path.path_limit = self.path_limit - 1
    return new_path


def _one_at_a_time(original):
    def process_path(*args, **kwargs):
        """The package's expansion of one path, while no other thread of the
        process runs one."""
        with _turn:
            _thread.has_turn = True
            try:
                return original(*args, **kwargs)
            finally:
                _thread.has_turn = False

    return process_path


class _RequestsOutOfTurn:
    """The ``requests`` module as ``RetrieverRepo`` uses it, with ``post``
    giving up the thread's turn while it waits for the answer."""

    def __init__(self, requests):
        self._requests = requests

    def __getattr__(self, name):
        return getattr(self._requests, name)

    def post(self, *args, **kwargs):
        if not getattr(_thread, "has_turn", False):
            return self._requests.post(*args, **kwargs)
        _thread.has_turn = False
        _turn.release()
        try:
            return self._requests.post(*args, **kwargs)
        finally:
            _turn.acquire()
            _thread.has_turn = True


def _from_memory(original):
    def get_curies_pmid_length(self, curies, limit=-1):
        """As the package's: ``(curie, pmid_length)`` of the curies that have
        a row, longest first, at most ``limit`` of them."""
        lengths = load_pmid_lengths(self.db_path)
        if lengths is None:
            return original(self, curies, limit)
        if isinstance(lengths, MappedLengths):
            lengths = lengths.many(curies)
        rows = []
        # The package asks in chunks of 900, and SQLite answers each chunk in
        # the order of its index: once per curie, sorted. The sort below is
        # stable, so that order decides ties.
        for i in range(0, len(curies), 900):
            for curie in sorted(set(curies[i : i + 900])):
                if curie in lengths:
                    rows.append((curie, lengths[curie]))
        rows.sort(key=lambda row: row[1], reverse=True)
        if limit != -1:
            rows = rows[:limit]
        return rows

    return get_curies_pmid_length


def _degrees_from_memory(original):
    def get_degrees_by_node(self, curie_ids, batch_size=10000):
        """As the package's: ``{curie: {category: count}}``, ``{}`` for a
        curie without a row."""
        degrees = load_degrees(self.db_path)
        if degrees is None:
            return original(self, curie_ids, batch_size)
        get = degrees.get
        if isinstance(degrees, MappedDegrees):
            get = degrees.many(curie_ids).get
        out = {}
        # In the order the package's dict is filled: each batch's rows as
        # SQLite's index gives them, then the curies without one.
        for i in range(0, len(curie_ids), batch_size):
            for curie in sorted(set(curie_ids[i : i + batch_size])):
                by_category = get(curie)
                if by_category is not None:
                    out[curie] = by_category
        for curie in curie_ids:
            out.setdefault(curie, {})
        return out

    return get_degrees_by_node
