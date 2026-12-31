#!/usr/bin/env python3
"""Score every edge of a gandalf graph with ARAX's pathfinder model.

    python scripts/build_arax_pathfinder_graph.py --graph gandalf_mmap \\
        --ngd arax_pathfinder_dbs/curie_ngd_v1.0_tier0-20260928.sqlite \\
        --degrees arax_pathfinder_dbs/tier0-info-for-overlay_v1.0_tier0-20260928.sqlite \\
        --out arax_pathfinder_search_graph

Writes the search graph the arax_pathfinder worker searches (its files are
described in shepherd_utils/arax_pathfinder_graph.py). For each node, its
neighbours are the ones the package gets from Retriever, scored with the
package's model on the package's features, in the package's order. The graph
must be the one gandalf serves to Retriever, and it must be built again when
that graph, either database, or the model changes.

Needs gandalf-csr of the version that reads the graph, and catrax-pathfinder
of the version the worker runs (workers/arax_pathfinder/requirements.txt).

The work is split into parts, scored by ``--workers`` processes and kept in
``--work``; run it again after an interruption and it goes on from there.
"""

import argparse
import ast
import json
import logging
import multiprocessing
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import numpy as np
import orjson

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shepherd_utils.arax_pathfinder_graph import (  # noqa: E402
    MAX_NODE_DEGREE,
    MIN_INFORMATION_CONTENT,
    VERSION,
)

# Edge ends per part, and rows given to the model at once: 615 float32 each
PART_EDGES = 500_000
MODEL_ROWS = 40_000

_state = None


def file_stamp(path) -> list:
    stat = os.stat(path)
    return [os.path.basename(path), stat.st_size, stat.st_mtime_ns]


def move(source: Path, target: Path, patience: float = 60) -> None:
    """Rename a file or directory just written. Windows refuses while another
    program, such as a virus scanner, has it open, so it is tried for a while."""
    give_up = time.monotonic() + patience
    while True:
        try:
            source.replace(target)
            return
        except PermissionError as error:
            if time.monotonic() >= give_up:
                raise SystemExit(
                    f"{source} is complete, but could not be renamed to {target} "
                    f"({error}). Close what has it open and rename it."
                ) from error
            time.sleep(0.5)


def read_only(path):
    return sqlite3.connect(f"{Path(path).resolve().as_uri()}?mode=ro", uri=True)


def load_graph(directory):
    from gandalf import CSRGraph

    return CSRGraph.load_mmap(directory, serve_metadata=False)


def allowed_nodes(graph) -> np.ndarray:
    """The nodes Retriever returns as neighbours to the package's query: ones
    listed as a NamedThing that pass its ``filter_config``."""
    import gandalf.plugins  # noqa: F401  registers the filters
    from gandalf.search.node_filters import build_node_filters, node_filter_mask

    offsets = np.asarray(graph.fwd_offsets), np.asarray(graph.rev_offsets)
    allowed = sum(np.diff(o) for o in offsets) <= MAX_NODE_DEGREE
    config = {"min_information_content": MIN_INFORMATION_CONTENT}
    (informative,) = build_node_filters(config)
    everything = np.arange(int(graph.num_nodes))
    allowed &= graph.node_categories.any_of(everything, ["biolink:NamedThing"])
    left = np.flatnonzero(allowed)
    for start in range(0, len(left), 500_000):
        nodes = left[start : start + 500_000]
        allowed[nodes] = node_filter_mask(informative, graph, nodes)
    return allowed


def node_categories(graph, bmt) -> tuple[list[str], np.ndarray]:
    """The category Retriever's dehydrated answer gives each node: the most
    specific of its categories."""
    from gandalf.search.reconstruct import _get_most_specific_category

    index = graph.node_categories
    names: list[str] = []
    of_set = np.zeros(len(index.category_sets), dtype=np.uint16)
    for at, categories in enumerate(index.category_sets):
        specific = _get_most_specific_category(list(categories), bmt)
        name = specific[0] if specific else "biolink:NamedThing"
        if name not in names:
            names.append(name)
        of_set[at] = names.index(name)
    return names, of_set[np.asarray(index.set_of_node)]


def node_names(graph, nodes) -> dict[int, str]:
    if graph.node_name_store is not None:
        return graph.node_name_store.get_batch(nodes)
    records = graph.get_all_node_properties_batch(nodes.tolist())
    return {n: r["name"] for n, r in records.items() if r.get("name") is not None}


def write_strings(directory, stem, offsets_name, count, batch) -> None:
    """Strings one after another, with where each starts."""
    offsets = np.zeros(count + 1, dtype=np.int64)
    with open(directory / f"{stem}.bin", "wb") as file:
        for start in range(0, count, 500_000):
            nodes = np.arange(start, min(start + 500_000, count))
            strings = batch(nodes)
            encoded = [(strings.get(n) or "").encode() for n in nodes.tolist()]
            offsets[nodes + 1] = [len(e) for e in encoded]
            file.write(b"".join(encoded))
    np.save(directory / f"{offsets_name}.npy", np.cumsum(offsets))


def write_id_order(directory) -> None:
    blob = (directory / "ids.bin").read_bytes()
    offsets = np.load(directory / "id_offsets.npy").tolist()
    ids = [blob[a:b] for a, b in zip(offsets, offsets[1:])]
    order = sorted(range(len(ids)), key=ids.__getitem__)
    np.save(directory / "id_order.npy", np.array(order, dtype=np.int32))


def prepare(args, bmt) -> None:
    """What every part needs to know of the nodes, as arrays in ``--work``."""
    from pathfinder.core.repo.MLRepo import MLRepo

    work = args.work
    graph = load_graph(args.graph)
    count = int(graph.num_nodes)
    logging.info(f"{count:,} nodes, {len(graph.fwd_targets):,} edges in {args.graph}")

    np.save(work / "allowed.npy", allowed_nodes(graph))
    names, categories = node_categories(graph, bmt)
    np.save(work / "categories.npy", categories)
    (work / "categories.json").write_text(json.dumps(names))
    write_strings(work, "ids", "id_offsets", count, graph.get_node_ids_batch)
    write_strings(
        work, "names", "name_offsets", count, lambda nodes: node_names(graph, nodes)
    )
    write_id_order(work)
    logging.info("Nodes read; reading the two databases")

    # The number of PMIDs, and -1 for a node without a row
    pmids = np.full(count, -1, dtype=np.int64)
    with read_only(args.ngd) as con:
        for curie, length in con.execute("SELECT curie, pmid_length FROM curie_ngd"):
            node = graph.get_node_idx(curie)
            if node is not None:
                pmids[node] = length
    np.save(work / "pmids.npy", pmids)

    # One row of the model's degree features per node that has any, and row 0
    # for those without
    of_category = MLRepo(None, None, None).node_degree_category_to_idx
    degree_row = np.zeros(count, dtype=np.int32)
    with read_only(args.degrees) as con:
        (most,) = con.execute("SELECT COUNT(*) FROM neighbors").fetchone()
        shape = (most + 1, len(of_category))
        degrees = np.lib.format.open_memmap(
            work / "degrees.npy", mode="w+", dtype=np.float32, shape=shape
        )
        used = 0
        for curie, counts in con.execute("SELECT id, neighbor_counts FROM neighbors"):
            node = graph.get_node_idx(curie)
            if node is None:
                continue
            used += 1
            degree_row[node] = used
            for category, degree in orjson.loads(counts).items():
                if category in of_category:
                    degrees[used, of_category[category]] = degree
        degrees.flush()
    np.save(work / "degree_row.npy", degree_row)
    logging.info(
        f"{int((pmids >= 0).sum()):,} nodes have a row in the NGD database and "
        f"{used:,} in the degree database"
    )


class Scorer:
    """One process's view of the inputs, and the package's model."""

    def __init__(self, graph_dir, ngd_path, work):
        from pathfinder.core.repo.MLRepo import MLRepo

        work = Path(work)
        self.graph = load_graph(graph_dir)
        self.ngd = read_only(ngd_path)
        for name in ("allowed", "categories", "pmids", "degree_row", "degrees"):
            setattr(self, name, np.load(work / f"{name}.npy", mmap_mode="r"))
        self.model = MLRepo(None, None, None)
        self.model.bst_loaded.set_param({"nthread": 1})

        names = json.loads((work / "categories.json").read_text())
        column = self.model.category_to_idx
        # The model's column of each category; one it does not know has none
        self.category_column = np.array(
            [column.get(name.split(":")[-1], -1) for name in names], dtype=np.int64
        )
        self.predicates = np.zeros(
            (max(self.graph.id_to_predicate) + 1, len(self.model.edge_category_to_idx)),
            dtype=np.uint8,
        )
        for at, predicate in self.graph.id_to_predicate.items():
            known = self.model.edge_category_to_idx.get(predicate)
            if known is not None:
                self.predicates[at, self.model.ancestors_by_id[known]] = 1

    def neighbours(self, nodes):
        """The distinct allowed neighbours of a run of nodes: for each pair,
        the node's place in the run, the neighbour, where the neighbour first
        comes in Retriever's answer, and the features of its predicates."""
        graph = self.graph
        out = graph.edges_of(nodes)
        into = graph.edges_of(nodes, incoming=True)
        # Retriever's answer has a node's outgoing edges, then its incoming
        owner, other, predicate = (
            np.concatenate([a, b]).astype(np.int64) for a, b in zip(out[:3], into[:3])
        )
        kept = self.allowed[other]
        owner, other, predicate = owner[kept], other[kept], predicate[kept]
        size = int(graph.num_nodes)
        keys, first, pair = np.unique(
            owner * size + other, return_index=True, return_inverse=True
        )
        if not len(keys):
            empty = np.zeros(0, dtype=np.int64)
            return empty, empty, empty, np.zeros((0, self.predicates.shape[1]), "u1")
        kinds = np.unique(pair.reshape(-1) * len(self.predicates) + predicate)
        starts = np.searchsorted(kinds, np.arange(len(keys)) * len(self.predicates))
        features = np.bitwise_or.reduceat(
            self.predicates[kinds % len(self.predicates)], starts, axis=0
        )
        return keys // size, keys % size, first, features

    def distances(self, nodes, owner, other):
        """The NGD of each pair in the node's own row, NaN where it has none."""
        values = np.full(len(owner), np.nan)
        starts = np.searchsorted(owner, np.arange(len(nodes) + 1))
        with_row = np.flatnonzero((self.pmids[nodes] >= 0) & (np.diff(starts) > 0))
        if not len(with_row):
            return values
        ids = self.graph.get_node_ids_batch(nodes[with_row])
        for at in with_row.tolist():
            row = self.ngd.execute(
                "SELECT ngd FROM curie_ngd WHERE curie = ?", (ids[int(nodes[at])],)
            ).fetchone()
            if not row or row[0] == "[]":
                continue
            try:
                entries = orjson.loads(row[0])
            except orjson.JSONDecodeError:
                entries = ast.literal_eval(row[0])
            score_of = {entry[0]: entry[1] for entry in entries}
            pairs = slice(int(starts[at]), int(starts[at + 1]))
            curies = self.graph.get_node_ids_batch(other[pairs])
            scores = (score_of.get(curies[n]) for n in other[pairs].tolist())
            values[pairs] = [np.nan if s is None else float(s) for s in scores]
        return values

    def _predict(self, target, source, ngd, pmids, predicates):
        """The model's score of each edge towards ``target`` from ``source``,
        in the package's layout of features."""
        width = len(self.model.category_to_idx)
        edge = 2 + width
        away = edge + predicates.shape[1]
        degree = away + width
        rows = np.zeros((len(target), degree + self.degrees.shape[1]), np.float32)
        rows[:, 0], rows[:, 1] = ngd, pmids
        for nodes, start in ((target, 2), (source, away)):
            column = self.category_column[self.categories[nodes]]
            known = np.flatnonzero(column >= 0)
            rows[known, start + column[known]] = 1
        rows[:, edge:away] = predicates
        rows[:, degree:] = self.degrees[self.degree_row[target]]
        raw = self.model.bst_loaded.inplace_predict(rows, missing=np.nan)
        return 1.0 / (1.0 + np.exp(-raw))

    def score(self, first, last):
        """The neighbours of the nodes in ``[first, last)``: how many each
        has, and the neighbours and their scores, best first."""
        nodes = np.arange(first, last)
        owner, other, place, predicates = self.neighbours(nodes)
        ngd = self.distances(nodes, owner, other)
        source = nodes[owner]
        scores = np.zeros(len(owner), dtype=np.float32)
        for start in range(0, len(owner), MODEL_ROWS):
            at = slice(start, start + MODEL_ROWS)
            to, by = other[at], source[at]
            to_pmids = np.maximum(self.pmids[to], 0)  # the package's 0 without a row
            by_pmids = self.pmids[by].astype(np.float64)
            by_pmids[by_pmids < 0] = np.nan  # and its None for the node itself
            towards = self._predict(to, by, ngd[at], to_pmids, predicates[at])
            back = self._predict(by, to, ngd[at], by_pmids, predicates[at])
            scores[at] = (towards + back) / 2
        # The package sorts by score and keeps the answer's order in a tie
        order = np.lexsort((place, -scores, owner))
        counts = np.bincount(owner, minlength=len(nodes))
        return counts, other[order].astype(np.int32), scores[order]


def start_worker(*args) -> None:
    global _state
    _state = Scorer(*args)


def score_part(part):
    path, first, last = part
    counts, neighbors, weights = _state.score(first, last)
    partial = path.with_suffix(".partial")
    with open(partial, "wb") as file:
        np.savez(file, counts=counts, neighbors=neighbors, weights=weights)
    move(partial, path)
    return len(neighbors)


def plan_parts(graph, work, size=PART_EDGES):
    """Runs of nodes with about ``size`` edge ends each."""
    ends = np.asarray(graph.fwd_offsets[1:]) + np.asarray(graph.rev_offsets[1:])
    marks = np.arange(size, int(ends[-1]) if len(ends) else 0, size)
    cuts = np.unique([0, *(np.searchsorted(ends, marks) + 1), len(ends)])
    return [
        (work / f"part-{first}-{last}.npz", int(first), int(last))
        for first, last in zip(cuts, cuts[1:])
    ]


def report(done, total, slots, started) -> None:
    spent = time.perf_counter() - started
    left = spent / done * (total - done)
    logging.info(
        f"{done:,} of {total:,} parts, {slots:,} neighbours scored in "
        f"{spent / 60:.1f} min; about {left / 60:.0f} min left"
    )


def score_all(args, parts) -> None:
    waiting = [part for part in parts if not part[0].exists()]
    if len(waiting) < len(parts):
        logging.info(f"{len(parts) - len(waiting):,} parts are done already")
    setup = (str(args.graph), str(args.ngd), str(args.work))
    started, slots = time.perf_counter(), 0
    if args.workers == 1:
        start_worker(*setup)
        for done, part in enumerate(waiting, 1):
            slots += score_part(part)
            report(done, len(waiting), slots, started)
        return
    context = multiprocessing.get_context("spawn")
    with context.Pool(args.workers, start_worker, setup) as pool:
        for done, count in enumerate(pool.imap_unordered(score_part, waiting), 1):
            slots += count
            if done % 10 == 0 or done in (1, args.workers, len(waiting)):
                report(done, len(waiting), slots, started)


def assemble(args, parts, inputs, graph) -> None:
    """The finished search graph, put in place whole."""
    counts = []
    for path, _, _ in parts:
        with np.load(path) as part:
            counts.append(part["counts"])
    offsets = np.concatenate([[0], np.cumsum(np.concatenate(counts), dtype=np.int64)])
    partial = args.out.with_name(args.out.name + ".partial")
    shutil.rmtree(partial, ignore_errors=True)
    partial.mkdir(parents=True)
    np.save(partial / "offsets.npy", offsets)
    arrays = {
        name: np.lib.format.open_memmap(
            partial / f"{name}.npy", mode="w+", dtype=dtype, shape=(int(offsets[-1]),)
        )
        for name, dtype in (("neighbors", np.int32), ("weights", np.float32))
    }
    for path, first, last in parts:
        with np.load(path) as part:
            for name, array in arrays.items():
                array[offsets[first] : offsets[last]] = part[name]
    for array in arrays.values():
        array.flush()
    arrays.clear()
    del array
    for name in ("categories.npy", "ids.bin", "id_offsets.npy", "id_order.npy"):
        shutil.copyfile(args.work / name, partial / name)
    for name in ("names.bin", "name_offsets.npy"):
        shutil.copyfile(args.work / name, partial / name)
    meta = {
        "version": VERSION,
        "built_utc": datetime.now(timezone.utc).isoformat(),
        "nodes": len(offsets) - 1,
        "scored_neighbours": int(offsets[-1]),
        "categories": json.loads((args.work / "categories.json").read_text()),
        "inputs": inputs,
        "graph_metadata": graph.graph_metadata,
    }
    (partial / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    move(partial, args.out)
    size = sum(file.stat().st_size for file in args.out.iterdir())
    logging.info(
        f"{args.out}: {len(offsets) - 1:,} nodes, {int(offsets[-1]):,} scored "
        f"neighbours, {size / 1e9:.2f} GB"
    )


def build(args, bmt=None, part_edges=PART_EDGES) -> None:
    if args.out.exists():
        raise SystemExit(f"{args.out} exists; move it away to build it again")
    inputs = {
        "graph": [file_stamp(args.graph / "fwd_targets.npy")],
        "ngd": file_stamp(args.ngd),
        "degrees": file_stamp(args.degrees),
        "catrax-pathfinder": version("catrax-pathfinder"),
        "xgboost": version("xgboost"),
        "max_node_degree": MAX_NODE_DEGREE,
        "min_information_content": MIN_INFORMATION_CONTENT,
    }
    stamp = json.dumps({**inputs, "version": VERSION, "part_edges": part_edges})
    prepared = args.work / "prepared.json"
    if prepared.exists():
        if prepared.read_text() != stamp:
            raise SystemExit(
                f"{args.work} holds a build from other files; delete it or give "
                "another --work"
            )
        logging.info(f"Going on from {args.work}")
    else:
        args.work.mkdir(parents=True, exist_ok=True)
        if bmt is None:
            from gandalf.biolink import make_toolkit

            bmt = make_toolkit()
        prepare(args, bmt)
        prepared.write_text(stamp)
    graph = load_graph(args.graph)
    parts = plan_parts(graph, args.work, part_edges)
    score_all(args, parts)
    assemble(args, parts, inputs, graph)
    logging.info(f"{args.work} is no longer needed")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--graph", type=Path, required=True, help="gandalf's graph")
    parser.add_argument("--ngd", type=Path, required=True, help="curie_ngd .sqlite")
    parser.add_argument(
        "--degrees", type=Path, required=True, help="tier0-info-for-overlay .sqlite"
    )
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--work", type=Path, help="default: OUT.work")
    parser.add_argument(
        "--workers",
        type=int,
        default=max(1, (os.cpu_count() or 2) - 2),
        help="processes to score with (default: all CPUs but two)",
    )
    args = parser.parse_args(argv)
    args.work = args.work or args.out.with_name(args.out.name + ".work")
    return args


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    logging.getLogger("gandalf").setLevel(logging.WARNING)
    build(parse_args())
