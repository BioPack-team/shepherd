#!/usr/bin/env python3
"""Score every qualified ``affects`` edge of a gandalf graph as xCRG scores it.

    python scripts/build_arax_xcrg_graph.py --graph gandalf_mmap \\
        --out arax_xcrg_search_graph

Writes the search graph the ARAX worker narrows xCRG's two-hop queries with
(its files are described in shepherd_utils/arax_xcrg_graph.py). A qualified
edge is one an xCRG two-hop query can match: its predicate is
``biolink:affects`` or a canonical descendant, and it carries an
``object_aspect_qualifier`` under ``activity_or_abundance`` together with an
``object_direction_qualifier`` of increased or decreased. Each one is scored
with catrax-xcrg's own ``Custom_Ranker``, on the counts, knowledge level,
agent type and confidence score the edge carries.

The graph must be the one gandalf serves to Retriever, and it must be built
again when that graph changes, or when catrax-xcrg changes how it scores.

Needs gandalf-csr of the version that reads the graph, and catrax-xcrg of the
version the worker runs (workers/arax/requirements.txt).

The work is split into parts, scored by ``--workers`` processes and kept in
``--work``; run it again after an interruption and it goes on from there.
"""

import argparse
import json
import logging
import multiprocessing
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shepherd_utils.arax_xcrg_graph import VERSION  # noqa: E402

# Forward-CSR positions per part
PART_EDGES = 2_000_000
# Edges whose attributes are read at once
ATTRIBUTE_ROWS = 50_000
# What a part holds, per qualified edge
COLUMNS = ("subject", "target", "scores", "aspect", "direction")

# What an xCRG two-hop query asks for (xcrg.queries.build_two_hop_query)
PREDICATE = "biolink:affects"
ASPECT_QUALIFIER = "biolink:object_aspect_qualifier"
ASPECT_ROOT = "activity_or_abundance"
DIRECTION_QUALIFIER = "biolink:object_direction_qualifier"
SUBCLASS_OF = "biolink:subclass_of"
# The composite edge Retriever binds in place of one whose end is a subclass
# child of a pinned node (gandalf.search.lookup._inferred_edge)
COMPOSITE_KL_AT = ("logical_entailment", "automated_agent")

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


def load_graph(directory):
    from gandalf import CSRGraph

    return CSRGraph.load_mmap(directory, serve_metadata=False)


def make_toolkit():
    from gandalf.biolink import make_toolkit as make

    return make()


def wanted_predicates(bmt) -> set[str]:
    """The predicates a query for ``biolink:affects`` matches, as Retriever
    expands it: the predicate itself and its canonical or symmetric
    descendants. The inverse predicates are left out: xCRG drops a result
    whose edge is not stored the way the query asks (``_filter_inferred_
    response``)."""
    from gandalf.search.expanders import PredicateExpander

    expander = PredicateExpander(bmt)
    forward, _inverse = expander.expand_predicates([PREDICATE])
    return set(forward)


def wanted_qualifiers(bmt) -> dict:
    """The qualifier values an xCRG two-hop query can ask about -- the aspects
    under ``activity_or_abundance`` and the two directions -- and what each of
    them matches, as Retriever expands them. The search graph holds one
    bitmask over each list per edge, so that a query's own value is matched
    exactly."""
    from gandalf.search.expanders import QualifierExpander

    expander = QualifierExpander(bmt)
    aspects = sorted(expander.get_value_descendants(ASPECT_ROOT))
    directions = {
        value: sorted(expander.get_value_descendants(value))
        for value in ("increased", "decreased")
    }
    return {
        "aspects": aspects,
        "aspect_descendants": {
            value: sorted(expander.get_value_descendants(value)) for value in aspects
        },
        "directions": sorted({v for values in directions.values() for v in values}),
        "direction_descendants": directions,
    }


def qualifier_test(qualifiers_meta: dict):
    """``qualifiers -> (aspect bits, direction bits)`` for an interned
    qualifier list: which of the values the search graph holds a bit for the
    edge carries. An edge with no bit in one of the two is not qualified."""
    aspects = {value: 1 << n for n, value in enumerate(qualifiers_meta["aspects"])}
    directions = {
        value: 1 << n for n, value in enumerate(qualifiers_meta["directions"])
    }

    def test(qualifiers):
        aspect = direction = 0
        for qualifier in qualifiers or ():
            type_id = qualifier.get("qualifier_type_id")
            value = qualifier.get("qualifier_value")
            if type_id == ASPECT_QUALIFIER:
                aspect |= aspects.get(value, 0)
            elif type_id == DIRECTION_QUALIFIER:
                direction |= directions.get(value, 0)
        return aspect, direction

    return test


class Scorer:
    """One process's view of the graph, and the package's own scoring."""

    def __init__(self, graph_dir, predicates, qualifiers_meta):
        from xcrg import ranking

        self.graph = load_graph(graph_dir)
        self.ranker = ranking.Custom_Ranker()
        self.statement = ranking.Qualified_Statement
        self.predicate_mask = self.graph.predicate_mask(sorted(predicates))
        self.test = qualifier_test(qualifiers_meta)
        self.cache: dict[tuple, float] = {}
        self.unscorable = 0

    def score_of(self, key: tuple) -> float:
        """The package's score for a statement, once per distinct statement."""
        score = self.cache.get(key)
        if score is not None:
            return score
        publications, studies, evidence, confidence, level, agent = key
        statement = self.statement(
            num_publications=publications,
            num_studies=studies,
            evidence_count=evidence,
            knowledge_level=level,
            agent_type=agent,
            confidence_score=confidence,
        )
        try:
            score = float(self.ranker.score_qualified_stmt(statement))
        except Exception:
            # A knowledge level or agent type the package's own enums do not
            # hold: it raises on such an edge, so a query that meets one fails
            # today. Scored here without whichever of the two it does not know.
            self.unscorable += 1
            for without in (
                (level, None),
                ("", agent),
                ("", None),
            ):
                try:
                    score = float(
                        self.ranker.score_qualified_stmt(
                            self.statement(
                                publications,
                                studies,
                                evidence,
                                without[0],
                                without[1],
                                confidence,
                            )
                        )
                    )
                    break
                except Exception:
                    continue
            else:
                score = 0.0
        self.cache[key] = score
        return score

    def statement_key(self, attributes, kl_at) -> tuple:
        """What the package reads off an edge (``ranking.get_qualified_stmt``)."""
        publications = studies = evidence = 0
        confidence = None
        for attribute in attributes:
            match attribute.get("attribute_type_id"):
                case "biolink:publications":
                    value = attribute.get("value")
                    if isinstance(value, list):
                        publications = len(value)
                case "biolink:has_supporting_studies":
                    value = attribute.get("value")
                    if isinstance(value, dict):
                        for key in value:
                            entry = value[key] or {}
                            studies = len(entry.get("has_study_results") or [])
                case "biolink:evidence_count":
                    value = attribute.get("value")
                    evidence = value if isinstance(value, int) else 0
                case "biolink:has_confidence_score":
                    value = attribute.get("value")
                    if isinstance(value, (int, float)):
                        confidence = float(value)
        level, agent = kl_at
        return (publications, studies, evidence, confidence, level, agent)

    def score(self, first: int, last: int) -> tuple:
        """The qualified edges whose subject is in ``[first, last)``: for each,
        its subject, object, score and qualifier bits."""
        graph = self.graph
        start = int(graph.fwd_offsets[first])
        end = int(graph.fwd_offsets[last])
        empty = (
            np.zeros(0, "i4"),
            np.zeros(0, "i4"),
            np.zeros(0, "f4"),
            np.zeros(0, "u1"),
            np.zeros(0, "u1"),
        )
        if end <= start:
            return empty
        positions = np.arange(start, end, dtype=np.int64)
        positions = positions[self.predicate_mask[graph.fwd_predicates[positions]]]
        if not len(positions):
            return empty
        qualifiers = graph.edge_properties.pool_values("qualifiers", positions)
        verdicts = [self.test(q) for q in qualifiers]
        keep = np.fromiter(
            (bool(a and d) for a, d in verdicts), dtype=np.bool_, count=len(verdicts)
        )
        kept = int(keep.sum())
        aspect = np.fromiter(
            (a for a, d in verdicts if a and d), dtype=np.uint8, count=kept
        )
        direction = np.fromiter(
            (d for a, d in verdicts if a and d), dtype=np.uint8, count=kept
        )
        positions = positions[keep]
        if not len(positions):
            return empty
        scores = np.zeros(len(positions), dtype=np.float32)
        store = graph.attribute_store
        for at in range(0, len(positions), ATTRIBUTE_ROWS):
            block = positions[at : at + ATTRIBUTE_ROWS]
            if store is not None:
                attributes = store.get_attributes_batch(block.tolist())
            else:
                attributes = [[] for _ in block]
            kl_ats = graph.edge_properties.pool_values("kl_at", block)
            scores[at : at + len(block)] = [
                self.score_of(self.statement_key(a, kl))
                for a, kl in zip(attributes, kl_ats)
            ]
        # The subject of each position, from the CSR it was read from
        subject = (
            np.searchsorted(
                np.asarray(graph.fwd_offsets[first : last + 1]),
                positions,
                side="right",
            )
            - 1
            + first
        )
        return (
            subject.astype(np.int32),
            np.asarray(graph.fwd_targets[positions], dtype=np.int32),
            scores,
            aspect,
            direction,
        )


def start_worker(*args) -> None:
    global _state
    _state = Scorer(*args)


def score_part(part):
    path, first, last = part
    columns = dict(zip(COLUMNS, _state.score(first, last)))
    partial = path.with_suffix(".partial")
    with open(partial, "wb") as file:
        np.savez(file, **columns)
    move(partial, path)
    return len(columns["subject"]), _state.unscorable


def plan_parts(graph, work, size=PART_EDGES):
    """Runs of nodes with about ``size`` forward edges each."""
    ends = np.asarray(graph.fwd_offsets[1:])
    marks = np.arange(size, int(ends[-1]) if len(ends) else 0, size)
    cuts = np.unique([0, *(np.searchsorted(ends, marks) + 1), len(ends)])
    return [
        (work / f"part-{first}-{last}.npz", int(first), int(last))
        for first, last in zip(cuts, cuts[1:])
    ]


def report(done, total, kept, started) -> None:
    spent = time.perf_counter() - started
    left = spent / done * (total - done)
    logging.info(
        f"{done:,} of {total:,} parts, {kept:,} qualified edges in "
        f"{spent / 60:.1f} min; about {left / 60:.0f} min left"
    )


def score_all(args, parts, setup) -> int:
    waiting = [part for part in parts if not part[0].exists()]
    if len(waiting) < len(parts):
        logging.info(f"{len(parts) - len(waiting):,} parts are done already")
    started, kept, unscorable = time.perf_counter(), 0, 0
    if args.workers == 1:
        start_worker(*setup)
        for done, part in enumerate(waiting, 1):
            count, unscorable = score_part(part)
            kept += count
            if done % 10 == 0 or done in (1, len(waiting)):
                report(done, len(waiting), kept, started)
    else:
        context = multiprocessing.get_context("spawn")
        with context.Pool(args.workers, start_worker, setup) as pool:
            for done, (count, bad) in enumerate(
                pool.imap_unordered(score_part, waiting), 1
            ):
                kept += count
                unscorable += bad
                if done % 10 == 0 or done in (1, args.workers, len(waiting)):
                    report(done, len(waiting), kept, started)
    if unscorable:
        logging.warning(
            f"{unscorable:,} edges carry a knowledge level or agent type "
            "catrax-xcrg does not know; it raises on such an edge, so a query "
            "that meets one fails today. They are scored here as edges with "
            "neither."
        )
    return kept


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


def write_subclasses(directory, graph) -> int:
    """Each node's subclass children: the subjects of the ``subclass_of``
    edges that end at it, which Retriever's one subclass hop finds when the
    node is pinned."""
    count = int(graph.num_nodes)
    mask = graph.predicate_mask([SUBCLASS_OF])
    children: list[np.ndarray] = []
    parents: list[np.ndarray] = []
    for start in range(0, count, 500_000):
        nodes = np.arange(start, min(start + 500_000, count), dtype=np.int64)
        owner, child, _pred, _eidx = graph.edges_of(
            nodes, incoming=True, predicate_mask=mask
        )
        if len(owner):
            children.append(np.asarray(child, dtype=np.int64))
            parents.append(nodes[owner])
    if children:
        child = np.concatenate(children)
        parent = np.concatenate(parents)
        # A node is never its own child: the identity match binds the edge
        # itself, not a composite one
        keep = child != parent
        child, parent = child[keep], parent[keep]
        keep = np.unique(parent * count + child)
        parent, child = keep // count, keep % count
    else:
        child = parent = np.zeros(0, dtype=np.int64)
    np.save(
        directory / "sub_offsets.npy",
        np.concatenate([[0], np.cumsum(np.bincount(parent, minlength=count))]).astype(
            np.int64
        ),
    )
    np.save(directory / "sub_children.npy", child.astype(np.int32))
    return len(child)


def assemble(args, parts, inputs, graph, scoring, qualifiers_meta) -> None:
    """The finished search graph, put in place whole."""
    blocks: dict[str, list] = {name: [] for name in COLUMNS}
    for path, _first, _last in parts:
        with np.load(path) as part:
            for name, kept in blocks.items():
                kept.append(part[name])
    columns = {name: np.concatenate(kept) for name, kept in blocks.items()}
    subject, target = columns["subject"], columns["target"]
    count = int(graph.num_nodes)
    partial = args.out.with_name(args.out.name + ".partial")
    shutil.rmtree(partial, ignore_errors=True)
    partial.mkdir(parents=True)

    def offsets_of(nodes):
        return np.concatenate(
            [[0], np.cumsum(np.bincount(nodes, minlength=count))]
        ).astype(np.int64)

    # Forward, by subject: the parts come in node order already
    np.save(partial / "offsets.npy", offsets_of(subject))
    np.save(partial / "targets.npy", target)
    for name in ("scores", "aspect", "direction"):
        np.save(partial / f"{name}.npy", columns[name])

    # and the same by object
    order = np.argsort(target, kind="stable")
    np.save(partial / "r_offsets.npy", offsets_of(target))
    np.save(partial / "r_sources.npy", subject[order])
    for name in ("scores", "aspect", "direction"):
        np.save(partial / f"r_{name}.npy", columns[name][order])

    index = graph.node_categories
    np.save(partial / "category_set.npy", np.asarray(index.set_of_node, dtype=np.int32))
    write_strings(partial, "ids", "id_offsets", count, graph.get_node_ids_batch)
    write_id_order(partial)
    subclasses = write_subclasses(partial, graph)

    meta = {
        "version": VERSION,
        "built_utc": datetime.now(timezone.utc).isoformat(),
        "nodes": count,
        "qualified_edges": len(subject),
        "subclass_edges": subclasses,
        "categories": [list(c) for c in index.category_sets],
        "qualifiers": qualifiers_meta,
        "scoring": scoring,
        "inputs": inputs,
        "graph_metadata": graph.graph_metadata,
    }
    (partial / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    move(partial, args.out)
    size = sum(file.stat().st_size for file in args.out.iterdir())
    logging.info(
        f"{args.out}: {count:,} nodes, {len(subject):,} qualified edges, "
        f"{subclasses:,} subclass edges, {size / 1e6:.0f} MB"
    )


def scoring_meta(predicates) -> dict:
    """What the scores were built from, for the reader to check and for
    anyone reading the file to see."""
    from xcrg import ranking

    ranker = ranking.Custom_Ranker()
    composite = ranker.score_qualified_stmt(
        ranking.Qualified_Statement(
            num_publications=0,
            num_studies=0,
            evidence_count=0,
            knowledge_level=COMPOSITE_KL_AT[0],
            agent_type=COMPOSITE_KL_AT[1],
            confidence_score=None,
        )
    )
    return {
        "catrax-xcrg": version("catrax-xcrg"),
        "composite_score": float(composite),
        "ngd_score_factor": float(ranker.scoring_params.ngd_score_factor),
        "predicates": sorted(predicates),
    }


def build(args, bmt=None, part_edges=PART_EDGES) -> None:
    if args.out.exists():
        raise SystemExit(f"{args.out} exists; move it away to build it again")
    if bmt is None:
        bmt = make_toolkit()
    predicates = wanted_predicates(bmt)
    qualifiers_meta = wanted_qualifiers(bmt)
    for name in ("aspects", "directions"):
        if len(qualifiers_meta[name]) > 8:
            raise SystemExit(
                f"biolink has {len(qualifiers_meta[name])} {name}; the search "
                "graph holds eight bits for each of the two qualifiers"
            )
    scoring = scoring_meta(predicates)
    inputs = {
        "graph": [file_stamp(args.graph / "fwd_targets.npy")],
        "gandalf-csr": version("gandalf-csr"),
        "biolink": bmt.get_model_version(),
    }
    stamp = json.dumps(
        {
            **inputs,
            "scoring": scoring,
            "qualifiers": qualifiers_meta,
            "version": VERSION,
            "part_edges": part_edges,
        }
    )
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
        prepared.write_text(stamp)
    graph = load_graph(args.graph)
    logging.info(
        f"{int(graph.num_nodes):,} nodes, {len(graph.fwd_targets):,} edges in "
        f"{args.graph}; looking for {len(predicates)} predicates with an "
        f"aspect under {ASPECT_ROOT}"
    )
    parts = plan_parts(graph, args.work, part_edges)
    setup = (str(args.graph), sorted(predicates), qualifiers_meta)
    score_all(args, parts, setup)
    assemble(args, parts, inputs, graph, scoring, qualifiers_meta)
    logging.info(f"{args.work} is no longer needed")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--graph", type=Path, required=True, help="gandalf's graph")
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
