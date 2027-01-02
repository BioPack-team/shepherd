"""Build the path graph aragorn_pathfinder scores its paths from.

    python scripts/build_aragorn_path_graph.py \\
        --search-graph pathfinder_search_graph \\
        --embeddings pathfinder_embeddings \\
        --nodes nodes.jsonl --edges edges.jsonl \\
        --out pathfinder_path_graph

Nothing here is a new model or a new score: it is the search graph the worker
has now, and what ``score_paths`` reads for each of its nodes and hops, laid out
so that a query gathers it instead of working it out. The inputs are the two
directories the workers are served and the KGX release both were built from. The
wording of a hop comes from ``score_paths``' own code, run on the release's
edges in place of Retriever's.

Every step is one pass, and the output is moved into place when it is whole. It
needs memory for the edges as arrays: about 6 GB for 30 million.

A hop the reranker could not read -- no edge that can be walked that way, a
phrase or a node without a vector -- is marked, and the paths over it are left
out, where ``score_paths`` gives them 0.
"""

import argparse
import json
import shutil
import sys
import time
from array import array
from pathlib import Path

import numpy as np
import orjson

REPO = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(REPO), str(REPO / "workers" / "score_paths")]

import scorer  # noqa: E402

# shepherd_utils/aragorn_path_graph.py reads this one only. Not imported from it,
# which would need numba here.
FORMAT = 2


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def jsonl(path):
    with open(path, "rb") as f:
        for line in f:
            if line.strip():
                yield orjson.loads(line)


def statement_of(edge: dict) -> tuple:
    """What decides how a KGX edge reads: its predicate, the qualifiers a hop
    is worded by, and whether it is negated."""
    slots = tuple(
        None if edge.get(slot) is None else str(edge[slot])
        for slot in scorer.READING_SLOTS
    )
    negated = edge.get("negated")
    if negated is not None and not isinstance(negated, bool):
        raise ValueError(f"negated is {negated!r}; expected a boolean")
    return edge["predicate"], slots, bool(negated)


def read_edges(edges, index: dict, num_nodes: int):
    """``(pair, code)`` per edge between two of the graph's nodes, and the
    statements the codes stand for.

    A pair is ``lower index * num_nodes + higher index``; a code is twice the
    statement, plus one where the edge is stored from the higher index.
    """
    statements: dict[tuple, int] = {}
    pairs, codes = array("q"), array("i")
    for edge in edges:
        u, v = index.get(edge["subject"]), index.get(edge["object"])
        if u is None or v is None or u == v:
            continue
        if edge["predicate"] in scorer.ONTOLOGY_PREDICATES:
            continue
        said = statements.setdefault(statement_of(edge), len(statements))
        pairs.append(min(u, v) * num_nodes + max(u, v))
        codes.append(2 * said + (u > v))
    return (
        np.frombuffer(pairs, np.int64) if pairs else np.zeros(0, np.int64),
        np.frombuffer(codes, np.int32) if codes else np.zeros(0, np.int32),
        list(statements),
    )


def group_pairs(pairs, codes, num_codes: int):
    """``(each pair, which set of codes it has, the sets)``. Two pairs whose
    edges say the same things share a set, and so a wording."""
    order = np.lexsort((codes, pairs))
    pairs, codes = pairs[order], codes[order]
    new = np.ones(len(pairs), bool)
    new[1:] = (pairs[1:] != pairs[:-1]) | (codes[1:] != codes[:-1])
    pairs, codes = pairs[new], codes[new]
    starts = np.flatnonzero(np.r_[True, pairs[1:] != pairs[:-1]])
    # A set is told by the sums of two random numbers for each of its codes
    marks = np.random.default_rng(0).integers(
        0, 1 << 63, (num_codes, 2), dtype=np.uint64
    )
    sums = np.add.reduceat(marks[codes], starts, axis=0)
    order = np.lexsort((sums[:, 1], sums[:, 0]))
    ranked = sums[order]
    first = np.r_[True, (ranked[1:] != ranked[:-1]).any(axis=1)]
    which = np.empty(len(starts), np.int32)
    which[order] = np.cumsum(first) - 1
    ends = np.r_[starts[1:], len(codes)]
    sets = [
        codes[starts[row] : ends[row]].tolist() for row in order[np.flatnonzero(first)]
    ]
    return pairs[starts], which, sets


def word_sets(bmt, sets, statements):
    """``(n, 2)`` phrase ids -- a set read from the pair's lower node, and from
    its higher -- with -1 where it cannot be, and the phrases."""
    phrases: dict[str, int] = {}
    ids = np.full((len(sets), 2), -1, np.int32)
    for row, codes in enumerate(sets):
        edges = {}
        for code in codes:
            predicate, slots, negated = statements[code // 2]
            subject, obj = ("high", "low") if code % 2 else ("low", "high")
            edge = {
                "subject": subject,
                "object": obj,
                "predicate": predicate,
                "qualifiers": [
                    {"qualifier_type_id": f"biolink:{slot}", "qualifier_value": value}
                    for slot, value in zip(scorer.READING_SLOTS, slots)
                    if value is not None
                ],
            }
            if negated:
                edge["attributes"] = [
                    {"attribute_type_id": "biolink:negated", "value": True}
                ]
            edges[str(code)] = edge
        for side, (near, far) in enumerate((("low", "high"), ("high", "low"))):
            try:
                phrase = scorer.hop_phrase(bmt, near, far, list(edges), edges)
            except ValueError:
                continue
            if phrase is not None:
                ids[row, side] = phrases.setdefault(phrase, len(phrases))
    return ids, list(phrases)


def served_category(bmt, categories: tuple) -> tuple:
    """The one category Retriever gives a node of these in a dehydrated answer,
    which is what ``score_paths`` reads: the first listed that has none more
    specific listed with it. For a protein-coding gene that is Gene, where the
    deepest of them is Protein."""
    for category in categories:
        try:
            below = set(bmt.get_descendants(category, formatted=True)) - {category}
        except ValueError:  # not in this Biolink release
            below = set()
        if not below & set(categories):
            return (category,)
    return categories[:1]


def node_arrays(txn, config, bmt, curies, nodes, index, out: Path):
    """Write the nodes' tokens, context and categories; returns which nodes
    the embeddings hold."""
    n, width = len(curies), config["token_dim"]
    lists: dict[tuple, int] = {(): 0}
    category = np.zeros(n, np.int32)
    for node in nodes:
        i = index.get(node["id"])
        if i is not None:
            found = node.get("category") or node.get("categories") or []
            found = (found,) if isinstance(found, str) else tuple(found)
            category[i] = lists.setdefault(found, len(lists))
    vectors = {}
    for found, i in lists.items():
        try:
            name = (
                scorer.most_specific_category(bmt, served_category(bmt, found))
                if found
                else "biolink:NamedThing"
            )
            vectors[i] = scorer.vector(txn, scorer.CATEGORY, name)
        except (ValueError, KeyError):
            continue
    tokens = np.lib.format.open_memmap(
        out / "node_tokens.npy", "w+", np.float16, (n, width)
    )
    context = np.zeros((n, scorer.NODE_CONTEXT_DIM), np.float32)
    held = np.zeros(n, bool)
    for i, curie in enumerate(curies):
        raw = txn.get(scorer.lmdb_key(scorer.NODE_CONTEXT, curie))
        if raw is not None:
            context[i] = np.frombuffer(raw, np.float32)
        raw = txn.get(scorer.lmdb_key(scorer.NODE, curie))
        if raw is not None and category[i] in vectors:
            tokens[i] = np.frombuffer(raw, np.float32) + vectors[category[i]]
            held[i] = True
    tokens.flush()
    np.save(out / "node_context.npy", context)
    np.save(out / "node_categories.npy", category)
    (out / "categories.json").write_text(json.dumps([list(found) for found in lists]))
    return held


def build(search_graph: Path, txn, bmt, nodes, edges, out: Path, release=None) -> dict:
    """Write the path graph into ``out``, which exists; returns its counts.
    ``nodes`` and ``edges`` are the KGX release's records."""
    config = json.loads(txn.get(scorer.CONFIG_KEY))
    curies = (search_graph / "nodes.txt").read_text().splitlines()
    index = {curie: i for i, curie in enumerate(curies)}
    n = len(curies)

    log("reading the edges ...")
    pairs, codes, statements = read_edges(edges, index, n)
    if not len(pairs):
        raise SystemExit("no edge joins two nodes of the search graph")
    log(f"{len(pairs):,} edges making {len(statements):,} statements")
    pair, which, sets = group_pairs(pairs, codes, 2 * len(statements))
    del pairs, codes
    ids, phrases = word_sets(bmt, sets, statements)
    log(f"{len(pair):,} pairs say {len(sets):,} things, in {len(phrases):,} phrases")

    phrase_tokens = np.zeros((max(1, len(phrases)), config["token_dim"]), np.float32)
    unheld = np.zeros(len(phrases) + 1, bool)  # the last is for -1
    for i, phrase in enumerate(phrases):
        try:
            phrase_tokens[i] = scorer.vector(txn, scorer.PHRASE, phrase)
        except KeyError:
            unheld[i] = True
    ids[unheld[ids]] = -1
    np.save(out / "phrase_tokens.npy", phrase_tokens)

    log("the nodes ...")
    held = node_arrays(txn, config, bmt, curies, nodes, index, out)

    log("the slots ...")
    offsets = np.load(search_graph / "offsets.npy")
    neighbors = np.load(search_graph / "neighbors.npy")
    weights = np.load(search_graph / "weights.npy").astype(np.float32)
    row = np.repeat(np.arange(n), np.diff(offsets))
    usable = np.isfinite(weights)
    row, neighbors, weights = row[usable], neighbors[usable], weights[usable]
    order = np.lexsort((weights, row))
    row, neighbors, weights = row[order], neighbors[order], weights[order]
    offsets = np.zeros(n + 1, np.int64)
    np.cumsum(np.bincount(row, minlength=n), out=offsets[1:])
    np.save(out / "offsets.npy", offsets)
    np.save(out / "neighbors.npy", neighbors.astype(np.int32))
    np.save(out / "weights.npy", weights)

    low, high = np.minimum(row, neighbors), np.maximum(row, neighbors)
    at = np.searchsorted(pair, low * n + high).clip(max=len(pair) - 1)
    known = (pair[at] == low * n + high) & held[low] & held[high]
    from_low = np.where(known[:, None], ids[which[at]], -1)
    np.save(
        out / "slot_phrases.npy",
        np.where((row == low)[:, None], from_low, from_low[:, ::-1]),
    )

    log("the edge context ...")
    slot_context = np.lib.format.open_memmap(
        out / "slot_context.npy", "w+", np.float32, (len(row), len(scorer._EDGE_BASES))
    )
    slot_context[:] = 0
    if config["edge_context"]:
        context = np.zeros((len(pair), slot_context.shape[1]), np.float32)
        in_graph = np.zeros(len(pair), bool)
        in_graph[at[known]] = True
        for i in np.flatnonzero(in_graph).tolist():
            u, v = divmod(int(pair[i]), n)
            raw = txn.get(scorer.edge_context_key(curies[u], curies[v]))
            if raw is not None:
                context[i] = np.frombuffer(raw, np.float32)
        slot_context[known] = context[at[known]]
    slot_context.flush()

    shutil.copy(search_graph / "nodes.txt", out / "nodes.txt")
    (out / "model.pt").write_bytes(txn.get(scorer.MODEL_KEY))
    config["format"] = FORMAT
    config["release"] = release or config.get("release")
    (out / "config.json").write_text(json.dumps(config))
    forward = np.load(out / "slot_phrases.npy", mmap_mode="r")
    return {
        "nodes": n,
        "nodes without a vector": int((~held).sum()),
        "slots": len(row),
        "slots of a pair without edges": int((pair[at] != low * n + high).sum()),
        "slots that cannot be read": int((forward[:, 0] < 0).sum()),
        "phrases": len(phrases),
        "phrases without a vector": int(unheld.sum()),
    }


def main():
    import lmdb

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--search-graph", type=Path, required=True)
    ap.add_argument("--embeddings", type=Path, required=True)
    ap.add_argument("--nodes", type=Path, required=True, help="KGX nodes.jsonl")
    ap.add_argument("--edges", type=Path, required=True, help="KGX edges.jsonl")
    ap.add_argument("--release", help="the graph release, for the worker's log")
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    if args.out.exists() and any(args.out.iterdir()):
        raise SystemExit(f"{args.out} is not empty")
    partial = args.out.with_name(args.out.name + ".partial")
    if partial.exists():
        raise SystemExit(f"{partial} is left from an interrupted build; remove it")
    partial.mkdir(parents=True)
    env = lmdb.open(str(args.embeddings), readonly=True, lock=False, subdir=True)
    with env.begin() as txn:
        _, config = scorer.load_reranker(txn)
        bmt = scorer.load_toolkit(config)
        counts = build(
            args.search_graph,
            txn,
            bmt,
            jsonl(args.nodes),
            jsonl(args.edges),
            partial,
            args.release,
        )
    if args.out.exists():
        args.out.rmdir()
    partial.rename(args.out)
    log(f"wrote {args.out}: " + ", ".join(f"{v:,} {k}" for k, v in counts.items()))


if __name__ == "__main__":
    main()
