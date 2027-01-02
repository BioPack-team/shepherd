"""Synthetic data for the aragorn.pathfinder benchmark, at the real graph's size.

Writes to ``--out``, all of it made up:

    search_graph/   the worker's CSR (offsets, neighbors, weights, nodes.txt)
    kg/             every pair's edges, which the stand-in Retriever answers from
    tokens_<width>/ node and phrase tokens and the context tables, as arrays
    model_<width>.pt  the reranker's architecture with random weights
    queries.json    source/target pairs from hub-to-hub down to sparse

Nodes get degrees from a power law and pairs the weights the real build gives
them (evidence, plus 0.25 log(deg deg), plus genericity), so hubs are dense but
costly, as they are there. Scores mean nothing: random weights measure speed
and whether two routes agree, never answer quality.

    python benchmarks/aragorn_pathfinder/gen_data.py --out DIR [--scale 0.1]
"""

import argparse
import io
import json
import time
from pathlib import Path

import numpy as np

NODES = 1_770_000
PAIRS = 20_000_000
SKEW, SHIFT = 0.9, 20
MAX_PAIR_EDGES = 3
WIDTHS = (128, 256)
PREFIXES = ["NCBIGene", "CHEBI", "MONDO", "HP", "UBERON", "GO", "UniProtKB", "PUBCHEM"]
CATEGORIES = [
    ["biolink:Gene", "biolink:BiologicalEntity", "biolink:NamedThing"],
    ["biolink:SmallMolecule", "biolink:ChemicalEntity", "biolink:NamedThing"],
    ["biolink:Disease", "biolink:BiologicalEntity", "biolink:NamedThing"],
    ["biolink:PhenotypicFeature", "biolink:BiologicalEntity", "biolink:NamedThing"],
    ["biolink:GrossAnatomicalStructure", "biolink:NamedThing"],
    ["biolink:BiologicalProcess", "biolink:BiologicalEntity", "biolink:NamedThing"],
    ["biolink:Protein", "biolink:BiologicalEntity", "biolink:NamedThing"],
    ["biolink:MolecularMixture", "biolink:ChemicalEntity", "biolink:NamedThing"],
]
#  (predicate, qualifiers): what an edge can say
STATEMENTS = [
    (f"biolink:{p}", None)
    for p in (
        "related_to",
        "interacts_with",
        "physically_interacts_with",
        "directly_physically_interacts_with",
        "affects",
        "regulates",
        "causes",
        "contributes_to",
        "treats",
        "treats_or_applied_or_studied_to_treat",
        "expressed_in",
        "located_in",
        "has_phenotype",
        "gene_associated_with_condition",
        "genetically_associated_with",
        "participates_in",
        "coexpressed_with",
        "correlated_with",
        "associated_with",
        "part_of",
        "has_part",
        "similar_to",
        "homologous_to",
        "disease_has_location",
    )
] + [
    (
        "biolink:affects",
        {
            "qualified_predicate": "biolink:causes",
            "object_aspect_qualifier": aspect,
            "object_direction_qualifier": direction,
        },
    )
    for aspect in ("activity", "abundance", "expression", "activity_or_abundance")
    for direction in ("increased", "decreased")
]


def make_graph(rng, num_nodes, num_pairs):
    share = (np.arange(num_nodes) + SHIFT) ** -SKEW
    edges_at = np.cumsum(share / share.sum())
    drawn = int(num_pairs * 1.12)
    a = np.searchsorted(edges_at, rng.random(drawn)).clip(0, num_nodes - 1)
    b = np.searchsorted(edges_at, rng.random(drawn)).clip(0, num_nodes - 1)
    apart = a != b
    key = np.unique(
        np.minimum(a, b)[apart].astype(np.int64) * num_nodes + np.maximum(a, b)[apart]
    )
    a, b = key // num_nodes, key % num_nodes
    degree = np.bincount(a, minlength=num_nodes) + np.bincount(b, minlength=num_nodes)
    weight = (
        rng.gamma(2.0, 0.8, len(a))
        + 0.25 * (np.log(degree[a]) + np.log(degree[b]))
        + rng.random(len(a))
    )
    return a, b, weight, degree


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--scale", type=float, default=1.0)
    ap.add_argument("--seed", type=int, default=0)
    args = ap.parse_args()
    started = time.time()
    rng = np.random.default_rng(args.seed)
    num_nodes, num_pairs = int(NODES * args.scale), int(PAIRS * args.scale)

    a, b, weight, degree = make_graph(rng, num_nodes, num_pairs)
    pairs = len(a)
    source = np.concatenate([a, b])
    order = np.argsort(source, kind="stable")
    offsets = np.zeros(num_nodes + 1, dtype=np.int64)
    np.cumsum(np.bincount(source, minlength=num_nodes), out=offsets[1:])
    graph = args.out / "search_graph"
    graph.mkdir(parents=True, exist_ok=True)
    np.save(graph / "offsets.npy", offsets)
    np.save(graph / "neighbors.npy", np.concatenate([b, a])[order].astype(np.int32))
    np.save(graph / "weights.npy", np.concatenate([weight, weight])[order])
    curies = [f"{PREFIXES[i % len(PREFIXES)]}:{i}" for i in range(num_nodes)]
    (graph / "nodes.txt").write_text("\n".join(curies) + "\n")
    print(
        f"{num_nodes:,} nodes, {pairs:,} pairs, largest degree {degree.max():,} "
        f"({time.time() - started:.0f}s)",
        flush=True,
    )

    # Edges: up to MAX_PAIR_EDGES statements a pair, each stored one way round.
    kg = args.out / "kg"
    kg.mkdir(exist_ok=True)
    count = rng.choice([1, 2, 3], pairs, p=[0.65, 0.23, 0.12]).astype(np.uint8)
    says = rng.integers(0, 2 * len(STATEMENTS), (pairs, MAX_PAIR_EDGES), dtype=np.uint8)
    np.save(kg / "count.npy", count)
    np.save(kg / "says.npy", says)  # statement * 2 + (1 where stored b -> a)
    np.save(kg / "slot_pair.npy", (order % pairs).astype(np.int32))
    np.save(kg / "slot_backward.npy", order >= pairs)
    (kg / "schema.json").write_text(
        json.dumps({"statements": STATEMENTS, "categories": CATEGORIES})
    )

    import torch
    from reranker import PathSequenceScorer

    for width in WIDTHS:
        tokens = args.out / f"tokens_{width}"
        tokens.mkdir(exist_ok=True)
        out = np.lib.format.open_memmap(
            tokens / "nodes.npy", "w+", np.float16, (num_nodes, width)
        )
        for lo in range(0, num_nodes, 1 << 17):
            hi = min(num_nodes, lo + (1 << 17))
            out[lo:hi] = rng.standard_normal((hi - lo, width), dtype=np.float32)
        out.flush()
        torch.manual_seed(args.seed)
        model = PathSequenceScorer(d_model=width).eval()
        buffer = io.BytesIO()
        torch.jit.save(torch.jit.script(model), buffer)
        (args.out / f"model_{width}.pt").write_bytes(buffer.getvalue())
    np.save(
        args.out / "node_context.npy",
        np.column_stack(
            [np.log1p(degree), np.log1p(degree), rng.random(num_nodes), degree % 2]
        ).astype(np.float32),
    )
    np.save(args.out / "edge_context.npy", rng.random((pairs, 5), dtype=np.float32))

    by_degree = np.argsort(-degree)
    queries = {}
    for label, ranks in {
        "hub-hub": (2, 9),
        "hub-large": (5, 900),
        "large-large": (400, 1500),
        "large-medium": (1000, 20_000),
        "medium-medium": (9000, 30_000),
        "small-small": (200_000, 400_000),
    }.items():
        s, t = (int(by_degree[int(r * args.scale) + i]) for i, r in enumerate(ranks))
        queries[label] = {
            "source": curies[s],
            "target": curies[t],
            "degrees": [int(degree[s]), int(degree[t])],
        }
    (args.out / "queries.json").write_text(json.dumps(queries, indent=1))
    print(f"done in {time.time() - started:.0f}s")


if __name__ == "__main__":
    main()
