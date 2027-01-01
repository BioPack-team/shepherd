"""The synthetic data as a path graph (shepherd_utils/aragorn_path_graph.py).

python benchmarks/aragorn_pathfinder/build_graph.py DATA --width 256
"""

import argparse
import json
import shutil
import time
from pathlib import Path

import numpy as np
from common import load_toolkit
from current import phrase_token
from reranker import SCALAR_NAMES

from shepherd_utils.aragorn_path_graph import FORMAT


def main():
    import scorer

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data", type=Path)
    ap.add_argument("--width", type=int, default=256)
    args = ap.parse_args()
    started = time.time()
    graph, kg = args.data / "search_graph", args.data / "kg"
    out = args.data / f"path_graph_{args.width}"
    out.mkdir(exist_ok=True)
    bmt = load_toolkit()
    schema = json.loads((kg / "schema.json").read_text())

    # How each statement reads, by (statement, walked backwards)
    wording = []
    for predicate, qualifiers in schema["statements"]:
        edge = {
            "predicate": predicate,
            "qualifiers": [
                {"qualifier_type_id": f"biolink:{k}", "qualifier_value": v}
                for k, v in (qualifiers or {}).items()
            ],
        }
        wording += [scorer.edge_phrase(bmt, edge, False)]
        wording += [scorer.edge_phrase(bmt, edge, True)]

    # A pair's phrase is its set of statements; pack the set into one integer.
    says, count = np.load(kg / "says.npy").astype(np.int64), np.load(kg / "count.npy")
    says[np.arange(says.shape[1]) >= count[:, None]] = -1
    phrase_ids, phrases = {}, []
    read = []
    for flip in (0, 1):  # from a to b, from b to a
        codes = np.sort(np.where(says >= 0, (says ^ flip) + 1, 0), axis=1)
        packed = codes[:, 0] | codes[:, 1] << 8 | codes[:, 2] << 16
        kinds, which = np.unique(packed, return_inverse=True)
        ids = np.empty(len(kinds), np.int32)
        for i, kind in enumerate(kinds.tolist()):
            words = {
                wording[c - 1] for c in (kind & 255, kind >> 8 & 255, kind >> 16) if c
            } - {None}
            words = sorted(words)
            if not words:
                ids[i] = -1
                continue
            text = words[0] if len(words) == 1 else "[" + " or ".join(words) + "]"
            if text not in phrase_ids:
                phrase_ids[text] = len(phrases)
                phrases.append(text)
            ids[i] = phrase_ids[text]
        read.append(ids[which])
    (args.data / "phrases.json").write_text(json.dumps(phrases))
    np.save(
        out / "phrase_tokens.npy",
        np.stack([phrase_token(p, args.width) for p in phrases]),
    )
    print(f"{len(phrases):,} phrases ({time.time() - started:.0f}s)", flush=True)

    # Every row cheapest first
    offsets = np.load(graph / "offsets.npy")
    weights = np.load(graph / "weights.npy").astype(np.float32)
    row = np.repeat(np.arange(len(offsets) - 1), np.diff(offsets))
    order = np.lexsort((weights, row))
    pair = np.load(kg / "slot_pair.npy")[order]
    back = np.load(kg / "slot_backward.npy")[order]
    np.save(out / "offsets.npy", offsets)
    np.save(out / "neighbors.npy", np.load(graph / "neighbors.npy")[order])
    np.save(out / "weights.npy", weights[order])
    forward, reverse = read[0][pair], read[1][pair]
    np.save(
        out / "slot_phrases.npy",
        np.column_stack(
            [np.where(back, reverse, forward), np.where(back, forward, reverse)]
        ),
    )
    np.save(
        out / "slot_context.npy",
        np.load(args.data / "edge_context.npy", mmap_mode="r")[pair],
    )
    shutil.copy(args.data / f"tokens_{args.width}/nodes.npy", out / "node_tokens.npy")
    shutil.copy(args.data / "node_context.npy", out / "node_context.npy")
    shutil.copy(graph / "nodes.txt", out / "nodes.txt")
    shutil.copy(args.data / f"model_{args.width}.pt", out / "model.pt")
    np.save(
        out / "node_categories.npy",
        (np.arange(len(offsets) - 1) % len(schema["categories"])).astype(np.int32),
    )
    (out / "categories.json").write_text(json.dumps(schema["categories"]))
    (out / "config.json").write_text(
        json.dumps(
            {
                "format": FORMAT,
                "token_dim": args.width,
                "scalar_names": SCALAR_NAMES,
                "length_scale": {str(n): [0.0, 1.0] for n in (1, 2, 3, 4)},
                "node_context": True,
                "edge_context": True,
                "release": "synthetic",
            }
        )
    )
    print(f"done in {time.time() - started:.0f}s")


if __name__ == "__main__":
    main()
