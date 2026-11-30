"""Compare merge_message benchmark runs: timings, and the merged responses.

    python compare.py times out/python.json out/rust.json [...]
    python compare.py messages out/python.final.json.zst out/rust.final.json.zst

``times`` prints each run's phases side by side, with the speedup of every
run over the first.

``messages`` checks that two final responses say the same thing. The merge
mints a uuid4 for every aux graph and inferred edge, so those are renamed
after their content first (an aux graph by its edges, an inferred edge by its
statement and its support); lists that come out of a Python ``set`` (node
categories, merged aux-graph edges) are compared as sets, as is an inferred
edge's support list. Everything else -- key sets, values, result order -- has
to match exactly. Exits 1 on a difference.
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

import orjson
import zstandard

SUPPORT = "biolink:support_graphs"


def load(path: Path):
    data = path.read_bytes()
    if path.suffix == ".zst":
        data = zstandard.ZstdDecompressor().stream_reader(data).read()
    return orjson.loads(data)


def h(obj) -> str:
    return hashlib.sha1(orjson.dumps(obj, option=orjson.OPT_SORT_KEYS)).hexdigest()[:16]


def is_inferred(edge) -> bool:
    return any(
        str(s.get("resource_id", "")).startswith("infores:shepherd-")
        and s.get("resource_role") == "primary_knowledge_source"
        for s in edge.get("sources") or []
    )


def canonical(doc):
    msg = doc["message"]
    kg = msg.get("knowledge_graph") or {}
    edges = kg.get("edges") or {}
    aux = msg.get("auxiliary_graphs") or {}

    # Aux graphs Shepherd made hold callback edges (never an inferred edge),
    # so they can be named first, by their edges.
    aux_name = {}
    taken = {}
    for aux_id, graph in aux.items():
        base = "aux:" + h(sorted(graph.get("edges") or []))
        n = taken.get(base, 0)
        taken[base] = n + 1
        aux_name[aux_id] = base if n == 0 else f"{base}#{n}"

    def support_of(edge):
        for a in edge.get("attributes") or []:
            if a.get("attribute_type_id") == SUPPORT:
                return a
        return None

    edge_name = {}
    taken = {}
    for edge_id, edge in edges.items():
        if not is_inferred(edge):
            continue
        support = support_of(edge)
        sup = sorted(aux_name.get(x, x) for x in (support or {}).get("value") or [])
        base = "inferred:" + h(
            [
                edge.get("subject"),
                edge.get("predicate"),
                edge.get("object"),
                edge.get("qualifiers"),
                sup,
            ]
        )
        n = taken.get(base, 0)
        taken[base] = n + 1
        edge_name[edge_id] = base if n == 0 else f"{base}#{n}"

    def ren_edge(x):
        return edge_name.get(x, x)

    new_edges = {}
    for edge_id, edge in edges.items():
        support = support_of(edge)
        if support is not None:
            support["value"] = sorted(
                aux_name.get(x, x) for x in support.get("value") or []
            )
        new_edges[ren_edge(edge_id)] = edge
    kg["edges"] = new_edges
    for node in (kg.get("nodes") or {}).values():
        if isinstance(node.get("categories"), list):
            node["categories"] = sorted(node["categories"])
    if aux:
        msg["auxiliary_graphs"] = {
            aux_name[a]: {
                **g,
                "edges": sorted(ren_edge(e) for e in g.get("edges") or []),
            }
            for a, g in aux.items()
        }
    for result in msg.get("results") or []:
        for analysis in result.get("analyses") or []:
            for binding in (analysis.get("edge_bindings") or {}).values():
                binding["ids"] = [ren_edge(e) for e in binding.get("ids") or []]
            if "support_graphs" in analysis:
                analysis["support_graphs"] = [
                    aux_name.get(a, a) for a in analysis["support_graphs"]
                ]
    return doc


def diff(a, b, path="", out=None, limit=20):
    if out is None:
        out = []
    if len(out) >= limit:
        return out
    if isinstance(a, dict) and isinstance(b, dict):
        for k in a.keys() - b.keys():
            out.append(f"{path}/{k}: only in first")
        for k in b.keys() - a.keys():
            out.append(f"{path}/{k}: only in second")
        for k in a.keys() & b.keys():
            diff(a[k], b[k], f"{path}/{k}", out, limit)
            if len(out) >= limit:
                break
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            out.append(f"{path}: list lengths {len(a)} != {len(b)}")
        for i, (x, y) in enumerate(zip(a, b)):
            diff(x, y, f"{path}[{i}]", out, limit)
            if len(out) >= limit:
                break
    elif a != b or type(a) is not type(b):
        out.append(f"{path}: {json.dumps(a)[:120]} != {json.dumps(b)[:120]}")
    return out


def cmd_messages(paths):
    base = canonical(load(paths[0]))
    ok = True
    for p in paths[1:]:
        other = canonical(load(p))
        problems = diff(base, other)
        m = other["message"]
        summary = (
            f"{len(m.get('results') or [])} results, "
            f"{len((m.get('knowledge_graph') or {}).get('edges') or {})} edges, "
            f"{len(m.get('auxiliary_graphs') or {})} aux graphs"
        )
        if problems:
            ok = False
            print(f"{paths[0].name} vs {p.name}: DIFFERENT ({summary})")
            for line in problems:
                print("  " + line)
        else:
            print(f"{paths[0].name} vs {p.name}: same ({summary})")
    return 0 if ok else 1


ORDER = [
    "decompress",
    "parse",
    "merge",
    "merge_kgraph",
    "filter_repeated_nodes",
    "filter_promiscuous_results",
    "merge_results_by_node",
    "prepare",
    "serialize",
    "compress",
    "total",
]


def cmd_times(paths):
    runs = [json.loads(p.read_text()) for p in paths]
    names = [r.get("impl", p.stem) for r, p in zip(runs, paths)]
    width = max(12, *(len(n) + 2 for n in names))
    print(f"{'ms':<28}" + "".join(f"{n:>{width}}" for n in names))
    for k in ORDER:
        vals = [r["seconds"].get(k) for r in runs]
        if all(v is None for v in vals):
            continue
        indent = (
            "  "
            if k
            not in (
                "decompress",
                "parse",
                "merge",
                "prepare",
                "serialize",
                "compress",
                "total",
            )
            else ""
        )
        cells = "".join(
            f"{'-' if v is None else f'{v * 1000:.1f}':>{width}}" for v in vals
        )
        print(f"{indent + k:<28}{cells}")
    t0 = runs[0]["seconds"]["total"]
    print(
        f"{'speedup vs ' + names[0]:<28}"
        + "".join(f"{t0 / r['seconds']['total']:>{width - 1}.2f}x" for r in runs)
    )
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("what", choices=["times", "messages"])
    ap.add_argument("paths", nargs="+", type=Path)
    args = ap.parse_args()
    sys.exit(
        cmd_times(args.paths) if args.what == "times" else cmd_messages(args.paths)
    )


if __name__ == "__main__":
    main()
