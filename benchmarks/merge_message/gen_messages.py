"""Generate a synthetic merge_message workload: a creative-mode query, the
response it accumulates into, and the callbacks aragorn.lookup's sub-queries
post back.

Shape (an ARAGORN "what treats <disease>" query):

- the query: one inferred ``treats`` edge from an unpinned chemical (``SN``)
  to a pinned disease (``ON``);
- callback 0 is the direct lookup (its query graph is the query's, without
  ``knowledge_type``), with one-hop chemical -> disease results;
- callbacks 1..N are the rule sub-queries, built from the real AMIE rule
  templates aragorn.lookup uses (``rules_with_types_cleaned_finalized.json``),
  so each has the rule's extra node ``h`` and its two or three edges.

Like the Retriever, an edge's id is a hash of its statement, so the same edge
(and the same node) comes back in several callbacks; merging those overlaps is
what ``merge_kgraph``'s attribute and source de-duplication is for. Answers
are drawn with a skew, so popular chemicals show up in many rules.

    python gen_messages.py --out out/default              # 11 callbacks
    python gen_messages.py --results 4000 --rule-key contraindicated_for

The generated edges carry little (about 0.6 KB each; 2-3 KB in the ARAX
responses under ``scripts/responses``). ``--attributes-from RESPONSE.json``
adds a real edge's or node's attributes to each generated one, the same ones
wherever that edge or node appears, so payload sizes are realistic.

Writes ``query.json.zst``, ``response.json.zst`` (the stored response before
any merge: the query's message) and ``cb_000.json.zst``... into ``--out``,
zstd-compressed orjson as Shepherd stores them, and a ``manifest.json``.
"""

import argparse
import hashlib
import json
import random
from pathlib import Path
from string import Template

import orjson
import zstandard

RULES = (
    Path(__file__).resolve().parents[2]
    / "workers"
    / "aragorn_lookup"
    / "rules_with_types_cleaned_finalized.json"
)
RULE_KEYS = {
    "treats": '{"predicate": "biolink:treats"}',
    "contraindicated_for": '{"predicate": "biolink:contraindicated_for"}',
}
DISEASE = "MONDO:0005148"
PRIMARY_SOURCES = [
    "infores:drugcentral",
    "infores:chembl",
    "infores:ctd",
    "infores:hetionet",
    "infores:semmeddb",
    "infores:text-mining-provider-targeted",
    "infores:gwas-catalog",
    "infores:biolink",
]
CATEGORY_SETS = {
    "biolink:ChemicalEntity": [
        "biolink:ChemicalEntity",
        "biolink:MolecularEntity",
        "biolink:SmallMolecule",
        "biolink:PhysicalEssence",
        "biolink:NamedThing",
        "biolink:Entity",
    ],
    "biolink:Gene": [
        "biolink:Gene",
        "biolink:GeneOrGeneProduct",
        "biolink:BiologicalEntity",
        "biolink:NamedThing",
        "biolink:Entity",
    ],
    "biolink:DiseaseOrPhenotypicFeature": [
        "biolink:Disease",
        "biolink:DiseaseOrPhenotypicFeature",
        "biolink:BiologicalEntity",
        "biolink:NamedThing",
    ],
}


def write_blob(path: Path, obj) -> int:
    raw = orjson.dumps(obj)
    path.write_bytes(zstandard.compress(raw))
    return len(raw)


class World:
    """The shared knowledge every callback draws from, so overlaps are real:
    the same statement always has the same edge id and the same content."""

    def __init__(self, rnd: random.Random, n_chems: int, n_genes: int, real=None):
        self.rnd = rnd
        # Attribute lists of a real response's edges and nodes, or None.
        self.real_edges, self.real_nodes = real or (None, None)
        self.chems = [f"CHEBI:{100000 + i}" for i in range(n_chems)]
        self.genes = [f"NCBIGene:{1000 + i}" for i in range(n_genes)]
        self.node_cache: dict = {}
        self.edge_cache: dict = {}

    def pick(self, pool, alpha=1.2):
        # Skewed draw: low indices are popular.
        i = int(len(pool) * (self.rnd.random() ** (alpha * 2)))
        return pool[min(i, len(pool) - 1)]

    def node_category(self, nid: str) -> str:
        if nid.startswith("CHEBI"):
            return "biolink:ChemicalEntity"
        if nid.startswith("NCBIGene"):
            return "biolink:Gene"
        return "biolink:DiseaseOrPhenotypicFeature"

    def node(self, nid: str) -> dict:
        """A node as a callback carries it. Most of it is fixed per node; a
        callback may carry a subset of the synonyms (different KPs know
        different ones), which is what makes overlapping nodes merge."""
        base = self.node_cache.get(nid)
        if base is None:
            r = random.Random(nid)
            base = {
                "name": f"name of {nid}",
                "categories": CATEGORY_SETS[self.node_category(nid)],
                "same_as": [
                    f"ALT{k}:{r.randint(1, 10**7)}" for k in range(r.randint(1, 8))
                ],
                "synonyms": [f"synonym {k} of {nid}" for k in range(r.randint(0, 10))],
                "info": r.choice(["infores:ubergraph", "infores:node-normalizer"]),
            }
            if self.real_nodes:
                base["real"] = r.choice(self.real_nodes)
            self.node_cache[nid] = base
        attrs = [
            {
                "attribute_type_id": "biolink:same_as",
                "value": base["same_as"],
                "original_attribute_name": "equivalent_identifiers",
            }
        ]
        if base["synonyms"]:
            k = self.rnd.randint(1, len(base["synonyms"]))
            attrs.append(
                {
                    "attribute_type_id": "biolink:synonym",
                    "value": base["synonyms"][:k],
                    "attribute_source": base["info"],
                }
            )
        attrs.extend(base.get("real", ()))
        return {
            "name": base["name"],
            "categories": list(base["categories"]),
            "attributes": attrs,
        }

    def edge(self, s: str, predicate: str, o: str) -> tuple[str, dict]:
        key = (s, predicate, o)
        cached = self.edge_cache.get(key)
        if cached is None:
            r = random.Random(f"{s}|{predicate}|{o}")
            primary = r.choice(PRIMARY_SOURCES)
            eid = hashlib.sha1("|".join(key).encode()).hexdigest()[:24]
            attrs = [
                {
                    "attribute_type_id": "biolink:publications",
                    "value": [
                        f"PMID:{r.randint(1, 4 * 10**7)}"
                        for _ in range(r.randint(0, 12))
                    ],
                }
            ]
            if r.random() < 0.3:
                attrs.append(
                    {
                        "attribute_type_id": "biolink:has_evidence_count",
                        "value": r.randint(1, 400),
                        "attribute_source": primary,
                    }
                )
            if self.real_edges:
                attrs.extend(r.choice(self.real_edges))
            body = {
                "subject": s,
                "object": o,
                "predicate": predicate,
                "knowledge_level": r.choice(["knowledge_assertion", "not_provided"]),
                "agent_type": r.choice(["manual_agent", "text_mining_agent"]),
                "sources": [
                    {
                        "resource_id": primary,
                        "resource_role": "primary_knowledge_source",
                    },
                    {
                        "resource_id": "infores:retriever",
                        "resource_role": "aggregator_knowledge_source",
                        "upstream_resource_ids": [primary],
                    },
                ],
                "attributes": attrs,
            }
            cached = (eid, body)
            self.edge_cache[key] = cached
        # A fresh copy per callback: callbacks are separate documents.
        return cached[0], orjson.loads(orjson.dumps(cached[1]))


def real_attributes(path: Path):
    """The attribute lists of a real response's edges and of its nodes.

    ``biolink:support_graphs`` is left out: it names aux graphs the generated
    callbacks don't have, and marks an edge as one Shepherd inferred.
    """
    kgraph = json.loads(path.read_text())["message"]["knowledge_graph"]
    return tuple(
        [
            [
                a
                for a in entry.get("attributes") or []
                if a.get("attribute_type_id") != "biolink:support_graphs"
            ]
            for entry in kgraph[kind].values()
        ]
        for kind in ("edges", "nodes")
    )


def original_query():
    return {
        "message": {
            "query_graph": {
                "nodes": {
                    "SN": {"categories": ["biolink:ChemicalEntity"]},
                    "ON": {
                        "ids": [DISEASE],
                        "categories": ["biolink:DiseaseOrPhenotypicFeature"],
                    },
                },
                "edges": {
                    "e0": {
                        "subject": "SN",
                        "object": "ON",
                        "predicates": ["biolink:treats"],
                        "knowledge_type": "inferred",
                    }
                },
            }
        },
        "parameters": {"timeout": 300},
        "submitter": "benchmark",
    }


def rule_query_graphs(rule_key: str, n_rules: int):
    """The sub-query graphs aragorn.lookup would send, as in
    ``expand_aragorn_query`` (a pinned target)."""
    rules = json.loads(RULES.read_text())[RULE_KEYS[rule_key]]
    out = []
    for rule in rules[:n_rules]:
        qs = Template(json.dumps(rule["template"])).substitute(
            source="SN", target="ON", target_id=DISEASE, source_id=""
        )
        q = json.loads(qs)
        del q["query_graph"]["nodes"]["SN"]["ids"]
        out.append(q["query_graph"])
    return out


def bind_node(world: World, qnode: dict, qnode_id: str, fixed: dict):
    if qnode_id in fixed:
        return fixed[qnode_id]
    cats = qnode.get("categories") or ["biolink:NamedThing"]
    pool = world.genes if "biolink:Gene" in cats else world.chems
    return world.pick(pool)


def make_callback(world: World, qgraph: dict, n_results: int) -> dict:
    nodes, edges, results = {}, {}, []
    seen_answers = set()
    for _ in range(n_results * 3):
        if len(results) >= n_results:
            break
        chem = world.pick(world.chems)
        binding = {"SN": chem, "ON": DISEASE}
        for qid, qnode in qgraph["nodes"].items():
            binding[qid] = bind_node(world, qnode, qid, binding)
        key = tuple(sorted(binding.items()))
        if key in seen_answers:
            continue
        seen_answers.add(key)
        edge_bindings = {}
        for qeid, qedge in qgraph["edges"].items():
            eid, body = world.edge(
                binding[qedge["subject"]],
                qedge["predicates"][0],
                binding[qedge["object"]],
            )
            edges.setdefault(eid, body)
            edge_bindings[qeid] = {"ids": [eid]}
        for nid in binding.values():
            if nid not in nodes:
                nodes[nid] = world.node(nid)
        results.append(
            {
                "node_bindings": {q: {"ids": [n]} for q, n in binding.items()},
                "analyses": [
                    {"resource_id": "infores:retriever", "edge_bindings": edge_bindings}
                ],
            }
        )
    return {
        "message": {
            "query_graph": qgraph,
            "knowledge_graph": {"nodes": nodes, "edges": edges},
            "results": results,
        },
        "logs": [
            {"level": "INFO", "message": f"retrieved {len(results)} results"},
        ],
        "schema_version": "2.0.0",
        "biolink_version": "4.4.4",
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", type=Path, default=Path("out/default"))
    ap.add_argument("--rule-key", choices=sorted(RULE_KEYS), default="treats")
    ap.add_argument("--rules", type=int, default=100, help="at most this many rules")
    ap.add_argument(
        "--results", type=int, default=2000, help="results per rule callback"
    )
    ap.add_argument("--lookup-results", type=int, default=300)
    ap.add_argument("--chems", type=int, default=6000)
    ap.add_argument("--genes", type=int, default=3000)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument(
        "--attributes-from",
        type=Path,
        help="a real TRAPI response whose edge and node attributes to add",
    )
    args = ap.parse_args()

    rnd = random.Random(args.seed)
    world = World(
        rnd,
        args.chems,
        args.genes,
        real_attributes(args.attributes_from) if args.attributes_from else None,
    )
    args.out.mkdir(parents=True, exist_ok=True)
    for old in args.out.glob("cb_*.json.zst"):
        old.unlink()

    query = original_query()
    write_blob(args.out / "query.json.zst", query)
    # The stored response starts as the query's message (prepare_stored_response
    # strips the envelope members).
    write_blob(
        args.out / "response.json.zst",
        {"message": {"query_graph": query["message"]["query_graph"]}},
    )

    lookup_qg = orjson.loads(orjson.dumps(query["message"]["query_graph"]))
    del lookup_qg["edges"]["e0"]["knowledge_type"]
    graphs = [lookup_qg] + rule_query_graphs(args.rule_key, args.rules)
    callbacks = []
    for i, qg in enumerate(graphs):
        n = args.lookup_results if i == 0 else args.results
        cb = make_callback(world, qg, n)
        name = f"cb_{i:03d}.json.zst"
        raw = write_blob(args.out / name, cb)
        callbacks.append(
            {
                "file": name,
                "bytes": raw,
                "results": len(cb["message"]["results"]),
                "nodes": len(cb["message"]["knowledge_graph"]["nodes"]),
                "edges": len(cb["message"]["knowledge_graph"]["edges"]),
            }
        )
    manifest = {
        "args": {k: str(v) for k, v in vars(args).items()},
        "callbacks": callbacks,
    }
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=1))
    total = sum(c["bytes"] for c in callbacks)
    print(
        f"{len(callbacks)} callbacks, {total / 1e6:.1f} MB uncompressed, in {args.out}"
    )


if __name__ == "__main__":
    main()
