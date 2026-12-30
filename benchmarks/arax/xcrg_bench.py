"""Profile xCRG (connect(action=xcrg), the catrax-xcrg package) on a query the
size of a real one.

    PYTHONHASHSEED=0 python xcrg_bench.py [--unpatched] [--profile DIR] [--digest FILE]

The mock Retriever answers xCRG's direct lookup and its TF batches with
synthetic answers shaped like the ones in a real trace of an inferred MVP2
query (487 TFs in 6 batches; about 950 direct results and 37,000 two-hop
results; 500 answers over about 17,000 edges). The NGD and PMID databases are
synthetic too.

It runs xCRG as the arax worker does, with the replacements of
``shepherd_utils/arax_xcrg_patches.py``; ``--unpatched`` runs the package as
released. The answer's digest (``sha=``) is the same either way.
"""

import argparse, gc, hashlib, json, os, random, re, resource, sqlite3, struct, sys
import subprocess, time, urllib.request
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data", "xcrg")
PORT = 18473
GENE = "NCBIGene:7157000"
N_CHEMS = 9000
SEED = 20261209


def chem(i):
    return f"CHEBI:{100000 + i}"


# ---------------------------------------------------------------- mock data
def attributes(rng, publications):
    """A tier-0 edge's attributes: about 1.5 KB of JSON, as real ones are."""
    out = [
        {
            "attribute_type_id": "biolink:publications",
            "value": [
                f"PMID:{rng.randrange(10**7, 4 * 10**7)}" for _ in range(publications)
            ],
            "value_type_id": "linkml:Uriorcurie",
        },
        {"attribute_type_id": "biolink:evidence_count", "value": publications},
        {
            "attribute_type_id": "biolink:has_supporting_text",
            "value": [
                "The compound significantly altered expression of the gene in "
                "treated cells compared with controls (p < 0.01). " * 2
                for _ in range(min(publications, 3))
            ],
        },
        {"attribute_type_id": "biolink:original_predicate", "value": "biolink:affects"},
        {
            "attribute_type_id": "biolink:has_confidence_score",
            "value": round(rng.random(), 3),
        },
        {"attribute_type_id": "biolink:update_date", "value": "2026-09-28"},
    ]
    return out


def edge(rng, subject, obj, direction):
    return {
        "subject": subject,
        "object": obj,
        "predicate": "biolink:affects",
        "knowledge_level": "knowledge_assertion",
        "agent_type": "manual_agent",
        "sources": [
            {"resource_id": "infores:ctd", "resource_role": "primary_knowledge_source"},
            {
                "resource_id": "infores:translator-ctd-kgx",
                "resource_role": "aggregator_knowledge_source",
                "upstream_resource_ids": ["infores:ctd"],
            },
        ],
        "qualifiers": [
            {
                "qualifier_type_id": "biolink:object_aspect_qualifier",
                "qualifier_value": "activity_or_abundance",
            },
            {
                "qualifier_type_id": "biolink:object_direction_qualifier",
                "qualifier_value": direction,
            },
            {
                "qualifier_type_id": "biolink:qualified_predicate",
                "qualifier_value": "biolink:causes",
            },
        ],
        "attributes": attributes(rng, 1 + int(rng.paretovariate(1.3)) % 12),
    }


def node(name, category, ic):
    return {
        "name": name,
        "categories": [category, "biolink:NamedThing"],
        "attributes": [
            {"attribute_type_id": "biolink:information_content", "value": ic},
            {
                "attribute_type_id": "biolink:description",
                "value": f"{name} is an entity. " * 6,
            },
        ],
    }


def response(nodes, edges, results):
    return {
        "status": "Success",
        "description": f"Execution completed, obtained {len(results)} results.",
        "schema_version": "2.0.0",
        "biolink_version": "4.4.4",
        "message": {
            "knowledge_graph": {"nodes": nodes, "edges": edges},
            "results": results,
        },
    }


class Universe:
    """Which chemicals affect which TF, and the gene: a few hub chemicals
    affect many TFs (they become the top answers, with dozens of paths)."""

    def __init__(self):
        self.weights = [1.0 / (i + 1) ** 0.75 for i in range(N_CHEMS)]

    def chems_for(self, key, mean):
        rng = random.Random(f"{SEED}:{key}")
        n = max(1, int(rng.expovariate(1.0 / mean)))
        return sorted(set(rng.choices(range(N_CHEMS), self.weights, k=n)))

    def direct(self, qg):
        rng = random.Random(f"{SEED}:direct")
        subject, obj = self.qids(qg)
        direction = "decreased"
        nodes = {GENE: node("TARGET", "biolink:Gene", 60.0)}
        edges, results = {}, []
        for c in sorted(set(rng.choices(range(N_CHEMS), self.weights, k=1150))):
            nodes[chem(c)] = node(f"chemical {c}", "biolink:SmallMolecule", 40 + c % 50)
            ids = []
            for k in range(1 + (rng.random() < 0.4)):
                edge_id = f"d-{c}-{k}"
                edges[edge_id] = edge(rng, chem(c), GENE, direction)
                ids.append(edge_id)
            results.append(
                {
                    "node_bindings": {
                        subject: {"ids": [chem(c)]},
                        obj: {"ids": [GENE]},
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:retriever",
                            "edge_bindings": {"direct": {"ids": ids}},
                        }
                    ],
                }
            )
        return response(nodes, edges, results)

    @staticmethod
    def qids(qg):
        e = next(iter(qg["edges"].values()))
        return (
            (e["subject"], e["object"])
            if "e0" not in qg["edges"]
            else (
                qg["edges"]["e0"]["subject"],
                qg["edges"]["e1"]["object"],
            )
        )

    def two_hop(self, qg):
        subject, obj = self.qids(qg)
        d0 = qg["edges"]["e0"]["constraints"]["qualifiers"][0][
            "biolink:object_direction_qualifier"
        ]
        d1 = qg["edges"]["e1"]["constraints"]["qualifiers"][0][
            "biolink:object_direction_qualifier"
        ]
        nodes = {GENE: node("TARGET", "biolink:Gene", 60.0)}
        edges, results = {}, []
        for tf in qg["nodes"]["tf"]["ids"]:
            rng = random.Random(f"{SEED}:{tf}:{d0}:{d1}")
            if rng.random() < 0.35:
                continue  # this TF doesn't affect the gene this way
            nodes[tf] = node(f"TF {tf}", "biolink:Gene", 55.0)
            e1_ids = []
            for k in range(1 + (rng.random() < 0.3)):
                e1 = f"e1-{tf}-{d1}-{k}"
                edges[e1] = edge(rng, tf, GENE, d1)
                e1_ids.append(e1)
            for c in self.chems_for(f"{tf}:{d0}", 125):
                nodes.setdefault(
                    chem(c), node(f"chemical {c}", "biolink:SmallMolecule", 40 + c % 50)
                )
                e0 = f"e0-{c}-{tf}-{d0}"
                edges[e0] = edge(rng, chem(c), tf, d0)
                results.append(
                    {
                        "node_bindings": {
                            subject: {"ids": [chem(c)]},
                            "tf": {"ids": [tf]},
                            obj: {"ids": [GENE]},
                        },
                        "analyses": [
                            {
                                "resource_id": "infores:retriever",
                                "edge_bindings": {
                                    "e0": {"ids": [e0]},
                                    "e1": {"ids": e1_ids},
                                },
                            }
                        ],
                    }
                )
        return response(nodes, edges, results)


def serve():
    universe = Universe()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def do_POST(self):
            query = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            qg = query["message"]["query_graph"]
            answer = (
                universe.two_hop(qg) if "e0" in qg["edges"] else universe.direct(qg)
            )
            body = json.dumps(answer).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()


def write_dbs(ngd_neighbors):
    """curie_ngd (one JSON adjacency list per CURIE) and curie_to_pmids (int32
    blobs), in the tier0-20260928 layout xCRG reads."""
    os.makedirs(DATA, exist_ok=True)
    ngd_path = os.path.join(DATA, f"curie_ngd_symmetric_{ngd_neighbors}.sqlite")
    pmid_path = os.path.join(DATA, "curie_to_pmids.sqlite")
    rng = random.Random(SEED)
    if not os.path.exists(ngd_path):
        con = sqlite3.connect(ngd_path)
        con.execute("CREATE TABLE curie_ngd (curie TEXT PRIMARY KEY, ngd TEXT)")
        gene_row = []  # the same scores from the gene's side
        for c in range(N_CHEMS):
            n = max(5, int(rng.expovariate(1.0 / ngd_neighbors)))
            row = [
                [f"NCBIGene:{rng.randrange(10**6)}", round(rng.random(), 4), 3]
                for _ in range(n)
            ]
            if rng.random() < 0.6:
                row.append([GENE, round(rng.random(), 4), 3])
                gene_row.append([chem(c), row[-1][1], 3])
            con.execute(
                "INSERT INTO curie_ngd VALUES (?, ?)", (chem(c), json.dumps(row))
            )
        con.execute("INSERT INTO curie_ngd VALUES (?, ?)", (GENE, json.dumps(gene_row)))
        con.commit()
        con.close()
    if not os.path.exists(pmid_path):
        con = sqlite3.connect(pmid_path)
        con.execute("CREATE TABLE curie_to_pmids (curie TEXT PRIMARY KEY, pmids BLOB)")
        shared = sorted({rng.randrange(10**7, 4 * 10**7) for _ in range(40000)})
        con.execute(
            "INSERT INTO curie_to_pmids VALUES (?, ?)",
            (GENE, struct.pack(f"<{len(shared)}I", *shared)),
        )
        for c in range(N_CHEMS):
            n = max(3, int(rng.expovariate(1.0 / 400)))
            own = set(rng.sample(shared, min(n // 10 + 1, 50)))
            own.update(rng.randrange(10**7, 4 * 10**7) for _ in range(n))
            con.execute(
                "INSERT INTO curie_to_pmids VALUES (?, ?)",
                (chem(c), struct.pack(f"<{len(own)}I", *sorted(own))),
            )
        con.commit()
        con.close()
    return ngd_path, pmid_path


QUERY = {
    "message": {
        "query_graph": {
            "nodes": {
                "chem": {"categories": ["biolink:ChemicalEntity"]},
                "gene": {"ids": [GENE], "categories": ["biolink:Gene"]},
            },
            "edges": {
                "t": {
                    "subject": "chem",
                    "object": "gene",
                    "predicates": ["biolink:affects"],
                    "knowledge_type": "inferred",
                    "constraints": {
                        "qualifiers": [
                            {
                                "biolink:object_aspect_qualifier": "activity_or_abundance",
                                "biolink:object_direction_qualifier": "decreased",
                            }
                        ]
                    },
                }
            },
        }
    },
    "parameters": {"bypass_cache": True},
}


def digest(answer):
    message = answer["message"]
    # the NGD edges' creation_date is the time of the run
    canon = re.sub(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d[.\d]*(\+00:00)?",
        "T",
        json.dumps(message, sort_keys=True),
    )
    return {
        "message_sha": hashlib.sha256(canon.encode()).hexdigest()[:16],
        "results": len(message["results"]),
        "kg_nodes": len(message["knowledge_graph"]["nodes"]),
        "kg_edges": len(message["knowledge_graph"]["edges"]),
        "aux": len(message.get("auxiliary_graphs") or {}),
        "top": [
            (r["node_bindings"]["chem"]["ids"][0], r["analyses"][0].get("score"))
            for r in message["results"][:5]
        ],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--serve", action="store_true")
    ap.add_argument("--profile")
    ap.add_argument(
        "--unpatched",
        action="store_true",
        help="run the package as released, without the worker's replacements",
    )
    ap.add_argument(
        "--compact",
        choices=("package", "all"),
        help="run shepherd_utils.arax_xcrg_compact, with this concurrency",
    )
    ap.add_argument("--digest")
    ap.add_argument("--dump", help="write the whole answer here")
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--gc", default="off", help="off (as the worker runs it) or on")
    ap.add_argument(
        "--ngd-neighbors",
        type=int,
        default=2000,
        help="mean adjacency-list length per CURIE",
    )
    a = ap.parse_args()
    if a.serve:
        return serve()

    ngd_path, pmid_path = write_dbs(a.ngd_neighbors)
    server = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--serve"])
    try:
        for _ in range(100):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{PORT}/", timeout=1)
                break
            except Exception:
                time.sleep(0.1)
        import xcrg

        sys.path.insert(0, os.path.abspath(os.path.join(HERE, "..", "..")))
        from shepherd_utils import arax_xcrg_patches

        assert arax_xcrg_patches.install()
        if a.unpatched:
            for module, name, original in arax_xcrg_patches.replaced():
                setattr(module, name, original)
        config = xcrg.Config(
            retriever_url=f"http://127.0.0.1:{PORT}/query",
            curie_ngd_db_file=ngd_path,
            curie_to_pmids_db_file=pmid_path,
            timeout=timedelta(seconds=600),
            tiers=[0],
            tf_batch_size=200,
            resource_id="infores:arax",
            trapi_schema_version="2.0.0",
            biolink_version="4.4.4",
        )
        for rep in range(a.repeat):
            lines = []

            class Reporter(xcrg.Reporter):
                def handle_message(self, message):
                    if isinstance(message, xcrg.Log_Message) and message.level >= 20:
                        lines.append(
                            message.msg % message.args if message.args else message.msg
                        )

            profiler = None
            if a.profile:
                from pyinstrument import Profiler

                profiler = Profiler(interval=0.005, async_mode="disabled")
                profiler.start()
            gc.collect()
            if a.gc == "off":
                gc.disable()
            cpu0, wall0 = time.process_time(), time.perf_counter()
            arax_xcrg_patches.reset()
            query = json.loads(json.dumps(QUERY))
            if a.compact:
                from shepherd_utils import arax_xcrg_compact

                answer = arax_xcrg_compact.run_query(
                    query, config, Reporter(), a.compact
                )
            else:
                answer = xcrg.run_query(query=query, config=config, reporter=Reporter())
            cpu, wall = time.process_time() - cpu0, time.perf_counter() - wall0
            gc.enable()
            if profiler:
                profiler.stop()
                os.makedirs(a.profile, exist_ok=True)
                name = "xcrg_unpatched" if a.unpatched else "xcrg"
                with open(os.path.join(a.profile, name + ".txt"), "w") as f:
                    f.write(
                        profiler.output_text(
                            unicode=True, show_all=True, timeline=False
                        )
                    )
                with open(os.path.join(a.profile, name + ".html"), "w") as f:
                    f.write(profiler.output_html())
            d = digest(answer)
            size = len(json.dumps(answer))
            fetched = [l for l in lines if l.startswith("xCRG Retriever response")]
            n_in = sum(int(l.split("results=")[1].split(";")[0]) for l in fetched)
            print(
                f"rep {rep}: wall={wall:.1f}s cpu={cpu:.1f}s  retriever results in={n_in} "
                f"({len(fetched)} calls)  out: results={d['results']} kg={d['kg_nodes']}n/{d['kg_edges']}e "
                f"aux={d['aux']} bytes={size / 1e6:.1f}MB  "
                f"rss={resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024}MB sha={d['message_sha']}"
            )
            print(
                "  "
                + "  ".join(
                    f"{k.removeprefix('arax.xcrg.')}={v:.0f}"
                    for k, v in arax_xcrg_patches.stats().items()
                )
            )
            if a.compact:
                print(
                    "  "
                    + "  ".join(
                        f"{k}={v:.2f}s" for k, v in arax_xcrg_compact.timings.items()
                    )
                )
            if a.dump:
                with open(a.dump, "w") as f:
                    json.dump(answer, f, sort_keys=True)
            if a.digest:
                with open(a.digest, "w") as f:
                    json.dump(d, f, indent=1)
    finally:
        server.kill()


if __name__ == "__main__":
    main()
