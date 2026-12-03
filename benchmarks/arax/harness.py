"""Offline setup for benchmarking the in-process ARAX port (see README.md).

Import this before anything from ``shepherd_utils``: it points Shepherd's
settings at a local mock Retriever and at synthetic ARAX data files, which it
writes on first use from ``universe.py`` (in a throwaway process, so the
benchmarked process's heap holds only what an ``arax`` pool child's would).

Reuses the ARAX parity tests' fixtures (``tests/unit/arax``): their mock
Retriever's matching rules, data-file writers and Biolink cache files.
"""

import gzip, json, os, random, shutil, sqlite3, subprocess, sys, time, urllib.request, warnings

warnings.simplefilter("ignore")
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
ARAXT = os.path.join(REPO, "tests/unit/arax")
EXPAND = os.path.join(ARAXT, "expand_parity")
QP = os.path.join(ARAXT, "query_parity")
for p in (REPO, QP, EXPAND, HERE):
    sys.path.insert(0, p)  # HERE first: our universe shadows the test one
DATA = os.environ.get("ARAX_BENCH_DATA", os.path.join(HERE, "data"))
PORT = int(os.environ.get("MOCK_PORT", "18089"))
NN_LAT = float(os.environ.get("NN_LATENCY_S", "0"))

os.environ["SYNC_KG_RETRIEVAL_URL"] = f"http://127.0.0.1:{PORT}/query"
os.environ["ARAX_XCRG_RETRIEVER_URL"] = f"http://127.0.0.1:{PORT}/query"
os.environ["ARAX_PATHFINDER_DBS_DIR"] = os.path.join(DATA, "pathfinder")
os.environ["ARAX_DBS_DIR"] = os.path.join(DATA, "arax")
os.environ.setdefault("ARAX_KP_CACHE_ENABLED", "false")
os.environ["ARAX_BIOLINK_CACHE_DIR"] = os.path.join(DATA, "biolink")
os.environ["SERVER_MATURITY"] = "development"
os.environ["SERVER_URL"] = "http://shepherd.test"
os.environ.setdefault("OTEL_ENABLED", "false")

CATS = {
    "CHEBI": "biolink:SmallMolecule",
    "MONDO": "biolink:Disease",
    "NCBIGene": "biolink:Gene",
    "HP": "biolink:PhenotypicFeature",
}
OTHER_KPS = {"infores:rtx-kg2", "infores:spoke"}
XDTD_DISEASES = ["MONDO:1", "MONDO:5", "MONDO:50"]


def write_xdtd(path, seed=17, n_drugs=60, n_paths=3):
    import fixtures as F, dbs

    NODES, EDGES = F.NODES, F.EDGES
    r = random.Random(seed)
    con = dbs._fresh(path)
    con.execute(
        "CREATE TABLE PREDICTION_SCORE_TABLE (drug_id VARCHAR(255), drug_name VARCHAR(255), disease_id VARCHAR(255), disease_name VARCHAR(255), tn_score FLOAT, tp_score FLOAT, unknown_score FLOAT)"
    )
    con.execute(
        "CREATE TABLE PATH_RESULT_TABLE (drug_id VARCHAR(255), drug_name VARCHAR(255), disease_id VARCHAR(255), disease_name VARCHAR(255), path VARCHAR(255), path_score FLOAT)"
    )
    con.execute(
        "CREATE TABLE NODE_MAPPING_TABLE (id TEXT NOT NULL, name TEXT, category TEXT, extra_attributes TEXT)"
    )
    con.execute(
        "CREATE TABLE EDGE_MAPPING_TABLE (subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT NOT NULL, id TEXT, category TEXT, extra_attributes TEXT)"
    )
    con.executemany(
        "INSERT INTO NODE_MAPPING_TABLE VALUES (?,?,?,?)",
        [
            (nid, n["name"], json.dumps(n["categories"]), None)
            for nid, n in sorted(NODES.items())
        ],
    )
    into = {}
    for e in EDGES.values():
        into.setdefault(e["object"], []).append(e)
    seen = set()
    for disease in XDTD_DISEASES:
        gene_edges = [
            e for e in into.get(disease, []) if e["subject"].startswith("NCBIGene:")
        ]
        paths = {}
        for e2 in gene_edges:
            for e1 in into.get(e2["subject"], []):
                if e1["subject"].startswith("CHEBI:"):
                    ps = paths.setdefault(e1["subject"], [])
                    if len(ps) < n_paths:
                        ps.append([e1, e2])
            if len(paths) >= n_drugs and all(
                len(v) >= n_paths for v in list(paths.values())[:n_drugs]
            ):
                break
        for drug in list(paths)[:n_drugs]:
            tp = round(r.uniform(0.3, 0.99), 4)
            con.execute(
                "INSERT INTO PREDICTION_SCORE_TABLE VALUES (?,?,?,?,?,?,?)",
                (
                    drug,
                    NODES[drug]["name"],
                    disease,
                    NODES[disease]["name"],
                    round(1 - tp, 4),
                    tp,
                    0.0,
                ),
            )
            for edges in paths[drug]:
                parts = [edges[0]["subject"]]
                for e in edges:
                    parts += [e["predicate"], e["object"]]
                con.execute(
                    "INSERT INTO PATH_RESULT_TABLE VALUES (?,?,?,?,?,?)",
                    (
                        drug,
                        NODES[drug]["name"],
                        disease,
                        NODES[disease]["name"],
                        "->".join(parts),
                        round(r.uniform(0, 1), 4),
                    ),
                )
                for e in edges:
                    key = (e["subject"], e["predicate"], e["object"])
                    if key in seen:
                        continue
                    seen.add(key)
                    extras = {
                        "sources": e["sources"],
                        "knowledge_level": "knowledge_assertion",
                        "agent_type": "manual_agent",
                    }
                    con.execute(
                        "INSERT INTO EDGE_MAPPING_TABLE VALUES (?,?,?,?,?,?)",
                        (
                            *key,
                            f"xdtd_edge_{len(seen)}",
                            json.dumps(["biolink:Association"]),
                            json.dumps(extras),
                        ),
                    )
    con.commit()
    con.close()


def write_data():
    if os.path.exists(os.path.join(DATA, "done")):
        return
    if (
        os.environ.get("BENCH_WRITER") != "1"
    ):  # build the universe in a throwaway process
        subprocess.run(
            [sys.executable, "-c", "import harness as S; S.write_data()"],
            check=True,
            env=dict(os.environ, BENCH_WRITER="1"),
            cwd=HERE,
        )
        return
    import fixtures as F, dbs

    NODES = F.NODES
    shutil.rmtree(DATA, ignore_errors=True)
    bl = os.environ["ARAX_BIOLINK_CACHE_DIR"]
    os.makedirs(bl)
    shutil.copy(os.path.join(EXPAND, "biolink_lookup_map_4.4.4_v5.pickle"), bl)
    with (
        gzip.open(os.path.join(EXPAND, "biolink_model_4.4.4.yaml.gz")) as fi,
        open(os.path.join(bl, "biolink_model_4.4.4.yaml"), "wb") as fo,
    ):
        shutil.copyfileobj(fi, fo)
    arax, pf = os.environ["ARAX_DBS_DIR"], os.environ["ARAX_PATHFINDER_DBS_DIR"]
    F.write_tier0_sqlite(
        os.path.join(pf, "tier0-info-for-overlay_v1.0_tier0-20260928.sqlite")
    )
    F.write_fda_pickle(os.path.join(arax, "fda_approved_drugs_v1.0.pickle"))
    pmids = dbs.write_curie_to_pmids(
        os.path.join(arax, "curie_to_pmids_v1.0_tier0-20260928.sqlite"),
        tier0_20260928=True,
    )
    dbs.write_curie_ngd(os.path.join(pf, "curie_ngd_v1.0_tier0-20260928.sqlite"), pmids)
    dbs.OMOP = {c: 1000 + i for i, c in enumerate(sorted(NODES)[:40])}
    dbs.write_cohd(os.path.join(arax, "COHDdatabase_v1.0_KG2.8.0.db"))
    write_xdtd(
        os.path.join(arax, "ExplainableDTD_v1.0-tier0-20260928-all_with_paths.db")
    )
    open(os.path.join(DATA, "done"), "w").close()


def start_mock(latency=None):
    """Start the mock Retriever in its own process unless one is already up."""
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{PORT}/stats", timeout=1).read()
        return None
    except Exception:
        pass
    env = dict(os.environ)
    if latency is not None:
        env["LATENCY_S"] = str(latency)
    p = subprocess.Popen(
        [
            sys.executable,
            os.path.join(HERE, "mock_retriever_server.py"),
            str(PORT),
            EXPAND,
        ],
        env=env,
        stdout=subprocess.PIPE,
    )
    p.stdout.readline()
    return p


def mock_stats(reset=False):
    return json.loads(
        urllib.request.urlopen(
            f"http://127.0.0.1:{PORT}/stats" + ("?reset" if reset else "")
        ).read()
    )


NN_STATS = {"calls": 0, "curies": 0, "time": 0.0}


class _FakeResp:
    def __init__(self, data):
        self._d = data
        self.status_code = 200

    def raise_for_status(self):
        pass

    def json(self):
        return self._d


def patch_all():
    """Fake the network edges of the port: NodeNorm HTTP (with optional latency), SmartAPI KP names."""
    import requests
    import shepherd_utils.arax.Expand.kp_selector as ks

    ks.get_smartapi_kp_names = lambda log: set(OTHER_KPS)
    orig_post = requests.Session.post

    def post(self, url, *a, **kw):
        if "get_normalized_nodes" in url:
            curies = kw["json"]["curies"]
            NN_STATS["calls"] += 1
            NN_STATS["curies"] += len(curies)
            if NN_LAT:
                # NodeNorm is roughly linear in batch size
                d = NN_LAT * max(1, len(curies)) / 1000.0 + 0.05
                NN_STATS["time"] += d
                time.sleep(d)
            out = {}
            for c in curies:
                p = c.split(":")[0]
                if p in CATS:
                    name = f"{p} thing {c.split(':')[1]}"
                    out[c] = {
                        "id": {"identifier": c, "label": name},
                        "equivalent_identifiers": [{"identifier": c, "label": name}],
                        "type": [CATS[p], "biolink:NamedThing"],
                        "information_content": 80.0,
                    }
                else:
                    out[c] = None
            return _FakeResp(out)
        return orig_post(self, url, *a, **kw)

    requests.Session.post = post
