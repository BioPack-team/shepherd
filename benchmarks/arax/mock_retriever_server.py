"""Mock Retriever for the benchmark, run as its own process.

    python mock_retriever_server.py PORT EXPAND_PARITY_DIR

Answers one-hop TRAPI 2.0 queries from ``universe.py`` with the parity tests'
matching rules (``tests/unit/arax/expand_parity/mock_retriever.py``), looking
only at the edges of the pinned ids. Answers are cached, and ``LATENCY_S``
adds a fixed delay per request to stand in for Retriever's response time.
"""

import json, os, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, sys.argv[2])  # expand_parity dir (for mock_retriever)
sys.path.insert(0, HERE)  # our universe wins
import universe as U
import mock_retriever as M

NODES, EDGES = M.NODES, M.EDGES
BY_NODE = {}
for eid, e in EDGES.items():
    BY_NODE.setdefault(e["subject"], []).append(eid)
    BY_NODE.setdefault(e["object"], []).append(eid)
LAT = float(os.environ.get("LATENCY_S", "0"))
CACHE = {}
STATS = {"n": 0, "bytes": 0, "inflight": 0, "max_inflight": 0}
LOCK = threading.Lock()


def answer(body):
    qg = body["message"]["query_graph"]
    qnodes, qedges = qg["nodes"], qg.get("edges", {})
    if len(qedges) != 1:
        return M.answer(body)
    ((ek, qe),) = qedges.items()
    sq, oq = qnodes[qe["subject"]], qnodes[qe["object"]]
    pinned = None
    for q in (sq, oq):
        if q.get("ids"):
            c = set()
            for i in q["ids"]:
                c.update(BY_NODE.get(i, ()))
            pinned = c if pinned is None else pinned & c
    cand = sorted(pinned) if pinned is not None else sorted(EDGES)
    kg_nodes, kg_edges, results = {}, {}, []
    for eid in cand:
        e = EDGES[eid]
        if not M.pred_ok(e["predicate"], qe.get("predicates")):
            continue
        orientations = [(e["subject"], e["object"])]
        if e["predicate"] in U.SYMMETRIC:
            orientations.append((e["object"], e["subject"]))
        for s, o in orientations:
            if M.match_node(s, sq) is None or M.match_node(o, oq) is None:
                continue
            kg_edges[eid] = M.kg_edge(eid, "2.0")
            kg_nodes[s] = NODES[s]
            kg_nodes[o] = NODES[o]
            results.append(
                {
                    "node_bindings": {
                        qe["subject"]: {"ids": [s]},
                        qe["object"]: {"ids": [o]},
                    },
                    "analyses": [
                        {
                            "resource_id": "infores:retriever",
                            "edge_bindings": {ek: {"ids": [eid]}},
                        }
                    ],
                }
            )
            break
    return 200, {
        "message": {
            "query_graph": qg,
            "knowledge_graph": {"nodes": kg_nodes, "edges": kg_edges},
            "results": results,
        }
    }


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        with LOCK:
            STATS["inflight"] += 1
            STATS["max_inflight"] = max(STATS["max_inflight"], STATS["inflight"])
        try:
            body = json.loads(raw)
            key = json.dumps(body.get("message"), sort_keys=True)
            if key not in CACHE:
                code, resp = answer(body)
                CACHE[key] = (code, json.dumps(resp).encode())
            code, data = CACHE[key]
            if LAT:
                time.sleep(LAT)
        finally:
            with LOCK:
                STATS["inflight"] -= 1
                STATS["n"] += 1
                STATS["bytes"] += len(data)
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        with LOCK:
            data = json.dumps(STATS).encode()
            if "reset" in self.path:
                STATS.update(n=0, bytes=0, max_inflight=0)
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H)
    srv.daemon_threads = True
    print("ready", flush=True)
    srv.serve_forever()
