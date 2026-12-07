"""One query at a time through ARAXQuery, as an ``arax`` pool child runs it.

    PYTHONHASHSEED=0 python run.py [case ...] [--gc off] [--fixes essence,copy,ranker,ngd]
        [--profile DIR] [--latency SECONDS] [--digest FILE] [--json FILE]

Prints wall and CPU time per query, the time per ARAXi action (from ARAX's own
log timestamps), the answer's size, and the Retriever / Node Normalizer calls
made. ``--digest`` writes a hash of each answer, to check that a variant
(``--gc``, ``--fixes``) answers the same. See README.md.
"""

import argparse, copy, json, os, resource, sys, time
from datetime import datetime
import harness as S

ap = argparse.ArgumentParser()
ap.add_argument("cases", nargs="*")
ap.add_argument("--profile")
ap.add_argument("--repeat", type=int, default=1)
ap.add_argument("--stream", action="store_true")
ap.add_argument("--json")
ap.add_argument("--gc", default="default")
ap.add_argument("--fixes", default="")
ap.add_argument("--latency", type=float, default=0.0)
ap.add_argument("--digest")
# The worker's own switches (shepherd_utils/arax_tuning.py), as a query's
# parameters.arax_tuning: the query then runs as the worker runs it, and each
# switch's cost is printed, e.g. --tuning '{"gc_during_query": true}'
ap.add_argument("--tuning", type=json.loads)
a = ap.parse_args()
S.write_data()
proc = S.start_mock(latency=a.latency)
t0 = time.perf_counter()
from shepherd_utils.arax.ARAX_query import ARAXQuery

import_s = time.perf_counter() - t0
S.patch_all()
import gc, hashlib, re

if a.fixes:
    import prototype_fixes

    prototype_fixes.apply(a.fixes.split(","))
DIG = {}
if a.gc == "off":
    gc.disable()
elif a.gc == "freeze":
    gc.collect()
    gc.freeze()
elif a.gc == "tuned":
    gc.collect()
    gc.freeze()
    gc.set_threshold(200000, 20, 100)
from cases import CASES
from workers.arax import worker as W
from shepherd_utils import arax_tuning as T


def action_times(messages):
    """[(label, seconds)] from the INFO 'Processing action' lines of ARAX's log."""
    marks = []
    for m in messages:
        msg = m["message"]
        if msg.startswith("Processing action '"):
            name = msg.split("'")[1]
            params = msg.split("with parameters ", 1)[-1]
            act = ""
            if "'action': '" in params:
                act = ":" + params.split("'action': '")[1].split("'")[0]
            marks.append((name + act, m["timestamp"]))
        elif msg.startswith("Running experimental reranker"):
            marks.append(("rank", m["timestamp"]))
        elif msg.startswith("Calling ResultTransformer"):
            marks.append(("transform+finish", m["timestamp"]))
    marks.append(("END", messages[-1]["timestamp"]))
    ts = [datetime.fromisoformat(t) for _, t in marks]
    return [
        (marks[i][0], (ts[i + 1] - ts[i]).total_seconds())
        for i in range(len(marks) - 1)
    ]


out = {}
for name in a.cases or list(CASES):
    for rep in range(a.repeat):
        q = copy.deepcopy(CASES[name])
        S.mock_stats(reset=True)
        S.NN_STATS.update(calls=0, curies=0, time=0.0)
        prof = None
        if a.profile:
            from pyinstrument import Profiler

            prof = Profiler(interval=0.002, async_mode="disabled")
            prof.start()
        gc.collect()
        g0 = sum(s["collections"] for s in gc.get_stats()[1:])
        c0 = time.process_time()
        w0 = time.perf_counter()
        tuning = None
        if a.tuning is None:
            araxq = ARAXQuery(response_id="R1")
            env = araxq.query_return_message(q)
            w1 = time.perf_counter()
            d = env.to_dict()
            d["http_status"] = getattr(env, "http_status", 200)
            w2 = time.perf_counter()
            # the worker's save path minus the DB write: stdlib dumps+loads, provenance, then orjson
            ser = json.dumps(d, allow_nan=False)
            d2 = json.loads(ser)
            W.arax_log_entries(d2)
            d2 = W.add_shepherd_arax_to_edge_sources(d2)
        else:
            q.setdefault("parameters", {})["arax_tuning"] = a.tuning
            with T.query_tuning(q) as switches:
                with T.query_gc(own_process=True) as gc_stats:
                    araxq = ARAXQuery(response_id="R1")
                    env = araxq.query_return_message(q)
                    w1 = time.perf_counter()
                    d = env.to_dict()
                    d["http_status"] = getattr(env, "http_status", 200)
                    w2 = time.perf_counter()
                    # the worker's save path minus the DB write: stdlib dumps+loads, provenance, then orjson
                    ser = json.dumps(d, allow_nan=False)
                    d2 = json.loads(ser)
                    W.arax_log_entries(d2)
                    d2 = W.add_shepherd_arax_to_edge_sources(d2)
                tuning = {
                    "switches": {**switches, "gc_during_query": gc_stats["on"]},
                    "cost_ms": {k: round(v, 1) for k, v in T.costs_ms().items()},
                    "gc_collections": gc_stats["collections"],
                }
                if not gc_stats["on"]:
                    del env, d2
                    tuning["deferred_collect_ms"] = round(T.collect_deferred(), 1)
        w3 = time.perf_counter()
        cpu = time.process_time() - c0
        if prof:
            prof.stop()
            os.makedirs(a.profile, exist_ok=True)
            open(os.path.join(a.profile, f"{name}.txt"), "w").write(
                prof.output_text(unicode=True, show_all=False, timeline=False)
            )
            open(os.path.join(a.profile, f"{name}.html"), "w").write(prof.output_html())
        msg = d.get("message") or {}
        kg = msg.get("knowledge_graph") or {}
        ms = S.mock_stats()
        if a.digest:
            # timestamps (NGD/FET stamps) masked; everything else must match
            canon = re.sub(
                r"\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?",
                "T",
                json.dumps(msg, sort_keys=True),
            )
            DIG[name] = {
                "message_sha": hashlib.sha256(canon.encode()).hexdigest()[:16],
                "results": [
                    (
                        sorted((k, v["ids"]) for k, v in r["node_bindings"].items()),
                        r["analyses"][0].get("score"),
                    )
                    for r in msg.get("results") or []
                ][:5],
            }
        rec = {
            "status": d.get("status"),
            "query_s": round(w1 - w0, 2),
            "to_dict_s": round(w2 - w1, 2),
            "save_prep_s": round(w3 - w2, 2),
            "cpu_s": round(cpu, 2),
            "bytes": len(ser),
            "results": len(msg.get("results") or []),
            "kg_nodes": len(kg.get("nodes") or {}),
            "kg_edges": len(kg.get("edges") or {}),
            "aux": len(msg.get("auxiliary_graphs") or {}),
            "kp_requests": ms["n"],
            "kp_bytes": ms["bytes"],
            "nn": dict(S.NN_STATS),
            "n_logs": len(araxq.response.messages),
            "maxrss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024,
            "actions": action_times(araxq.response.messages),
            "tuning": tuning,
        }
        out[f"{name}#{rep}"] = rec
        print(
            f"\n== {name} (rep {rep}) status={rec['status']} wall={rec['query_s']}s cpu={rec['cpu_s']}s "
            f"to_dict={rec['to_dict_s']}s save_prep={rec['save_prep_s']}s"
        )
        print(
            f"   results={rec['results']} kg={rec['kg_nodes']}n/{rec['kg_edges']}e aux={rec['aux']} bytes={rec['bytes']/1e6:.1f}MB "
            f"kp_reqs={rec['kp_requests']} kp_bytes={rec['kp_bytes']/1e6:.1f}MB nn={rec['nn']} logs={rec['n_logs']} rss={rec['maxrss_mb']}MB"
        )
        if tuning:
            print(f"   tuning: {json.dumps(tuning)}")
        for label, s in rec["actions"]:
            print(f"   {s:8.2f}s  {label}")
        if d.get("status") not in ("Success", "OK"):
            print("   DESC:", d.get("description"))
            for m in araxq.response.messages:
                if m["level"] in ("ERROR", "WARNING"):
                    print("   ", m["level"], m["message"][:300])
print("gc:", a.gc, gc.get_stats()[2])
print(f"\nimport ARAX: {import_s:.1f}s")
if a.digest:
    json.dump(DIG, open(a.digest, "w"), indent=1, sort_keys=True)
if a.json:
    json.dump(out, open(a.json, "w"), indent=1)
if proc:
    proc.terminate()
