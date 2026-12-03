"""Which call sites ask the Node Normalizer, for how many CURIEs, and how many of
those were already asked earlier in the same query.

    PYTHONHASHSEED=0 python node_normalizer_calls.py two_hop_medium
"""

import copy, sys, traceback, collections
import harness as S

S.write_data()
proc = S.start_mock()
from shepherd_utils.arax.ARAX_query import ARAXQuery

S.patch_all()
import requests
from cases import CASES

calls = []
orig = requests.Session.post


def post(self, url, *a, **kw):
    if "get_normalized_nodes" in url:
        site = [
            f"{f.filename.split('arax/')[-1]}:{f.name}"
            for f in traceback.extract_stack()
            if "shepherd_utils/arax" in f.filename
            and "node_synonymizer" not in f.filename
        ][-1]
        calls.append((site, list(kw["json"]["curies"])))
    return orig(self, url, *a, **kw)


requests.Session.post = post
for name in sys.argv[1:]:
    calls.clear()
    ARAXQuery(response_id="R").query_return_message(copy.deepcopy(CASES[name]))
    seen = set()
    tot = 0
    print("==", name)
    for site, cur in calls:
        new = set(cur) - seen
        seen |= set(cur)
        tot += len(cur)
        print(f"   {len(cur):6d} curies ({len(new):5d} not asked before)  {site}")
    print(
        f"   total {tot} curies in {len(calls)} HTTP calls; {len(seen)} distinct -> {100*(tot-len(seen))//max(tot,1)}% repeat lookups"
    )
if proc:
    proc.terminate()
