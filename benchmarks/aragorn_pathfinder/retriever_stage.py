"""Retriever's part of the pathfinder benchmark. Run with Retriever's Python,
from its repository's environment.

    python retriever_stage.py DIR

For each DIR/lookup_*.json, runs Retriever's own ``async_lookup`` with a
Gandalf that answers at once with DIR/lookup_*.response.json, and keeps the
callback it posts as DIR/callback_*.zst. Then the /rehydrate route's body
handling, if DIR/rehydrate.response.json is there. The metakg check, the job
queue and the network are left out.
"""

import asyncio
import json
import statistics
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import orjson
import retriever.lookup.lookup as lookup
from retriever.data_tiers.tier_0.gandalf.driver import GandalfDriver
from retriever.types.general import QueryInfo
from starlette.datastructures import Headers
from translator_tom.v2_0 import Infores
from translator_tom.v2_0.model_dicts import EdgeDictUtil



REPEAT = 3


class Reply:
    """The parts of an httpx response the driver reads."""

    def __init__(self, body: bytes):
        self.content = body

    @property
    def text(self):
        return self.content.decode()

    def raise_for_status(self):
        return self


class Session:
    def __init__(self, body=b""):
        self.body = body
        self.sent = None

    async def post(self, *args, content=None, **kwargs):
        self.sent = content
        return Reply(self.body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


async def supported(*args, **kwargs):
    return True


async def main():
    directory = Path(sys.argv[1])
    driver = GandalfDriver()
    lookup.qgraph_supported = supported
    lookup.tier_manager.get_driver = lambda tier: driver
    driver.get_release_version = lambda: None
    driver.up = True
    lookup.MONGO_QUEUE = SimpleNamespace(put=lambda *a, **k: None)

    async def client():
        return None

    driver._ensure_client = client
    report = {}
    for path in sorted(directory.glob("lookup_?.json")):
        body = path.read_bytes()
        answer = (directory / f"{path.stem}.response.json").read_bytes()
        times = []
        for _ in range(REPEAT + 1):
            driver._http_session = Session(answer)
            callback = Session()
            lookup.get_callback_client = lambda: callback
            t0 = time.perf_counter()
            query = lookup.AsyncQuery.model_validate_json(body)
            t1 = time.perf_counter()
            await lookup.async_lookup(
                QueryInfo(
                    endpoint="/asyncquery",
                    method="POST",
                    headers=Headers({"callback-accept-encoding": "zstd"}),
                    body=query,
                    job_id="benchmark",
                    tier=0,
                    timeout=300,
                ),
                {},
            )
            t2 = time.perf_counter()
            assert callback.sent, "no callback was posted"
            times.append((t1 - t0, t2 - t1))
        (directory / f"callback_{path.stem[-1]}.zst").write_bytes(callback.sent)
        parse, rest = (statistics.median(c) * 1e3 for c in zip(*times[1:]))
        report[path.stem] = {
            "retriever parse request": parse,
            "retriever relay": rest,
        }
    if (directory / "rehydrate.response.json").exists():
        body = (directory / "rehydrate.json").read_bytes()
        driver._http_session = Session(
            (directory / "rehydrate.response.json").read_bytes()
        )
        times = []
        for _ in range(REPEAT + 1):
            t0 = time.perf_counter()
            response = await driver.run_query(orjson.loads(body))
            for edge in response["message"]["knowledge_graph"]["edges"].values():
                EdgeDictUtil.append_aggregator(edge, Infores("infores:retriever"))
            out = orjson.dumps(response)
            times.append(time.perf_counter() - t0)
        (directory / "rehydrated.json").write_bytes(out)
        report["rehydrate"] = {
            "retriever relay": statistics.median(times[1:]) * 1e3
        }
    (directory / "retriever.report").write_text(json.dumps(report, indent=1))


asyncio.run(main())
