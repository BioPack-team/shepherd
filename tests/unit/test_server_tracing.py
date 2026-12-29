"""The server's trace spans, recorded with an in-memory exporter."""

import httpx
import pytest
from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import SpanKind
from starlette.routing import Mount

from shepherd_server.server import APP

CALLER_TRACE = "0af7651916cd43dd8448eb211c80319c"
CALLER_SPAN = "b7ad6b7169203331"

ARA_PATHS = [
    route.path
    for route in APP.routes
    if isinstance(route, Mount) and isinstance(route.app, FastAPI)
]


@pytest.fixture(scope="module")
def exporter():
    """One for the module: the instrumented APP keeps the first provider it sees."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    with pytest.MonkeyPatch.context() as patch:
        # set_tracer_provider works only once per process
        patch.setattr(trace, "_TRACER_PROVIDER", provider)
        yield exporter


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["", *ARA_PATHS])
async def test_a_request_gets_one_span_in_the_callers_trace(exporter, prefix):
    """FastAPI 0.142 and later would add spans of its own for a mounted ARA."""
    exporter.clear()
    transport = httpx.ASGITransport(app=APP)
    async with httpx.AsyncClient(transport=transport, base_url="http://shepherd") as c:
        await c.post(
            f"{prefix}/query",
            content="not JSON",
            headers={"traceparent": f"00-{CALLER_TRACE}-{CALLER_SPAN}-01"},
        )
    (span,) = exporter.get_finished_spans()
    assert span.kind is SpanKind.SERVER
    assert f"{span.context.trace_id:032x}" == CALLER_TRACE
    assert f"{span.parent.span_id:016x}" == CALLER_SPAN
