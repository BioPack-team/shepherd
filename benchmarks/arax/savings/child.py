"""One query, one variant, in a process of its own: what an ``arax`` pool
child does for a query, measured. Started by ``run.py``.

    python child.py --query QUERY.json --variant '{"node_normalization": "on"}' --out RUN.json.gz

The process is set up as a prewarmed pool child is (the ARAX library imported
and instrumented) before the clock starts. The query then runs as
``workers/arax_lookup/worker.py:arax_query_task`` runs it, with the database read
and write left out, and ARAX's cache of earlier answers bypassed
(``parameters.bypass_cache``): the garbage collector paused, the Node
Normalizer mode, ARAX itself, and the preparation of the response for saving.

Writes the run's times, its spans and a summary of the answer (for comparing
variants).
"""

import argparse
import gzip
import hashlib
import json
import os
import re
import sys
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
BENCH = os.path.dirname(HERE)
REPO = os.path.dirname(os.path.dirname(BENCH))

TIMESTAMP = re.compile(r"\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?")


def answer_summary(response: dict) -> dict:
    """What of an answer is compared between variants."""
    message = response.get("message") or {}
    graph = message.get("knowledge_graph") or {}
    results = []
    for result in message.get("results") or []:
        key = json.dumps(
            sorted(
                (qnode, sorted(binding.get("ids") or []))
                for qnode, binding in (result.get("node_bindings") or {}).items()
            )
        )
        analyses = result.get("analyses") or [{}]
        results.append([key, analyses[0].get("score")])
    edges = sorted(
        "|".join(str(edge.get(k)) for k in ("subject", "predicate", "object"))
        for edge in (graph.get("edges") or {}).values()
    )
    # Timestamps (NGD and FET stamp their edges) differ from run to run
    canonical = TIMESTAMP.sub("T", json.dumps(message, sort_keys=True))
    return {
        "status": response.get("status"),
        "description": response.get("description"),
        "message_sha": hashlib.sha256(canonical.encode()).hexdigest()[:16],
        "results": results,
        "kg_nodes": sorted(graph.get("nodes") or {}),
        "kg_edges": edges,
        "auxiliary_graphs": len(message.get("auxiliary_graphs") or {}),
    }


def span_records(spans, cpu=None, root_name: str = "arax.query") -> list[dict]:
    """The query's spans as plain records, times in ms from the root's start.
    ``parent`` is the index of a span's parent in the list; ``cpu_ms`` the
    CPU time the process used while the span was open."""
    cpu = cpu or {}
    root = next((s for s in spans if s.name == root_name), None)
    if root is None:
        return []
    by_id = {s.context.span_id: s for s in spans}

    def depth(span) -> int:
        n = 0
        while span.parent is not None and span.parent.span_id in by_id:
            span = by_id[span.parent.span_id]
            n += 1
        return n

    records = []
    index: dict = {}
    for span in sorted(spans, key=lambda s: s.start_time):
        if span.context.trace_id != root.context.trace_id:
            continue
        attributes = dict(span.attributes or {})
        index[span.context.span_id] = len(records)
        record = {
            "name": span.name,
            "depth": depth(span),
            "parent": index.get(span.parent.span_id) if span.parent else None,
            "start_ms": (span.start_time - root.start_time) / 1e6,
            "ms": (span.end_time - span.start_time) / 1e6,
        }
        if span.context.span_id in cpu:
            record["cpu_ms"] = cpu[span.context.span_id] * 1000
        url = attributes.get("http.url") or attributes.get("url.full")
        if url:
            record["url"] = str(url).split("?")[0]
        if span is root:
            record["attributes"] = {
                key: value
                for key, value in attributes.items()
                if isinstance(value, (bool, int, float, str))
            }
        records.append(record)
    return records


def capture_spans() -> tuple[list, dict]:
    """(the spans that end in this process, CPU seconds per span id)."""
    import time

    from opentelemetry import trace
    from opentelemetry.sdk.trace import SpanProcessor, TracerProvider
    from opentelemetry.sdk.trace.export import (
        SimpleSpanProcessor,
        SpanExporter,
        SpanExportResult,
    )

    kept: list = []

    class Keep(SpanExporter):
        def export(self, spans):
            kept.extend(spans)
            return SpanExportResult.SUCCESS

    cpu: dict = {}

    class Cpu(SpanProcessor):
        """The process's CPU time between a span's start and its end. It is
        the whole process's: for spans open at the same time (concurrent
        requests), each one's includes the others' work."""

        def on_start(self, span, parent_context=None):
            cpu[span.context.span_id] = -time.process_time()

        def on_end(self, span):
            if span.context.span_id in cpu:
                cpu[span.context.span_id] += time.process_time()

    provider = TracerProvider()
    provider.add_span_processor(Cpu())
    provider.add_span_processor(SimpleSpanProcessor(Keep()))
    trace.set_tracer_provider(provider)
    return kept, cpu


class Profile:
    """A function-level profile of the query: pyinstrument's call tree where
    it is installed, else cProfile's table. A profiled run is slower, so it
    is never one of the counted runs."""

    def __init__(self, prefix: str | None):
        self.prefix = prefix
        self.profiler = None

    def __enter__(self):
        if not self.prefix:
            return self
        try:
            from pyinstrument import Profiler

            self.profiler = Profiler(interval=0.002, async_mode="disabled")
            self.profiler.start()
        except ImportError:
            import cProfile

            self.profiler = cProfile.Profile()
            self.profiler.enable()
        return self

    def __exit__(self, *exc):
        if self.profiler is None:
            return
        if hasattr(self.profiler, "output_html"):
            self.profiler.stop()
            with open(self.prefix + ".txt", "w") as f:
                f.write(self.profiler.output_text(unicode=True, show_all=False))
            # The same tree with library frames kept (xcrg, pydantic, sqlite):
            # the short one folds them into "[N frames hidden]".
            with open(self.prefix + ".full.txt", "w") as f:
                f.write(self.profiler.output_text(unicode=True, show_all=True))
            with open(self.prefix + ".html", "w") as f:
                f.write(self.profiler.output_html())
        else:
            import io
            import pstats

            self.profiler.disable()
            text = io.StringIO()
            for order in ("cumulative", "tottime"):
                pstats.Stats(self.profiler, stream=text).sort_stats(order).print_stats(
                    60
                )
            with open(self.prefix + ".txt", "w") as f:
                f.write(text.getvalue())


def tape_stats(reset: bool = False) -> dict | None:
    base = os.environ.get("SAVINGS_TAPE_URL")
    if not base:
        return None
    url = base + "/__tape/stats" + ("?reset" if reset else "")
    return json.loads(urllib.request.urlopen(url, timeout=30).read())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--query", required=True)
    parser.add_argument("--variant", required=True, type=json.loads)
    parser.add_argument("--out", required=True)
    parser.add_argument("--answer", help="also write the whole response here")
    parser.add_argument("--profile", help="profile the query; output file prefix")
    args = parser.parse_args()

    # Spans are kept in this process, not exported
    os.environ["OTEL_ENABLED"] = "false"
    sys.path.insert(0, REPO)
    if os.environ.get("SAVINGS_OFFLINE"):
        # The synthetic data and mock services of benchmarks/arax (no network)
        sys.path.insert(0, BENCH)
        import harness

        harness.write_data()
    retriever = os.environ.get("SAVINGS_RETRIEVER_URL")
    if retriever:  # the recording proxy
        os.environ["SYNC_KG_RETRIEVAL_URL"] = retriever
        os.environ["ARAX_XCRG_RETRIEVER_URL"] = retriever
    # Also when it has none: the worker's own setting is not the baseline
    os.environ["ARAX_EXPERIMENTS"] = args.variant.get("experiments") or ""
    spans, span_cpu = capture_spans()

    import time

    from opentelemetry import trace

    from shepherd_utils import (
        arax_experiments,
        arax_normalization,
        arax_xcrg_patches,
        process_usage,
    )
    from shepherd_utils.db import decompress_frame, encode_message
    from shepherd_utils.trapi import prepare_stored_response
    from shepherd_utils.process_pool import gc_paused
    from shepherd_utils.arax_tracing import instrument_arax
    from workers.arax_lookup import worker

    setup_started = time.perf_counter()
    instrument_arax(http_clients=True)
    try:
        from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

        HTTPXClientInstrumentor().instrument()
    except Exception:
        pass
    if os.environ.get("SAVINGS_OFFLINE"):
        harness.patch_all()
    if os.environ.get("SAVINGS_NODENORM_URL"):  # a stand-in Node Normalizer
        from shepherd_utils.arax.NodeSynonymizer.node_synonymizer import (
            NodeSynonymizer,
        )

        NodeSynonymizer._resolved_node_normalizer_url = os.environ[
            "SAVINGS_NODENORM_URL"
        ]
    worker.warm_query_checks()  # a child's prewarm, or its first query
    setup_seconds = time.perf_counter() - setup_started

    with open(args.query) as f:
        query = json.load(f)
    parameters = query.setdefault("parameters", {})
    parameters["arax_node_normalization"] = args.variant["node_normalization"]
    if not os.environ.get("SAVINGS_ARAX_CACHE"):
        # ARAX keeps Retriever's answers (and whole xCRG answers) in Redis
        # for days. A second run of a query would be answered from there and
        # skip the work being measured.
        parameters["bypass_cache"] = True

    tape_stats(reset=True)
    tracer = trace.get_tracer("arax.savings")
    blob = None
    error = None
    with tracer.start_as_current_span("arax.query") as span:
        arax_xcrg_patches.reset()
        usage = process_usage.snapshot()
        response = prepared = None
        try:
            with Profile(args.profile), gc_paused():
                with arax_normalization.query_mode(query) as mode:
                    span.set_attribute("arax.node_normalization", mode)
                    response, _ = worker.run_arax(query, "savings")
                    worker.add_normalization_report(
                        span, response, arax_normalization.report()
                    )
                # The worker's save, less the database write
                with tracer.start_as_current_span("arax.save_response"):
                    if arax_experiments.on("fast_save"):
                        encoded = worker.encode_fast(response, 200)
                        assert encoded, "a null in the response"
                        blob = encoded[0]
                    else:
                        serialized = json.dumps(response, allow_nan=False)
                        prepared = json.loads(serialized)
                        del serialized
                        worker.arax_log_entries(prepared)
                        prepared = worker.add_shepherd_arax_to_edge_sources(prepared)
                        blob = encode_message(prepare_stored_response(prepared))
        except Exception as e:
            error = f"{type(e).__name__}: {e}"
        finally:
            del response, prepared
            span.set_attribute("arax.gc.deferred_collect_ms", worker.collect_garbage())
            for key, value in arax_xcrg_patches.stats().items():
                span.set_attribute(key, value)
            used = process_usage.since(usage)

    # The stored response, compared as it would be read back
    serialized = decompress_frame(blob).decode() if blob else ""
    answer = json.loads(serialized) if serialized else {}
    from shepherd_utils import arax_xcrg_tf_store

    if arax_experiments.on("xcrg_compact"):
        from shepherd_utils.arax_xcrg_compact import timings
    else:
        timings = {}
    run = {
        "variant": args.variant,
        "error": error,
        "setup_seconds": setup_seconds,
        "usage": used,
        "tape": tape_stats(),
        # The recording proxy's address, which the spans show as Retriever's
        "retriever_host": urllib.parse.urlsplit(retriever or "").netloc,
        "spans": span_records(spans, span_cpu),
        "answer": answer_summary(answer),
        "answer_bytes": len(serialized),
        "compact_timings": dict(timings),
        "tf_file_unused": bool(arax_xcrg_tf_store._leave_until),
    }
    with gzip.open(args.out, "wt") as f:
        json.dump(run, f)
    if args.answer and serialized:
        with gzip.open(args.answer, "wt") as f:
            f.write(serialized)


if __name__ == "__main__":
    main()
