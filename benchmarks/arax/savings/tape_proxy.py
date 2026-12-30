"""A recording proxy in front of Retriever, so every run of a query gets the
same answers after the same wait.

    python tape_proxy.py --upstream http://retriever:8080 --tape DIR [--latency recorded|SECONDS]

Prints the port it listens on. A request is looked up on the tape by its
method, path and body (JSON bodies with their keys sorted). On the tape: the
recorded answer is served after the recorded wait (``--latency recorded``) or
a fixed one. Not on the tape: the request goes to the upstream, and its answer
and how long it took are recorded.

``GET /__tape/stats`` returns what was served since the last
``/__tape/stats?reset``: hits, misses, the seconds waited on each, and
requests that could not be answered at all (errors).
"""

import argparse
import gzip
import hashlib
import json
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

STATS_PATH = "/__tape/stats"


def request_key(method: str, path: str, body: bytes) -> str:
    """The tape's name for a request. Two JSON bodies that differ only in
    key order or spacing are the same request."""
    try:
        canonical = json.dumps(json.loads(body), sort_keys=True).encode()
    except ValueError:
        canonical = body
    digest = hashlib.sha256()
    for part in (method.encode(), path.encode(), canonical):
        digest.update(part + b"\0")
    return digest.hexdigest()[:32]


class Tape:
    def __init__(self, directory: str, upstream: str, latency: str = "recorded"):
        self.directory = directory
        self.upstream = upstream.rstrip("/")
        self.latency = latency
        self.lock = threading.Lock()
        self.reset()
        os.makedirs(directory, exist_ok=True)

    def reset(self) -> dict:
        stats = getattr(self, "stats", None)
        self.stats = {
            "hits": 0,
            "misses": 0,
            "errors": 0,
            "hits_seconds": 0.0,
            "misses_seconds": 0.0,
        }
        return stats

    def _path(self, key: str) -> str:
        return os.path.join(self.directory, key + ".json.gz")

    def _count(self, kind: str, seconds: float) -> None:
        with self.lock:
            self.stats[kind] += 1
            self.stats[kind + "_seconds"] += seconds

    def answer(self, method: str, path: str, headers: dict, body: bytes) -> dict:
        """{status, content_type, body (bytes)} for a request."""
        key = request_key(method, path, body)
        started = time.perf_counter()
        try:
            with gzip.open(self._path(key), "rt") as f:
                entry = json.load(f)
        except FileNotFoundError:
            entry = self._forward(method, path, headers, body)
            entry["seconds"] = time.perf_counter() - started
            temporary = f"{self._path(key)}.{threading.get_ident()}.tmp"
            with gzip.open(temporary, "wt") as f:
                json.dump(entry, f)
            os.replace(temporary, self._path(key))
            self._count("misses", entry["seconds"])
        else:
            wait = (
                entry["seconds"] if self.latency == "recorded" else float(self.latency)
            )
            remaining = wait - (time.perf_counter() - started)
            if remaining > 0:
                time.sleep(remaining)
            self._count("hits", time.perf_counter() - started)
        return {**entry, "body": bytes.fromhex(entry["body"])}

    def _forward(self, method: str, path: str, headers: dict, body: bytes) -> dict:
        request = urllib.request.Request(
            self.upstream + path, data=body if method != "GET" else None, method=method
        )
        for name in ("Content-Type", "Accept"):
            if headers.get(name):
                request.add_header(name, headers[name])
        try:
            with urllib.request.urlopen(request, timeout=3600) as response:
                status, answer = response.status, response.read()
                content_type = response.headers.get("Content-Type", "")
        except urllib.error.HTTPError as error:
            status, answer = error.code, error.read()
            content_type = error.headers.get("Content-Type", "")
        return {
            "method": method,
            "path": path,
            "status": status,
            "content_type": content_type,
            "body": answer.hex(),
        }


def handler_for(tape: Tape):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def _send(self, status: int, content_type: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type or "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _serve(self, method: str) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            if self.path.startswith(STATS_PATH):
                with tape.lock:
                    stats = tape.reset() if self.path.endswith("?reset") else tape.stats
                    stats = dict(stats)
                self._send(200, "application/json", json.dumps(stats).encode())
                return
            try:
                entry = tape.answer(method, self.path, dict(self.headers), body)
            except Exception as error:  # the upstream can't be reached
                with tape.lock:
                    tape.stats["errors"] += 1
                message = json.dumps({"tape_proxy_error": repr(error)}).encode()
                self._send(502, "application/json", message)
                return
            self._send(entry["status"], entry["content_type"], entry["body"])

        def do_GET(self):
            self._serve("GET")

        def do_POST(self):
            self._serve("POST")

    return Handler


class Server(ThreadingHTTPServer):
    daemon_threads = True
    # Four processes with seven lookups each connect in the same instant; the
    # default of 5 waiting connections refuses some of them
    request_queue_size = 256


def serve(tape: Tape, port: int = 0) -> ThreadingHTTPServer:
    return Server(("127.0.0.1", port), handler_for(tape))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--tape", required=True)
    parser.add_argument("--latency", default="recorded")
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    server = serve(Tape(args.tape, args.upstream, args.latency), args.port)
    print(server.server_address[1], flush=True)
    server.serve_forever()
