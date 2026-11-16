#!/usr/bin/env python3
"""Observe exact request bytes, refuse the first request, then use the rig's model."""

import argparse
import base64
import hashlib
import json
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ANTHROPIC = b'{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 213456 tokens > 200000 maximum"}}'
OPENAI = b'{"error":{"message":"This model\'s maximum context length is 128000 tokens. However, your messages resulted in 140123 tokens. Please reduce the length of the messages.","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--upstream", type=int, required=True)
    parser.add_argument("--refusal", choices=["anthropic", "openai", "none"], required=True)
    args = parser.parse_args()
    records = []
    lock = threading.Lock()
    release = threading.Event()
    started = time.monotonic_ns()
    refused_at = None

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            with lock:
                raw = json.dumps({"captures": records, "refused_at_ms": refused_at}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self):
            nonlocal refused_at
            if self.path == "/release-refusal":
                release.set()
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            with lock:
                first = not records
                record = {"path": self.path, "received_ms": (time.monotonic_ns() - started) / 1e6,
                          "sha256": hashlib.sha256(raw).hexdigest(),
                          "raw_base64": base64.b64encode(raw).decode(), "body": json.loads(raw)}
                records.append(record)
            if first and args.refusal != "none":
                # Snapshot compaction-provider calls before allowing the refusal onto the wire.
                if not release.wait(timeout=20):
                    raise RuntimeError("test never released the first refusal")
                answer = ANTHROPIC if args.refusal == "anthropic" else OPENAI
                status = 400
                headers = {"Content-Type": "application/json"}
            else:
                request = urllib.request.Request(
                    f"http://127.0.0.1:{args.upstream}{self.path}", data=raw,
                    headers={name: value for name, value in self.headers.items()
                             if name.lower() not in ("host", "connection", "content-length")})
                try:
                    response = urllib.request.urlopen(request, timeout=60)
                except urllib.error.HTTPError as error:
                    response = error
                with response:
                    status, answer = response.status, response.read()
                    headers = {"Content-Type": response.headers.get("Content-Type", "application/json")}
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)
            self.wfile.flush()
            with lock:
                record["response_status"] = status
                if first and args.refusal != "none":
                    refused_at = (time.monotonic_ns() - started) / 1e6
                    record["refusal_body"] = answer.decode()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(server.server_port, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
