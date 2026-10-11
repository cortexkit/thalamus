#!/usr/bin/env python3
"""An authenticated health-only server used by lifecycle tests, not a model runner."""
import base64
import json
import os
from pathlib import Path
import signal
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

options = json.loads(Path(__file__).with_name("options.json").read_text())
args = sys.argv[1:]
assert args[0] == "serve"
assert args[args.index("--hostname") + 1] == "127.0.0.1"
port = int(args[args.index("--port") + 1])
root = Path(os.environ["HOME"]).parent
(root / "captured.json").write_text(json.dumps(dict(os.environ)))
if options.get("ignore_term"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
print("server listening", flush=True)
print("fake startup stderr", file=sys.stderr, flush=True)
if options.get("print_password"):
    secret = os.environ["OPENCODE_SERVER_PASSWORD"].encode()
    os.write(1, b"password=" + secret[:31])
    time.sleep(0.01)
    os.write(1, secret[31:] + b"\n")
    os.write(2, b"authorization=" + base64.b64encode(b"opencode:" + secret) + b"\n")
remaining = options.get("spam_bytes", 0)
while remaining:
    chunk = b"N" * min(remaining, 16384)
    remaining -= os.write(1, chunk)
time.sleep(options.get("delay", 0))
password = options.get("password", os.environ["OPENCODE_SERVER_PASSWORD"])
auth = "Basic " + base64.b64encode(("opencode:" + password).encode()).decode()


class Health(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        if self.headers.get("Authorization") != auth:
            self.send_response(401)
            self.end_headers()
            return
        if self.path != "/global/health":
            self.send_response(404)
            self.end_headers()
            return
        body = json.dumps({"healthy": options.get("healthy", True),
                           "version": options.get("version", "1.18.35")}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


HTTPServer(("127.0.0.1", port), Health).serve_forever()
