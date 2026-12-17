"""Loopback provider that serves quota and records model requests before refusing them."""
import json
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlsplit


class Upstream(BaseHTTPRequestHandler):
    captures = []

    def log_message(self, format, *args):
        pass

    def reply(self, status, value):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/quota":
            now = int(time.time())
            self.reply(200, {"plan_type": "pro", "rate_limit": {
                "primary_window": {"used_percent": 1, "limit_window_seconds": 18000,
                                   "reset_at": now + 14400},
                "secondary_window": {"used_percent": 1, "limit_window_seconds": 604800,
                                     "reset_at": now + 604800},
            }})
        else:
            self.reply(200, {"captures": self.captures})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
        # Google's Gemini API names the model in the path and takes its key in a header.
        self.captures.append({"path": urlsplit(self.path).path,
                              "model": body.get("model"),
                              "authorization": self.headers.get("Authorization"),
                              "goog_api_key": self.headers.get("x-goog-api-key")})
        self.reply(400, {"type": "error", "error": {"type": "invalid_request_error",
                                                   "message": "fixture request captured"}})


with HTTPServer(("127.0.0.1", 0), Upstream) as server:
    print(server.server_port, flush=True)
    server.serve_forever()
