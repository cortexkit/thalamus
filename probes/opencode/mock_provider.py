#!/usr/bin/env python3
"""Serve the probe's simulated model responses and count requests for dispatch-fence tests."""
import json
from http.server import ThreadingHTTPServer
from probe import Mock


class Provider(Mock):
    def do_GET(self):
        body = json.dumps({"requests": len(Mock.requests), "captures": Mock.requests}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


server = ThreadingHTTPServer(("127.0.0.1", 0), Provider)
print(server.server_port, flush=True)
try:
    server.serve_forever()
finally:
    server.server_close()
