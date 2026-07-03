#!/usr/bin/env python3
"""Evidence probe for the P0 redirect-mechanism fork (charter P0, spec #3 §4).

A minimal capture-and-forward proxy for Anthropic traffic:
  - listens on 127.0.0.1:<port>, accepts any request path
  - dumps the full inbound request (method, path, headers, body) to a capture dir
  - forwards it verbatim to https://api.anthropic.com (Host recomputed, hop-by-hop
    headers stripped, body unchanged)
  - streams the response back chunk-by-chunk (SSE-safe: no buffering) while teeing
    the response bytes + headers to the capture dir

Run:  python3 probes/cc_base_url_probe.py [port]   (default 8377)
Then: ANTHROPIC_BASE_URL=http://127.0.0.1:8377 claude -p "..."

Captures land in probes/captures/<n>-req.{json,txt} / <n>-resp.{txt,body}.
"""

import http.client
import http.server
import json
import os
import sys
import threading

UPSTREAM_HOST = "api.anthropic.com"
CAPTURE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "captures")

# Hop-by-hop headers must not be forwarded (RFC 9110 §7.6.1).
HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",  # recomputed for the upstream
    "content-length",  # recomputed from the body we read
}

_counter_lock = threading.Lock()
_counter = 0


def next_capture_id() -> int:
    global _counter
    with _counter_lock:
        _counter += 1
        return _counter


class ProbeHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # quieter default log, we do our own
        sys.stderr.write("[probe] %s\n" % (fmt % args))

    def _handle(self):
        cid = next_capture_id()
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""

        # --- capture inbound request
        req_meta = {
            "method": self.command,
            "path": self.path,
            "http_version": self.request_version,
            "headers": dict(self.headers.items()),
            "body_len": len(body),
        }
        with open(os.path.join(CAPTURE_DIR, f"{cid:03d}-req.json"), "w") as f:
            json.dump(req_meta, f, indent=2)
        with open(os.path.join(CAPTURE_DIR, f"{cid:03d}-req-body.json"), "wb") as f:
            f.write(body)
        sys.stderr.write(
            f"[probe] #{cid} {self.command} {self.path} body={len(body)}B "
            f"auth={'authorization' in {k.lower() for k in self.headers.keys()}} "
            f"x-api-key={'x-api-key' in {k.lower() for k in self.headers.keys()}}\n"
        )

        # --- forward upstream
        upstream_headers = {
            k: v for k, v in self.headers.items() if k.lower() not in HOP_BY_HOP
        }
        upstream_headers["Host"] = UPSTREAM_HOST
        conn = http.client.HTTPSConnection(UPSTREAM_HOST, timeout=600)
        try:
            conn.request(self.command, self.path, body=body, headers=upstream_headers)
            resp = conn.getresponse()

            resp_headers = resp.getheaders()
            with open(os.path.join(CAPTURE_DIR, f"{cid:03d}-resp-headers.json"), "w") as f:
                json.dump(
                    {"status": resp.status, "reason": resp.reason, "headers": dict(resp_headers)},
                    f,
                    indent=2,
                )

            self.send_response(resp.status, resp.reason)
            is_chunked = False
            for k, v in resp_headers:
                lk = k.lower()
                if lk in ("connection", "keep-alive", "transfer-encoding", "trailer", "upgrade"):
                    if lk == "transfer-encoding" and "chunked" in v.lower():
                        is_chunked = True
                    continue
                self.send_header(k, v)
            if is_chunked:
                # We re-chunk ourselves below (HTTP/1.1 + no Content-Length).
                self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()

            # --- stream response back, teeing to disk
            body_path = os.path.join(CAPTURE_DIR, f"{cid:03d}-resp-body.txt")
            total = 0
            with open(body_path, "wb") as tee:
                while True:
                    chunk = resp.read1(65536)
                    if not chunk:
                        break
                    tee.write(chunk)
                    tee.flush()
                    if is_chunked:
                        self.wfile.write(b"%x\r\n" % len(chunk))
                        self.wfile.write(chunk)
                        self.wfile.write(b"\r\n")
                    else:
                        self.wfile.write(chunk)
                    self.wfile.flush()
                    total += len(chunk)
                if is_chunked:
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
            sys.stderr.write(f"[probe] #{cid} upstream {resp.status} streamed {total}B back\n")
        finally:
            conn.close()

    # Claude Code uses POST for /v1/messages; cover the rest for completeness.
    do_POST = _handle
    do_GET = _handle
    do_PUT = _handle
    do_DELETE = _handle
    do_OPTIONS = _handle


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8377
    os.makedirs(CAPTURE_DIR, exist_ok=True)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), ProbeHandler)
    sys.stderr.write(f"[probe] listening on 127.0.0.1:{port}, capturing to {CAPTURE_DIR}\n")
    server.serve_forever()


if __name__ == "__main__":
    main()
