#!/usr/bin/env python3
"""Evidence probe for the Codex-leg P0 (interception + force-HTTP + auth passthrough).

A minimal capture-and-forward proxy for the OpenAI Codex CLI's ChatGPT backend:
  - listens on 127.0.0.1:<port>, accepts any path
  - dumps the full inbound request (method, path, headers, body) to a capture dir
  - forwards it verbatim to https://chatgpt.com (Host recomputed, hop-by-hop headers
    stripped, body unchanged) — the codex backend path is /backend-api/codex/responses
  - streams the SSE response back chunk-by-chunk while teeing bytes + headers to disk

The point of the P0: prove that a custom [model_providers.openai-mitm] with
supports_websockets=false forces Codex onto plain HTTP/SSE (not WebSocket), that the
ChatGPT OAuth (Authorization: Bearer + ChatGPT-Account-Id) passes through unchanged,
and to capture real Responses-API wire bytes (request + SSE) for the golden fixtures.

Run:  python3 probes/codex_base_url_probe.py [port]   (default 8378)
Then configure ~/.codex/config.toml to point the custom provider's base_url at
http://127.0.0.1:8378 and run `codex`.

Captures land in probes/captures-codex/<n>-req.{json,body} / <n>-resp.{headers,body}.
"""

import http.client
import http.server
import json
import os
import sys
import threading

UPSTREAM_HOST = "chatgpt.com"
CAPTURE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "captures-codex")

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

    def log_message(self, fmt, *args):
        sys.stderr.write("[codex-probe] %s\n" % (fmt % args))

    def _handle(self):
        cid = next_capture_id()
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""

        header_names = {k.lower() for k in self.headers.keys()}
        req_meta = {
            "method": self.command,
            "path": self.path,
            "http_version": self.request_version,
            "headers": list(self.headers.items()),
            "body_len": len(body),
        }
        with open(os.path.join(CAPTURE_DIR, f"{cid:03d}-req.json"), "w") as f:
            json.dump(req_meta, f, indent=2)
        with open(os.path.join(CAPTURE_DIR, f"{cid:03d}-req.body"), "wb") as f:
            f.write(body)
        # Surface the auth/session signals live so the P0 questions are answerable
        # from the console, not just the capture files.
        sys.stderr.write(
            f"[codex-probe] #{cid} {self.command} {self.path} body={len(body)}B "
            f"auth={'authorization' in header_names} "
            f"chatgpt-account-id={'chatgpt-account-id' in header_names} "
            f"session-id={self.headers.get('session-id')} "
            f"conversation-id={self.headers.get('conversation-id')}\n"
        )

        upstream_headers = {
            k: v for k, v in self.headers.items() if k.lower() not in HOP_BY_HOP
        }
        upstream_headers["Host"] = UPSTREAM_HOST
        conn = http.client.HTTPSConnection(UPSTREAM_HOST, timeout=600)
        try:
            conn.request(self.command, self.path, body=body, headers=upstream_headers)
            resp = conn.getresponse()

            resp_headers = resp.getheaders()
            with open(os.path.join(CAPTURE_DIR, f"{cid:03d}-resp.headers"), "w") as f:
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
                self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()

            body_path = os.path.join(CAPTURE_DIR, f"{cid:03d}-resp.body")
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
            sys.stderr.write(
                f"[codex-probe] #{cid} upstream {resp.status} streamed {total}B back\n"
            )
        finally:
            conn.close()

    do_POST = _handle
    do_GET = _handle
    do_PUT = _handle
    do_DELETE = _handle
    do_OPTIONS = _handle


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8378
    os.makedirs(CAPTURE_DIR, exist_ok=True)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), ProbeHandler)
    sys.stderr.write(f"[codex-probe] listening on 127.0.0.1:{port}, capturing to {CAPTURE_DIR}\n")
    server.serve_forever()


if __name__ == "__main__":
    main()
