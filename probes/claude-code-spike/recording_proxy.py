#!/usr/bin/env python3
"""Recording pass-through proxy for the Anthropic Messages API.

Used only by real-haiku.sh on the operator's own machine. Claude Code is
pointed at it with ANTHROPIC_BASE_URL; every request is forwarded unchanged
to the upstream (https://api.anthropic.com unless --upstream says otherwise)
and the response is streamed back as it arrives.

Each exchange is appended to <out>/requests.jsonl: method, path, request
headers, request body, response status, the response's request-id header
and the response body (the server-sent events, as text). Credentials are
never written: x-api-key, authorization, cookie and proxy-authorization
values are replaced by their kind ("api-key", "bearer", ...). The bodies
can still hold what the model was asked and said, so the output folder stays
on the operator's machine.
"""

from __future__ import annotations

import argparse
import http.client
import json
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SECRET_HEADERS = {"x-api-key", "authorization", "cookie", "proxy-authorization"}
HOP_BY_HOP = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade",
              "proxy-connection", "host", "accept-encoding", "content-length"}


def credential_kind(name: str, value: str) -> str:
    if name == "x-api-key":
        return "api-key"
    if name == "authorization":
        scheme = value.split(" ", 1)[0].lower()
        token = value.split(" ", 1)[1] if " " in value else ""
        # Only the documented prefixes are kept, never the token itself.
        for prefix in ("sk-ant-oat", "sk-ant-api", "sk-ant-"):
            if token.startswith(prefix):
                return f"{scheme} ({prefix}…)"
        return scheme
    return "present"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        self.forward()

    def do_POST(self):
        self.forward()

    def forward(self):
        st = self.server.state  # type: ignore[attr-defined]
        n = int(self.headers.get("content-length") or 0)
        body = self.rfile.read(n) if n else b""
        rec_headers, fwd_headers = {}, {}
        for k, v in self.headers.items():
            lk = k.lower()
            rec_headers[lk] = credential_kind(lk, v) if lk in SECRET_HEADERS else v
            if lk not in HOP_BY_HOP:
                fwd_headers[k] = v
        fwd_headers["Host"] = st.upstream.netloc
        fwd_headers["Accept-Encoding"] = "identity"
        if body:
            fwd_headers["Content-Length"] = str(len(body))
        t0 = time.time()
        conn_cls = http.client.HTTPSConnection if st.upstream.scheme == "https" else http.client.HTTPConnection
        conn = conn_cls(st.upstream.netloc, timeout=600)
        path = (st.upstream.path.rstrip("/") + self.path) if st.upstream.path not in ("", "/") else self.path
        status, resp_headers, chunks = 502, {}, []
        try:
            conn.request(self.command, path, body=body, headers=fwd_headers)
            resp = conn.getresponse()
            status = resp.status
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in HOP_BY_HOP and k.lower() != "content-encoding":
                    self.send_header(k, v)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            while True:
                data = resp.read1(65536) if hasattr(resp, "read1") else resp.read(65536)
                if not data:
                    break
                chunks.append(data)
                self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        except Exception as exc:  # report and close; the exchange is still recorded
            chunks.append(f"proxy error: {exc!r}".encode())
            try:
                self.send_error(502, "proxy error")
            except Exception:
                pass
        finally:
            conn.close()
        entry = {"t": t0, "duration_s": round(time.time() - t0, 3), "method": self.command, "path": self.path,
                 "headers": rec_headers, "body": body.decode("utf-8", "replace"), "status": status,
                 "response_request_id": resp_headers.get("request-id"),
                 "response": b"".join(chunks).decode("utf-8", "replace")}
        with st.lock:
            st.seq += 1
            entry["seq"] = st.seq
            st.file.write(json.dumps(entry) + "\n")
            st.file.flush()


class State:
    def __init__(self, out: Path, upstream: str):
        out.mkdir(parents=True, exist_ok=True)
        self.upstream = urllib.parse.urlsplit(upstream)
        self.lock = threading.Lock()
        self.seq = 0
        self.file = open(out / "requests.jsonl", "a", encoding="utf-8")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--upstream", default="https://api.anthropic.com")
    ap.add_argument("--port-file", required=True, type=Path)
    a = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    srv.daemon_threads = True
    srv.state = State(a.out, a.upstream)  # type: ignore[attr-defined]
    a.port_file.write_text(str(srv.server_address[1]))
    srv.serve_forever()


if __name__ == "__main__":
    main()
