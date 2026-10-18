#!/usr/bin/env python3
"""Wire observer and fake ChatGPT for the private, real-Codex gateway test.

Only the observer can alter traffic, to inject otherwise unreachable refusal inputs.
It never supplies a model answer: every answer comes through the actual gateway.
The fake backend checks credentials in memory and redacts them before recording.
"""
import argparse
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading

from probe import Provider


SECRET = "synthetic-g1b-secret-never-record-this"
DUMMY = "thalamus-dummy-not-an-upstream-credential"
HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailer", "transfer-encoding", "upgrade", "host", "content-length"}


def changed(path, headers, raw, fault):
    """Return the actual gateway input; the unmodified Codex bytes are kept separately."""
    headers = [(k.lower(), v) for k, v in headers]
    names = {"no-token": "x-ck-instance", "no-session": "session-id",
             "no-thread": "thread-id"}
    if fault in names:
        headers = [(k, v) for k, v in headers if k != names[fault]]
    for fault_name, name in [("duplicate-token", "x-ck-instance"),
                             ("duplicate-session", "session-id"),
                             ("duplicate-thread", "thread-id")]:
        if fault == fault_name:
            headers += [(k, v) for k, v in headers if k == name]
    replacements = {
        "unknown-token": ("x-ck-instance", "unknown"),
        "wrong-session": ("session-id", "different-thread"),
        "wrong-thread": ("thread-id", "different-thread"),
        "originator": ("originator", "foreign"),
        "user-agent": ("user-agent", "foreign/0.144.0"),
        "auth": ("authorization", "Bearer foreign"),
        "account": ("chatgpt-account-id", "client-account"),
        "encoding": ("content-encoding", "gzip"),
        "api-key": ("x-api-key", "foreign"),
    }
    if fault in replacements:
        name, value = replacements[fault]
        headers = [(k, v) for k, v in headers if k != name] + [(name, value)]
    if fault in {"path", "claude-lane"}:
        path = "/codex/v1/models" if fault == "path" else "/v1/messages"
        if fault == "claude-lane":
            # Real Codex's token, without its dummy bearer, must still fail closed
            # on the other lane. Otherwise the dummy-key rule masks lane isolation.
            headers = [(k, v) for k, v in headers if k != "authorization"]
    if fault in {"kind", "metadata", "chaining", "model"}:
        body = json.loads(raw)
        if fault == "model":
            body["model"] = "wrong-model"
        elif fault == "chaining":
            body["previous_response_id"] = "foreign-response"
        else:
            meta = json.loads(next(v for k, v in headers if k == "x-codex-turn-metadata"))
            meta["request_kind"] = "unknown" if fault == "kind" else "compaction"
            value = json.dumps(meta)
            headers = [(k, value if k == "x-codex-turn-metadata" else v) for k, v in headers]
            if fault == "kind":
                body["client_metadata"]["x-codex-turn-metadata"] = value
        raw = json.dumps(body).encode()
    headers = [(k, v) for k, v in headers if k not in {"content-length", "connection"}]
    headers += [("content-length", str(len(raw))), ("connection", "close")]
    return path, headers, raw


class Backend(Provider):
    def __init__(self, out):
        self.inputs = []
        self.errors = []
        self.responses = []
        self.fault = ""
        self.gateway = None
        self.lock = threading.RLock()
        super().__init__(out)

    def record(self, handler, raw):
        with self.lock:
            headers = [(k.lower(), v) for k, v in handler.headers.raw_items()]
            auth = [v for k, v in headers if k == "authorization"]
            accounts = [v for k, v in headers if k == "chatgpt-account-id"]
            versions = []
            for account in ("a", "b", "c"):
                payload = {"a": "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJhIn0",
                           "b": "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJiIn0",
                           "c": "eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJjIn0"}[account]
                versions += [(account, v) for v in range(20)
                             if auth == [f"Bearer e30.{payload}.{SECRET}-v{v}"]]
            if len(versions) != 1 or accounts != [versions[0][0]]:
                self.errors.append("outbound auth/account header plan differs")
            if handler.path != "/backend-api/codex/responses":
                self.errors.append("wrong backend path")
            if not self.inputs or self.inputs[-1]["sent_raw"] != raw:
                self.errors.append("forwarded body is not byte-identical")
            if self.inputs:
                expected = [(k, v) for k, v in self.inputs[-1]["sent_headers"]
                            if k not in HOP | {"authorization", "x-api-key", "x-ck-instance"}]
                actual = [(k, v) for k, v in headers
                          if k not in HOP | {"authorization", "chatgpt-account-id"}]
                if expected != actual:
                    self.errors.append("unplanned header diff")
            safe_headers = [(k, "<redacted>" if k == "authorization" else v) for k, v in headers]
            entry = {"path": handler.path, "headers": safe_headers, "raw": raw.decode(),
                     "account": accounts, "version": versions[0][1] if versions else None}
            self.requests.append(entry)
            with (self.out / "upstream.jsonl").open("a") as f:
                f.write(json.dumps(entry) + "\n")

    def state(self):
        with self.lock:
            return {"errors": self.errors, "upstream": self.requests, "responses": self.responses,
                    "inputs": [{k: (v.decode() if isinstance(v, bytes) else v)
                                for k, v in entry.items()} for entry in self.inputs],
                    "remaining_plans": self.plans.qsize()}


def start_observer(backend):
    class Observer(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object):
            pass

        def do_POST(self):
            raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if self.path == "/control":
                control = json.loads(raw)
                with backend.lock:
                    if "gateway" in control:
                        backend.gateway = control["gateway"]
                    if control.get("reset"):
                        backend.inputs.clear()
                        backend.requests.clear()
                        backend.errors.clear()
                        backend.responses.clear()
                    if control.get("release"):
                        backend.release.set()
                    backend.fault = control.get("fault", "")
                    for plan in control.get("plans", []):
                        backend.plan(**plan)
                payload = json.dumps(backend.state()).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            path, headers, sent = changed(self.path, list(self.headers.raw_items()), raw, backend.fault)
            with backend.lock:
                backend.inputs.append({"raw": raw, "sent_raw": sent, "sent_headers": headers})
                with (backend.out / "ingress.jsonl").open("a") as f:
                    f.write(json.dumps({"path": self.path, "headers": list(self.headers.raw_items()),
                                        "raw": raw.decode(), "fault": backend.fault}) + "\n")
            conn = http.client.HTTPConnection("127.0.0.1", backend.gateway, timeout=45)
            try:
                conn.putrequest("POST", path, skip_host=True, skip_accept_encoding=True)
                for k, v in headers:
                    conn.putheader(k, v)
                conn.endheaders(sent)
                response = conn.getresponse()
                payload = response.read()
                with backend.lock:
                    backend.responses.append({"status": response.status, "raw": payload.decode()})
                self.send_response(response.status)
                for k, v in response.getheaders():
                    if k.lower() not in HOP:
                        self.send_header(k, v)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            finally:
                conn.close()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Observer)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    backend = Backend(args.directory)
    observer = start_observer(backend)
    ports = {"upstream": backend.server.server_port, "observer": observer.server_port}
    if 9999 in ports.values():
        raise RuntimeError("refusing reserved port 9999")
    (args.directory / "wire-ready.json").write_text(json.dumps(ports))
    try:
        threading.Event().wait()
    finally:
        observer.shutdown()
        backend.close()


if __name__ == "__main__":
    main()
