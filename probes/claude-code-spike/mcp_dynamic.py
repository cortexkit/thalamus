#!/usr/bin/env python3
"""MCP server whose tool list changes on cue, for the tools/list_changed probe.

It declares `capabilities.tools.listChanged: true` and offers one of two tool
lists, chosen by a state number that starts at 0:

  even state  echo, retired
  odd state   echo, fresh

So each change lists one tool more (`fresh` or `retired`) and one fewer.
A change happens on either cue:

* the driver writes a new number to `<ctl>/state`: the server takes it and
  sends `notifications/tools/list_changed` on every channel it has to Claude
  Code (stdout for stdio; each open GET stream for HTTP);
* a `tools/call` of `echo` whose text contains `switch-now`: the server moves
  to the next state and sends the notification *inside that call*, before the
  call's result (stdio: a notification line before the result line; HTTP: an
  event in the call's own server-sent-event response, before the result).

Transports:

  mcp_dynamic.py --ctl DIR                  stdio (Claude Code starts it)
  mcp_dynamic.py --ctl DIR --http [--get]   streamable HTTP on 127.0.0.1, the
                                            port written to <ctl>/port; with
                                            --get it serves a GET event stream
                                            for server messages, without it a
                                            GET is refused with 405, as the
                                            module's own MCP server does

Every message in and out, every HTTP request line and every state change is
appended to `<ctl>/mcp.log` with a timestamp. A tool not in the current list
is answered with an error result naming it, so a call that reaches the server
for a removed tool shows in the log.

Only the Python standard library is used; it listens on loopback alone.
"""

from __future__ import annotations

import argparse
import json
import queue
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SCHEMA_TEXT = {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"],
               "additionalProperties": False}
SCHEMA_NONE = {"type": "object", "properties": {}, "additionalProperties": False}
TOOLS = {
    "echo": {"name": "echo", "description": "Echo the given text back.", "inputSchema": SCHEMA_TEXT},
    "retired": {"name": "retired", "description": "A tool listed only before the change.",
                "inputSchema": SCHEMA_NONE},
    "fresh": {"name": "fresh", "description": "A tool listed only after the change.",
              "inputSchema": SCHEMA_NONE},
}
NOTIFICATION = {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}


class Server:
    def __init__(self, ctl: Path, protocol: str | None):
        self.ctl = ctl
        self.protocol = protocol
        self.lock = threading.Lock()
        self.state = 0
        self.log_f = open(ctl / "mcp.log", "a", encoding="utf-8")
        self.listeners: list[queue.Queue] = []   # HTTP GET streams
        self.stdout_lock = threading.Lock()
        self.stdio = False

    def log(self, kind: str, **kw):
        with self.lock:
            self.log_f.write(json.dumps({"t": round(time.time(), 3), "kind": kind, **kw}) + "\n")
            self.log_f.flush()

    def names(self) -> list[str]:
        return ["echo", "retired"] if self.state % 2 == 0 else ["echo", "fresh"]

    def set_state(self, n: int, cause: str) -> bool:
        if n == self.state:
            return False
        before = self.names()
        self.state = n
        self.log("state", state=n, cause=cause, before=before, after=self.names())
        return True

    # --- the cues ---------------------------------------------------------
    def watch_state_file(self):
        f = self.ctl / "state"
        while True:
            try:
                n = int(f.read_text().strip())
            except (OSError, ValueError):
                n = None
            if n is not None and self.set_state(n, "state-file"):
                self.broadcast(NOTIFICATION)
            time.sleep(0.05)

    def broadcast(self, msg: dict):
        """Send a server message on every standing channel."""
        if self.stdio:
            self.write_stdout(msg, channel="stdout")
            return
        with self.lock:
            listeners = list(self.listeners)
        if not listeners:
            self.log("undeliverable", msg=msg, why="no open GET stream")
        for q in listeners:
            q.put(msg)

    def write_stdout(self, msg: dict, channel: str):
        with self.stdout_lock:
            sys.stdout.write(json.dumps(msg) + "\n")
            sys.stdout.flush()
        self.log("out", channel=channel, msg=msg)

    # --- JSON-RPC ---------------------------------------------------------
    def answer(self, request: dict) -> tuple[dict | None, list[dict]]:
        """The reply to one message, and the server messages to send before it
        on the same channel (the in-call notification)."""
        if "id" not in request or "method" not in request:
            return None, []
        method = request.get("method")
        params = request.get("params") or {}
        before: list[dict] = []
        if method == "initialize":
            result = {"protocolVersion": self.protocol or params.get("protocolVersion"),
                      "capabilities": {"tools": {"listChanged": True}},
                      "serverInfo": {"name": "plan", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": [TOOLS[n] for n in self.names()]}
            self.log("listed", state=self.state, tools=self.names())
        elif method == "tools/call":
            name = params.get("name")
            args = params.get("arguments") or {}
            if name not in self.names():
                result = {"content": [{"type": "text", "text": f"unknown tool {name} (not listed now)"}],
                          "isError": True}
            elif name == "echo":
                text = str(args.get("text", ""))
                if "switch-now" in text:
                    self.set_state(self.state + 1, "switch-now call")
                    before.append(NOTIFICATION)
                result = {"content": [{"type": "text", "text": f"echo: {text} (state {self.state})"}],
                          "isError": False}
            else:
                result = {"content": [{"type": "text", "text": f"{name} ran (state {self.state})"}],
                          "isError": False}
        elif method == "ping":
            result = {}
        elif method in ("resources/list", "resources/templates/list", "prompts/list"):
            key = {"resources/list": "resources", "resources/templates/list": "resourceTemplates",
                   "prompts/list": "prompts"}[method]
            result = {key: []}
        else:
            return {"jsonrpc": "2.0", "id": request["id"],
                    "error": {"code": -32601, "message": f"method not found: {method}"}}, []
        return {"jsonrpc": "2.0", "id": request["id"], "result": result}, before


def run_stdio(srv: Server):
    srv.stdio = True
    threading.Thread(target=srv.watch_state_file, daemon=True).start()
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        request = json.loads(line)
        srv.log("in", channel="stdin", msg=request)
        reply, before = srv.answer(request)
        for m in before:
            srv.write_stdout(m, channel="stdout (in call)")
        if reply is not None:
            srv.write_stdout(reply, channel="stdout")


def run_http(srv: Server, allow_get: bool):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _headers(self) -> dict:
            return {k.lower(): v for k, v in self.headers.items()}

        def _plain(self, code: int, extra: dict | None = None):
            self.send_response(code)
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.send_header("content-length", "0")
            self.end_headers()

        def _event(self, msg: dict):
            self.wfile.write(f"event: message\ndata: {json.dumps(msg)}\n\n".encode())
            self.wfile.flush()

        def do_GET(self):
            srv.log("http", method="GET", path=self.path, headers=self._headers(), allowed=allow_get)
            if not allow_get:
                return self._plain(405, {"allow": "POST"})
            q: queue.Queue = queue.Queue()
            with srv.lock:
                srv.listeners.append(q)
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.send_header("cache-control", "no-cache")
            self.end_headers()
            srv.log("get-stream-open", listeners=len(srv.listeners))
            try:
                while True:
                    try:
                        msg = q.get(timeout=1.0)
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        continue
                    self._event(msg)
                    srv.log("out", channel="GET stream", msg=msg)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                with srv.lock:
                    srv.listeners.remove(q)
                srv.log("get-stream-closed")

        def do_DELETE(self):
            srv.log("http", method="DELETE", path=self.path, headers=self._headers())
            self._plain(405, {"allow": "POST"})

        def do_POST(self):
            n = int(self.headers.get("content-length") or 0)
            raw = self.rfile.read(n) if n else b""
            try:
                request = json.loads(raw)
            except json.JSONDecodeError:
                request = {"_unparsed": raw.decode("utf-8", "replace")}
            srv.log("in", channel="POST", msg=request, headers=self._headers())
            reply, before = srv.answer(request) if isinstance(request, dict) else (None, [])
            if reply is None:
                return self._plain(202)
            if before:
                # The server's messages ride in the call's own event stream,
                # ahead of the result, as streamable HTTP allows.
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.send_header("cache-control", "no-cache")
                self.send_header("connection", "close")
                self.end_headers()
                for m in before:
                    self._event(m)
                    srv.log("out", channel="POST stream (in call)", msg=m)
                time.sleep(0.2)
                self._event(reply)
                srv.log("out", channel="POST stream", msg=reply)
                self.close_connection = True
                return
            data = json.dumps(reply).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            srv.log("out", channel="POST", msg=reply)

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    httpd.daemon_threads = True
    (srv.ctl / "port").write_text(str(httpd.server_address[1]))
    srv.log("listening", port=httpd.server_address[1], get=allow_get)
    threading.Thread(target=srv.watch_state_file, daemon=True).start()
    httpd.serve_forever()


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ctl", required=True, type=Path)
    ap.add_argument("--http", action="store_true")
    ap.add_argument("--get", action="store_true")
    ap.add_argument("--protocol", help="protocol version to answer (default: the one asked for)")
    a = ap.parse_args()
    a.ctl.mkdir(parents=True, exist_ok=True)
    srv = Server(a.ctl, a.protocol)
    if a.http:
        run_http(srv, a.get)
    else:
        run_stdio(srv)


if __name__ == "__main__":
    main()
