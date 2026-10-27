#!/usr/bin/env python3
"""An authenticated health-only server used by lifecycle tests, not a model runner.

`"lane": "v2"` in options.json switches to the OpenCode 2 personality: `opencode v` version
output, OPENCODE_PASSWORD, authenticated `/api/info`, `/global/health` as unauthenticated HTML
and a `/api/plugin` listing built from the configured plugin directory.
"""
import base64
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
import urllib.request
import urllib.parse
import uuid
import threading

rows = []
status = {}
options = json.loads(Path(__file__).with_name("options.json").read_text())
v2 = options.get("lane") == "v2"
version = options.get("version", "2.0.26" if v2 else "1.18.35")


def inherited_token():
    """Read the bridge token once from its inherited pipe and close it, as the plugin does."""
    fd = os.environ.get("THALAMUS_BRIDGE_TOKEN_FD")
    if fd is None:
        return None
    chunks = []
    while True:
        chunk = os.read(int(fd), 4096)
        if not chunk:
            break
        chunks.append(chunk)
    os.close(int(fd))
    return b"".join(chunks).decode()

def bridge(path, body):
    request = urllib.request.Request(os.environ["THALAMUS_BRIDGE_URL"] + path,
        data=json.dumps({"protocol_version": 2, "request_id": str(uuid.uuid4()), "session_id": "ses_fake", **body}).encode(),
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json", "Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=1) as response:
        return json.load(response)


args = sys.argv[1:]
if args == ["--version"]:
    print(("opencode v" + version) if options.get("version_prefix", v2) else version)
    sys.exit(0)
assert args[0] == "serve"
assert args[args.index("--hostname") + 1] == "127.0.0.1"
port = int(args[args.index("--port") + 1])
if options.get("require_port_zero"):
    assert port == 0, "the module pre-picked the host's port"
root = Path(os.environ["HOME"]).parent
(root / "captured.json").write_text(json.dumps(dict(os.environ)))
(root / "captured_cwd.txt").write_text(os.getcwd())
token = inherited_token()
if token is not None:
    (root / "token_read.json").write_text(json.dumps({"token": token}))
if options.get("launch_evidence"):
    # THALAMUS_BRIDGE_TOKEN here is the token the plugin side received through its pipe;
    # the environment no longer carries it.
    evidence = {key: os.environ.get(key) for key in ("THALAMUS_BRIDGE_URL", "THALAMUS_NATIVE_TOOLS")}
    evidence["THALAMUS_BRIDGE_TOKEN"] = token
    Path(options["launch_evidence"]).write_text(json.dumps(evidence))
if options.get("tool_probe"):
    # Stand-in for a model-run shell tool started after the plugin loaded: it inherits the
    # server environment and every inheritable descriptor, as OpenCode's tools do.
    probe = subprocess.run(["/bin/sh", "-c", 'env; printf "FD_READ:"; cat <&"$THALAMUS_BRIDGE_TOKEN_FD" 2>&1; printf ":FD_END"'],
                           close_fds=False, capture_output=True, text=True, timeout=10)
    (root / "tool_probe.txt").write_text(probe.stdout + probe.stderr)
if options.get("tool_group"):
    # OpenCode 2 starts each shell tool detached in its own process group. The host leaves such
    # a tool running when it stops, so this one ends by itself.
    tool = subprocess.Popen(["sleep", "20"], start_new_session=True)
    (root / "tool.pid").write_text(str(tool.pid))
if options.get("ignore_term"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
print("fake startup stderr", file=sys.stderr, flush=True)
password_env = "OPENCODE_PASSWORD" if v2 else "OPENCODE_SERVER_PASSWORD"
def startup_noise():
    if options.get("print_password"):
        secret = os.environ[password_env].encode()
        if v2:
            os.write(1, b"server password " + secret + b"\n")
        os.write(1, b"password=" + secret[:31])
        time.sleep(0.01)
        os.write(1, secret[31:] + b"\n")
        os.write(2, b"authorization=" + base64.b64encode(b"opencode:" + secret) + b"\n")
    remaining = options.get("spam_bytes", 0)
    while remaining:
        chunk = b"N" * min(remaining, 16384)
        remaining -= os.write(1, chunk)
    if options.get("spam_bytes", 0):
        print(flush=True)
password = options.get("password", os.environ[password_env])
started = time.monotonic()


def plugin_listing():
    """OpenCode 2's /api/plugin: empty until loaded, then built-ins and configured plugins."""
    if time.monotonic() - started < options.get("plugins_after", 0):
        return []
    listing = [{"id": "opencode.agent", "source": {"type": "builtin"}, "state": {"status": "active"}}]
    if time.monotonic() - started < options.get("bridge_after", 0):
        return listing
    state = options.get("plugin_state", "active")
    if state == "absent":
        return listing
    config = json.loads(Path(os.environ["OPENCODE_CONFIG"]).read_text())
    for uri in config.get("plugin", []):
        directory = urllib.request.url2pathname(uri[len("file://"):])
        if state == "active":
            entry = {"id": options.get("plugin_id", "thalamus"),
                     "source": {"type": "local", "path": directory + "/server.mjs"},
                     "state": {"status": "active"}}
            served = root / "plugin_active_served"
            if not served.exists():
                served.write_text(str(time.monotonic() - started))
        else:
            entry = {"source": {"type": "local", "path": directory},
                     "state": {"status": state, "error": "Plugin must export a default definition"}}
        listing.append(entry)
    return listing
auth = "Basic " + base64.b64encode(("opencode:" + password).encode()).decode()


def message_page(messages, query):
    """Match the host's (created time, id) order so cursor fences and page limits
    select the same rows as the real server, rather than accepting a full list.
    """
    limit = int(query.get("limit", ["0"])[0])
    before = query.get("before", [None])[0]
    if limit < 0 or (before is not None and "limit" not in query):
        raise ValueError("invalid page limit")
    ordered = sorted(messages, key=lambda row: (row["info"]["time"]["created"], row["info"]["id"]))
    if limit == 0:
        return ordered, None
    if before is not None:
        fence = json.loads(base64.urlsafe_b64decode(before + "=" * (-len(before) % 4)))
        ordered = [row for row in ordered if (row["info"]["time"]["created"], row["info"]["id"]) < (fence["time"], fence["id"])]
    if len(ordered) <= limit:
        return ordered, None
    page = ordered[-limit:]
    first = page[0]["info"]
    cursor = base64.urlsafe_b64encode(json.dumps({"id": first["id"], "time": first["time"]["created"]}).encode()).decode().rstrip("=")
    return page, cursor


class Health(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        target = urllib.parse.urlsplit(self.path)
        next_cursor = None
        if v2 and self.path == "/global/health":
            # OpenCode 2 serves its web app here, with no credentials and no JSON.
            body = b"<!doctype html><title>OpenCode</title>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.headers.get("Authorization") != auth:
            self.send_response(401)
            self.end_headers()
            return
        server_version = options.get("server_version", version)
        if v2 and self.path == "/api/info":
            body = {"version": server_version, "pid": os.getpid()}
        elif v2 and self.path == "/api/plugin":
            body = {"location": {"directory": os.getcwd()}, "data": plugin_listing()}
        elif not v2 and self.path == "/global/health":
            body = {"healthy": options.get("healthy", True), "version": server_version}
        elif self.path == "/session/status":
            body = status
        elif self.path == "/session/ses_fake":
            body = {"id": "ses_fake"}
        elif target.path == "/session/ses_fake/message":
            try:
                body, next_cursor = message_page(rows, urllib.parse.parse_qs(target.query))
            except (ValueError, KeyError, TypeError):
                self.send_response(400)
                self.end_headers()
                return
        elif target.path.startswith("/session/ses_fake/message/"):
            mid = urllib.parse.unquote(target.path.split("/")[-1])
            body = next((row for row in rows if row["info"]["id"] == mid), None)
            if body is None:
                self.send_response(404)
                self.end_headers()
                return
        else:
            self.send_response(404)
            self.end_headers()
            return
        body = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if next_cursor is not None:
            self.send_header("X-Next-Cursor", next_cursor)
        self.end_headers()
        self.wfile.write(body)


    def do_POST(self):
        if self.headers.get("Authorization") != auth:
            self.send_response(401)
            self.end_headers()
            return
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        # Every POST, with the OpenCode location it named, for tests of what a host was sent.
        with open(root / "posts.jsonl", "a") as log:
            log.write(json.dumps({"path": self.path, "directory": self.headers.get("x-opencode-directory"), "body": body}) + "\n")
        if self.path == "/session":
            if options.get("bridge"):
                reply = bridge("/bridge/v2/admit", {"plugin_version": "0.1.0", "bridge_protocols": {"bridge": 2, "shim": 3, "window": 4}, "opencode_version": "1.18.35", "capabilities": {"model_send_gate": True, "tool_gate": True, "observe_hooks": ["event", "chat.message", "tool.execute.after"], "native_tools": os.environ.get("THALAMUS_NATIVE_TOOLS") == "true"}})
                assert reply["decision"] == "allow"
            result = {"id": "ses_fake"}
        elif self.path == "/session/ses_fake/abort":
            status.clear()
            result = True
        elif self.path in ("/session/ses_fake/prompt_async", "/session/ses_fake/message"):
            message = body["messageID"]
            parts = [{**part, "messageID": message, "sessionID": "ses_fake"} for part in body["parts"]]
            rows.append({"info": {"id": message, "sessionID": "ses_fake", "role": "user", "time": {"created": int(time.time()*1000)}}, "parts": parts})
            if not body.get("noReply"):
                status["ses_fake"] = {"type": "busy"}
                def finish():
                    now = int(time.time()*1000)
                    rows.append({"info": {"id": "msg_answer_" + message, "sessionID": "ses_fake", "role": "assistant", "parentID": message, "time": {"created": now, "completed": now}, "finish": "stop"}, "parts": []})
                    status.clear()
                threading.Timer(0.1, finish).start()
            self.send_response(204 if self.path.endswith("prompt_async") else 200)
            self.end_headers()
            if not self.path.endswith("prompt_async"):
                self.wfile.write(json.dumps(rows[-1]).encode())
            return
        else:
            self.send_response(404)
            self.end_headers()
            return
        raw = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

server = HTTPServer(("127.0.0.1", port), Health)
if not options.get("omit_port_line"):
    print("opencode server listening on http://127.0.0.1:%d" % server.server_port,
          file=sys.stderr if options.get("port_line_stderr") else sys.stdout, flush=True)
startup_noise()
time.sleep(options.get("delay", 0))
server.serve_forever()
