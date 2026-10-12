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
import urllib.request
import uuid
import threading

rows = []
status = {}

def bridge(path, body):
    request = urllib.request.Request(os.environ["THALAMUS_BRIDGE_URL"] + path,
        data=json.dumps({"protocol_version": 2, "request_id": str(uuid.uuid4()), "session_id": "ses_fake", **body}).encode(),
        headers={"Authorization": "Bearer " + os.environ["THALAMUS_BRIDGE_TOKEN"], "Content-Type": "application/json", "Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=1) as response:
        return json.load(response)


options = json.loads(Path(__file__).with_name("options.json").read_text())
args = sys.argv[1:]
if args == ["--version"]:
    print(options.get("version", "1.18.35"))
    sys.exit(0)
assert args[0] == "serve"
assert args[args.index("--hostname") + 1] == "127.0.0.1"
port = int(args[args.index("--port") + 1])
root = Path(os.environ["HOME"]).parent
(root / "captured.json").write_text(json.dumps(dict(os.environ)))
if options.get("launch_evidence"):
    Path(options["launch_evidence"]).write_text(json.dumps({key: os.environ.get(key) for key in (
        "THALAMUS_BRIDGE_URL", "THALAMUS_BRIDGE_TOKEN", "THALAMUS_NATIVE_TOOLS")}))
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
        if self.path == "/global/health":
            body = {"healthy": options.get("healthy", True), "version": options.get("version", "1.18.35")}
        elif self.path == "/session/status":
            body = status
        elif self.path == "/session/ses_fake":
            body = {"id": "ses_fake"}
        elif self.path == "/session/ses_fake/message":
            body = rows
        elif self.path.startswith("/session/ses_fake/message/"):
            body = next((row for row in rows if row["info"]["id"] == self.path.split("/")[-1]), None)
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
        self.end_headers()
        self.wfile.write(body)


    def do_POST(self):
        if self.headers.get("Authorization") != auth:
            self.send_response(401)
            self.end_headers()
            return
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        if self.path == "/session":
            if options.get("bridge"):
                reply = bridge("/bridge/v2/admit", {"plugin_version": "0.1.0", "opencode_version": "1.18.35", "capabilities": {"model_send_gate": True, "tool_gate": True, "observe_hooks": ["event", "chat.message", "tool.execute.after"], "history_transform": False, "magic_context": False, "native_tools": os.environ.get("THALAMUS_NATIVE_TOOLS") == "true"}})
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
                    rows.append({"info": {"id": "msg_answer_" + message, "sessionID": "ses_fake", "role": "assistant", "parentID": message, "finish": "stop"}, "parts": []})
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

HTTPServer(("127.0.0.1", port), Health).serve_forever()
