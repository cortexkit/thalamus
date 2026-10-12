#!/usr/bin/env python3
"""OpenCode 2 test server: authenticate requests, confirm the bridge's session admission,
ask permission before model sends, and store user/synthetic history rows for landing checks.
"""
import base64
import json
import os
import sys
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

options = json.loads(Path(__file__).with_name("options.json").read_text())
if sys.argv[1:] == ["--version"]:
    print("opencode v2.0.26")
    raise SystemExit(0)
fd = int(os.environ["THALAMUS_BRIDGE_TOKEN_FD"])
token = os.read(fd, 512).decode().strip()
os.close(fd)
config = json.loads(Path(os.environ["OPENCODE_CONFIG"]).read_text())
root = Path(os.environ["HOME"]).parent
rows = []
create = None

def bridge(path, body):
    body = {"protocol_version": 2, "request_id": str(uuid.uuid4()), "session_id": "ses_fake2", **body}
    request = urllib.request.Request(os.environ["THALAMUS_BRIDGE_URL"] + path, data=json.dumps(body).encode(), headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=1) as response:
        return json.load(response)

class Server(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, value, status=200):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authenticate(self):
        expected = "Basic " + base64.b64encode(("opencode:" + os.environ["OPENCODE_PASSWORD"]).encode()).decode()
        if self.headers.get("Authorization") != expected:
            self.reply({"error": "unauthorized"}, 401)
            return False
        if not self.path.startswith(("/api/info", "/api/plugin")):
            with (root / "requests.jsonl").open("a") as log:
                log.write(json.dumps({"method":self.command,"path":self.path,"root":self.headers.get("x-opencode-directory")}) + "\n")
        return True

    def do_GET(self):
        if not self.authenticate():
            return
        path = urlsplit(self.path).path
        if path == "/api/info":
            self.reply({"version": "2.0.26", "pid": os.getpid()})
        elif path == "/api/plugin":
            directory = urllib.request.url2pathname(config["plugin"][0][7:])
            self.reply({"location":{"directory":os.getcwd()},"data":[{"id":"thalamus","source":{"type":"local","path":directory + "/server.mjs"},"state":{"status":"active"}}]})
        elif path == "/api/session/active":
            self.reply({"data":{}})
        elif path.endswith("/inbox"):
            self.reply({"data":[]})
        elif path.endswith("/message"):
            self.reply({"data":list(reversed(rows)),"cursor":{"next":None,"previous":None}})
        elif "/message/" in path:
            row = next((r for r in rows if r["id"] == path.rsplit("/",1)[1]), None)
            self.reply({"data":row} if row else {"_tag":"MessageNotFoundError"}, 200 if row else 404)
        elif path == "/api/session/ses_fake2":
            self.reply({"data":create})
        else:
            self.reply({"error":"not_found"},404)

    def do_POST(self):
        global create
        if not self.authenticate():
            return
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length",0))) or b"{}")
        if self.path == "/api/session":
            create = {"id":"ses_fake2","model":body.get("model"),"location":body.get("location")}
            if options.get("omit_root"):
                create["location"] = {"directory":os.getcwd()}
            (root / "created.json").write_text(json.dumps({"body":body,"providers":config,"header":self.headers.get("x-opencode-directory")}))
            if options.get("bridge",True):
                reply = bridge("/bridge/v2/admit", {"plugin_version":"0.1.0","opencode_version":"2.0.26","capabilities":{"model_send_gate":True,"tool_gate":True,"observe_hooks":["session.prompt","tool.execute.after"],"history_transform":False,"magic_context":False,"native_tools":os.environ.get("THALAMUS_NATIVE_TOOLS") == "true"}})
                assert reply["decision"] == "allow", reply
            self.reply({"data":create})
        elif self.path.endswith(("/prompt","/synthetic")):
            if options.get("gates",True):
                gate = bridge("/bridge/v2/hook", {"hook":"session.context","payload":{"message_ids":[body["id"]],"message_count":2}})
                assert gate["decision"] == "allow", gate
            now = int(time.time()*1000)
            kind = "synthetic" if self.path.endswith("/synthetic") else "user"
            row = {"id":body["id"],"type":kind,"text":body["text"],"time":{"created":now}}
            rows.append(row)
            self.reply({"data":{"id":row["id"],"type":kind,"sessionID":"ses_fake2","time":row["time"],"payload":{"text":body["text"]},"delivery":body["delivery"]}})
        elif self.path.endswith("/interrupt"):
            self.reply({"interrupted":False})
        else:
            self.reply({"error":"not_found"},404)

ThreadingHTTPServer(("127.0.0.1",int(sys.argv[sys.argv.index("--port")+1])),Server).serve_forever()
