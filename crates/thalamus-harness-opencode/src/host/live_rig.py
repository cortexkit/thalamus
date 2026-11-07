#!/usr/bin/env python3
"""Loopback stand-ins for the model provider and the module bridge, for the live host tests.

Never calls a real provider. Prints one JSON line {"model": port, "bridge": port}, then serves
until stdin closes. The first stdin line is the bridge token the module side expects.

The model is OpenAI-compatible and scripted by markers in the conversation:
TOKEN_PROBE asks for one shell call that prints the tool's environment and tries to read the
bridge token descriptor; SLEEP_TOOL asks for one long-running shell call. Anything else, or any
request that already carries a tool result, is answered with PROBE_DONE. argv[1] names the
shell tool (`shell` on OpenCode 2).

The bridge answers the module routes the plugin calls (admit, hook, observe) with allow, and
records for each call whether its bearer token matched. GET on either port returns its record.
"""
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOOL = sys.argv[1]
TOKEN = sys.stdin.readline().strip()
model_requests = []
bridge_calls = []

# The tool tries to read the token pipe through /dev/fd, not `<&N`: dash, /bin/sh on Linux,
# takes only single-digit descriptors in a redirection, and the host's pipe is often above 9.
PROBE = ('env; printf "FD_READ:"; cat "/dev/fd/${THALAMUS_BRIDGE_TOKEN_FD:-9}" 2>&1; printf ":FD_END";'
         ' printf "FD_STAT:"; ls -l "/dev/fd/${THALAMUS_BRIDGE_TOKEN_FD:-9}" 2>&1; printf ":STAT_END"')
SLEEP = "sleep 61.25; printf SLEPT"


def reply(handler, status, value, kind="application/json"):
    body = value if isinstance(value, bytes) else json.dumps(value).encode()
    handler.send_response(status)
    handler.send_header("Content-Type", kind)
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


class Quiet(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")


class Model(Quiet):
    def do_GET(self):
        reply(self, 200, {"requests": model_requests})

    def do_POST(self):
        body = self.body()
        model_requests.append(body)
        messages = body.get("messages", [])
        text = json.dumps(messages)
        message = {"role": "assistant", "content": "PROBE_DONE"}
        finish = "stop"
        if not any(m.get("role") == "tool" for m in messages):
            command = PROBE if "TOKEN_PROBE" in text else SLEEP if "SLEEP_TOOL" in text else None
            if command:
                message = {"role": "assistant", "content": None, "tool_calls": [{
                    "index": 0, "id": "call_live_%d" % len(model_requests), "type": "function",
                    "function": {"name": TOOL, "arguments": json.dumps(
                        {"command": command, "description": "Live host probe"})}}]}
                finish = "tool_calls"
        usage = {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12}
        if not body.get("stream"):
            reply(self, 200, {"id": "chatcmpl-live", "object": "chat.completion", "created": 1,
                              "model": "probe", "usage": usage,
                              "choices": [{"index": 0, "message": message, "finish_reason": finish}]})
            return
        chunk = {"id": "chatcmpl-live", "object": "chat.completion.chunk", "created": 1, "model": "probe",
                 "choices": [{"index": 0, "delta": message, "finish_reason": None}]}
        end = {**chunk, "choices": [{"index": 0, "delta": {}, "finish_reason": finish}], "usage": usage}
        payload = "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n" % (json.dumps(chunk), json.dumps(end))
        try:
            reply(self, 200, payload.encode(), "text/event-stream")
        except (BrokenPipeError, ConnectionResetError):
            pass


class Bridge(Quiet):
    def do_GET(self):
        reply(self, 200, {"calls": bridge_calls})

    def do_POST(self):
        body = self.body()
        authorized = self.headers.get("Authorization") == "Bearer " + TOKEN
        bridge_calls.append({"path": self.path, "authorized": authorized})
        if not authorized:
            reply(self, 401, {})
            return
        answer = {"protocol_version": 2, "request_id": body.get("request_id")}
        if self.path == "/bridge/v2/admit":
            answer.update(decision="allow")
        elif self.path == "/bridge/v2/hook":
            answer.update(decision="allow")
        elif self.path == "/bridge/v2/observe":
            answer.update(accepted=True)
        else:
            reply(self, 404, {})
            return
        reply(self, 200, answer)


servers = [ThreadingHTTPServer(("127.0.0.1", 0), handler) for handler in (Model, Bridge)]
for server in servers:
    threading.Thread(target=server.serve_forever, daemon=True).start()
print(json.dumps({"model": servers[0].server_port, "bridge": servers[1].server_port}), flush=True)
# The test owns this process through its stdin: closing it, or the test dying, ends the rig.
sys.stdin.read()
