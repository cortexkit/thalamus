#!/usr/bin/env python3
"""Local-only checks of the OpenCode 2 bridge entry inside a private OpenCode 2.0.26.

    THALAMUS_OPENCODE2_BIN=/tmp/oc2-2.0.26/darwin-arm64/package/bin/opencode \
        python3 opencode-plugin/thalamus/test/live-v2.py

Fetch the executable with `sh probes/opencode2/install.sh <dir> 2.0.26`. Every test
is skipped when THALAMUS_OPENCODE2_BIN is unset. The private server, its scratch
HOME/XDG/TMPDIR and the scripted loopback model come from probes/opencode2/host.py,
so no model quota is used. The operator's OpenCode on port 9999 is never contacted;
each test checks that its listener line is unchanged.
"""
import json
import os
from pathlib import Path
import secrets
import socket
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "probes" / "opencode2"))
from host import Events, Host, Model, ProcessGroupManager, listener_9999  # noqa: E402

BINARY = os.environ.get("THALAMUS_OPENCODE2_BIN")
PLUGIN = Path(__file__).resolve().parents[1]
TERMINAL = ("session.execution.succeeded", "session.execution.failed", "session.execution.interrupted")
# The module validates the complete capability object at admission and denies unsupported sets.
# This fake enables the model/tool gates and session.prompt/tool.execute.after observations,
# while disabling history transforms, Magic Context and native tools, so the test catches a
# bridge that claims lanes it cannot provide. The OpenCode 2 contract is recorded in
# .cortexkit/internal-docs/investigations/harness-step3-opencode2.md section 6.
CAPABILITIES = {"model_send_gate": True, "tool_gate": True, "observe_hooks": ["session.prompt", "tool.execute.after"],
                "history_transform": False, "magic_context": False, "native_tools": False}


class ModuleServer(ThreadingHTTPServer):
    def __init__(self, token, deny_hooks=()):
        super().__init__(("127.0.0.1", 0), Module)
        self.token = token
        self.deny_hooks = set(deny_hooks)
        self.requests = []
        self.admitted = set()


class Module(BaseHTTPRequestHandler):
    """A fake module: exact admission check, then allow every hook not listed in deny_hooks."""

    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        server = self.server
        server.requests.append({"path": self.path, "body": body})
        valid = self.headers.get("Authorization") == "Bearer " + server.token
        if self.path == "/bridge/v2/admit":
            valid = valid and body.get("plugin_version") == "0.1.0" and body.get("opencode_version") == "2.0.26"
            valid = valid and body.get("capabilities") == CAPABILITIES
            if valid:
                server.admitted.add(body["session_id"])
        else:
            valid = valid and body.get("session_id") in server.admitted
        reply = {"protocol_version": 2, "request_id": body["request_id"]}
        if self.path == "/bridge/v2/observe":
            reply["accepted"] = valid
        else:
            allow = valid and body.get("hook") not in server.deny_hooks
            reply.update({"decision": "allow" if allow else "deny", "magic_context": None})
        payload = json.dumps(reply).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


@unittest.skipUnless(BINARY, "set THALAMUS_OPENCODE2_BIN to a private OpenCode 2.0.26 executable")
class LiveBridgeV2(unittest.TestCase):
    def launch(self, module="listening", deny_hooks=(), extra_env=None, extra_config=None):
        self.operator = listener_9999()
        self.token = secrets.token_hex(24)
        self.module = None
        if module == "listening":
            self.module = ModuleServer(self.token, deny_hooks)
            self.assertNotEqual(self.module.server_port, 9999)
            threading.Thread(target=self.module.serve_forever, daemon=True).start()
            self.addCleanup(self.module.server_close)
            self.addCleanup(self.module.shutdown)
            module_port = self.module.server_port
        else:
            # Hold a bound but non-listening port so nothing else can answer as the module.
            absent = socket.socket()
            absent.bind(("127.0.0.1", 0))
            self.addCleanup(absent.close)
            module_port = absent.getsockname()[1]
        self.assertNotEqual(module_port, 9999)
        Model.requests.clear()
        self.host = Host(BINARY, plugin=str(PLUGIN), extra_config={"compaction": {"auto": False}, **(extra_config or {})},
                         script_name="opencode-plugin-live-v2")
        base_env = self.host.env

        def env():
            value = base_env()
            # The plugin reads its token from an inherited pipe and refuses one in the
            # environment, where the model's shell tool could read it.
            token_fd, writer = os.pipe()
            os.write(writer, self.token.encode())
            os.close(writer)
            self.host.pass_fds = (token_fd,)
            value.update({"THALAMUS_BRIDGE_URL": "http://127.0.0.1:%d" % module_port,
                          "THALAMUS_BRIDGE_TOKEN_FD": str(token_fd), "THALAMUS_OPENCODE_VERSION": "2.0.26"})
            value.update(extra_env or {})
            return value
        self.host.env = env
        self.addCleanup(self.finish)
        info = self.host.start()
        self.assertEqual((info.get("data") or info).get("version"), "2.0.26")
        # Every turn below starts only once the bridge is loaded and active.
        self.assertEqual(self.plugin_state(), {"status": "active"})
        self.events = Events(self.host)

    def finish(self):
        stopped = self.host.stop()
        log = self.host.log_path.read_text() if self.host.log_path.exists() else ""
        removed = self.host.cleanup()
        self.assertTrue(stopped.get("port_closed", True), "private host port left open")
        self.assertEqual(stopped.get("group_left", []), [], "private host left processes behind")
        self.assertNotIn(self.token, log, "bridge credential leaked into the host log")
        self.assertTrue(removed, "scratch root not removed")
        self.assertEqual(listener_9999(), self.operator, "operator listener on 9999 changed")

    def plugin_state(self, timeout=10):
        # 2.0.26 answers /api/info before it has loaded configured plugins: the bridge
        # is absent from /api/plugin for a moment after readiness, so poll for it.
        deadline = time.monotonic() + timeout
        while True:
            status, _, value = self.host.request("GET", "/api/plugin")
            self.assertEqual(status, 200)
            ours = [p for p in value["data"] if p.get("id") == "thalamus"]
            if ours or time.monotonic() > deadline:
                break
            time.sleep(0.05)
        self.assertEqual(len(ours), 1, "bridge missing from /api/plugin")
        self.assertTrue(ours[0]["source"]["path"].endswith("/plugin/server.mjs"), ours[0])
        return ours[0]["state"]

    def turn(self, text):
        status, _, value = self.host.request("POST", "/api/session", {"title": "Bridge v2 live"})
        self.assertEqual(status, 200, value)
        sid = value["data"]["id"]
        start = len(self.events.rows)
        status, _, value = self.host.request("POST", "/api/session/%s/prompt" % sid, {"text": text})
        self.assertEqual(status, 200, value)
        row = self.events.wait(lambda d: d.get("type") in TERMINAL and sid in json.dumps(d), 20, start)
        self.assertIsNotNone(row, "no terminal event for the turn")
        time.sleep(0.3)
        return sid, row["data"]

    def hooks(self, path):
        return [r["body"] for r in self.module.requests if r["path"] == path]

    def test_admitted_bridge_is_active_and_its_turn_reaches_the_model(self):
        self.launch()
        sid, end = self.turn("PLAIN_TURN")
        self.assertEqual(end["type"], "session.execution.succeeded", end)
        self.assertEqual(len(Model.requests), 1)
        self.assertIn(sid, self.module.admitted)
        self.assertEqual([h["hook"] for h in self.hooks("/bridge/v2/hook")], ["session.context"])
        self.assertIn("session.prompt", [o["hook"] for o in self.hooks("/bridge/v2/observe")])
        print("admitted: plugin active, model requests=1, admission and context gate reached", flush=True)

    def test_unreachable_module_refuses_the_step_with_zero_model_calls(self):
        self.launch(module="absent")
        _, end = self.turn("PLAIN_TURN")
        self.assertEqual(end["type"], "session.execution.failed", end)
        self.assertEqual(end["data"]["error"]["message"], "THALAMUS_MODEL_SEND_REFUSED")
        self.assertEqual(len(Model.requests), 0, "the context fence let a model request through")
        print("absent module: execution failed THALAMUS_MODEL_SEND_REFUSED, model requests=0", flush=True)

    def test_denied_tool_call_never_runs(self):
        self.launch(deny_hooks=("tool.execute.before",))
        _, end = self.turn("TOOL_TURN")
        self.assertEqual(end["type"], "session.execution.succeeded", end)
        self.assertEqual(len(Model.requests), 2)
        results = [m for m in Model.requests[1]["body"]["messages"] if m.get("role") == "tool"]
        self.assertEqual(len(results), 1)
        self.assertIn("THALAMUS_TOOL_REFUSED", json.dumps(results))
        # The scripted call is `printf PROBE_TOOL`; its output would be the tool result.
        self.assertNotIn("PROBE_TOOL", json.dumps(results), "the denied command ran")
        gates = [h for h in self.hooks("/bridge/v2/hook") if h["hook"] == "tool.execute.before"]
        self.assertEqual(len(gates), 1)
        self.assertEqual(gates[0]["payload"]["tool"], "shell")
        self.assertNotIn("tool.execute.after", [o["hook"] for o in self.hooks("/bridge/v2/observe")])
        print("tool gate: shell call denied, tool result THALAMUS_TOOL_REFUSED, command not run", flush=True)

    def test_manual_compaction_is_refused_while_magic_context_owns_history(self):
        self.launch(extra_env={"THALAMUS_MAGIC_CONTEXT_HOST_RUNNER": "/nonexistent/magic-context/host-runner.js"})
        sid, end = self.turn("PLAIN_TURN")
        self.assertEqual(end["type"], "session.execution.succeeded", end)
        self.assertEqual(len(Model.requests), 1)
        start = len(self.events.rows)
        status, _, value = self.host.request("POST", "/api/session/%s/compact" % sid, {})
        row = self.events.wait(lambda d: d.get("type") in TERMINAL and sid in json.dumps(d), 20, start)
        time.sleep(0.3)
        kinds = [r["data"].get("type") for r in self.events.of(sid, start)]
        print("compact reply", status, json.dumps(value)[:300], flush=True)
        print("compact events", kinds, flush=True)
        self.assertEqual(len(Model.requests), 1, "the host summarised behind Magic Context")
        self.assertNotIn("session.compaction.ended", kinds)
        failed = [r["data"] for r in self.events.of(sid, start) if r["data"].get("type") == "session.compaction.failed"]
        self.assertEqual(len(failed), 1, kinds)
        self.assertIn("THALAMUS_MODEL_SEND_REFUSED", json.dumps(failed), "compaction failed for another reason")
        self.assertIsNotNone(row, "no terminal event for the compaction")
        print("compaction: refused with model requests unchanged at 1", flush=True)


if __name__ == "__main__":
    reaper = ProcessGroupManager("opencode-plugin-live-v2")
    reaper.cleanup()
    print("Python", sys.version.split()[0], flush=True)
    unittest.main(verbosity=2)
