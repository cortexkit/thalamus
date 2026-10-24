#!/usr/bin/env python3
"""Local-only private-host checks using the fake model provider from probes/opencode/probe.py."""
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import threading
import time
import unittest
from typing import cast
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Import the existing fake provider without leaving bytecode in the probe directory.
sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("opencode_probe", ROOT / "probes" / "opencode" / "probe.py")
if spec is None or spec.loader is None:
    raise RuntimeError("Could not load the probes' fake provider")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
Mock, free_port, request = probe.Mock, probe.free_port, probe.request
ProcessGroupManager, ensure_private_port = probe.ProcessGroupManager, probe.ensure_private_port


class ModuleServer(ThreadingHTTPServer):
    def __init__(self, port, token):
        super().__init__(("127.0.0.1", port), Module)
        self.token = token
        self.requests = []
        self.admitted = set()


class Module(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        server = cast(ModuleServer, self.server)
        server.requests.append({"path": self.path, "body": body})
        valid = self.headers.get("Authorization") == "Bearer " + server.token
        if self.path == "/bridge/v2/admit":
            valid = valid and body["plugin_version"] == "0.1.0" and body["opencode_version"] == "1.18.35"
            valid = valid and body["capabilities"]["model_send_gate"] is True
            if valid:
                server.admitted.add(body["session_id"])
        else:
            valid = valid and body["session_id"] in server.admitted
        reply = {"protocol_version": 2, "request_id": body["request_id"]}
        reply.update({"accepted": valid} if self.path == "/bridge/v2/observe" else {"decision": "allow" if valid else "deny"})
        self.send_response(200 if valid else 401)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(reply).encode())


class LiveBridge(unittest.TestCase):
    def setUp(self):
        self.guard = ProcessGroupManager("opencode-plugin-live-v1")
        self.addCleanup(self.guard.cleanup)
        binary = shutil.which("opencode")
        if binary is None:
            raise RuntimeError("opencode must be installed for this local-only test")
        version = subprocess.check_output([binary, "--version"], text=True).strip()
        self.assertEqual(version, "1.18.35", "Only this measured v1 host is supported by the live test")
        print("OpenCode", version, flush=True)
        self.root = self.guard.new_runtime_dir(prefix="thalamus-bridge-live-")
        self.addCleanup(shutil.rmtree, self.root)
        home, work = self.root / "home", self.root / "work"
        home.mkdir()
        work.mkdir()
        Mock.requests = []
        Mock.hold_next = False
        Mock.fail_next = False
        Mock.release.set()
        self.provider = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
        self.assertNotEqual(self.provider.server_port, 9999)
        threading.Thread(target=self.provider.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server, self.provider)
        self.module_port = free_port()
        self.assertNotEqual(self.module_port, 9999)
        self.token = secrets.token_hex(24)
        if self._testMethodName == "test_admitted_module_sends_model_request":
            self.module = ModuleServer(self.module_port, self.token)
            threading.Thread(target=self.module.serve_forever, daemon=True).start()
            self.addCleanup(self.stop_server, self.module)
        else:
            # Reserve a port without listening so another process cannot answer module requests.
            absent = socket.socket()
            absent.bind(("127.0.0.1", 0))
            self.addCleanup(absent.close)
            self.module_port = absent.getsockname()[1]
            self.assertNotEqual(self.module_port, 9999)
        plugin = self.root / "plugin"
        plugin.mkdir()
        for name in ("index.mjs", "bridge.mjs", "transport.mjs", "native-tools.mjs"):
            shutil.copyfile(Path(__file__).resolve().parents[1] / name, plugin / name)
        config = {
            "$schema": "https://opencode.ai/config.json", "model": "probe/probe",
            "permission": "allow", "enabled_providers": ["probe"],
            "plugin": [(plugin / "index.mjs").as_uri()],
            "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback probe",
                "options": {"baseURL": "http://127.0.0.1:%s/v1" % self.provider.server_port, "apiKey": "fake"},
                "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}},
        }
        config_path = self.root / "opencode.json"
        config_path.write_text(json.dumps(config))
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("OPENCODE_", "THALAMUS_")) and key not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        env.update({
            "HOME": str(home), "XDG_CONFIG_HOME": str(self.root / "config"),
            "XDG_DATA_HOME": str(self.root / "data"), "XDG_STATE_HOME": str(self.root / "state"),
            "XDG_CACHE_HOME": str(self.root / "cache"), "OPENCODE_CONFIG": str(config_path),
            "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true",
            "OPENCODE_SERVER_PASSWORD": secrets.token_hex(24),
            "THALAMUS_BRIDGE_URL": "http://127.0.0.1:%s" % self.module_port,
            "THALAMUS_OPENCODE_VERSION": version,
        })
        # The bridge takes its token only from an inherited pipe, as the module's host passes
        # it; a token in this environment would be readable by the model's shell tool.
        token_fd, writer = os.pipe()
        os.write(writer, self.token.encode())
        os.close(writer)
        env["THALAMUS_BRIDGE_TOKEN_FD"] = str(token_fd)
        self.password = env["OPENCODE_SERVER_PASSWORD"]
        self.host_port = free_port()
        ensure_private_port(self.host_port)
        self.assertNotEqual(self.host_port, 9999)
        self.base = "http://127.0.0.1:%s" % self.host_port
        self.log = (self.root / "host.log").open("w+")
        self.addCleanup(self.log.close)
        try:
            self.process = self.guard.start(
                [binary, "serve", "--hostname", "127.0.0.1", "--port", str(self.host_port),
                 "--dir", str(self.root / "work"), "--print-logs"],
                runtime_dir=self.root, cwd=work, env=env, stdout=self.log, stderr=self.log, pass_fds=(token_fd,))
        finally:
            os.close(token_fd)
        self.addCleanup(self.stop_host)
        deadline = time.monotonic() + 15
        last_health = None
        while time.monotonic() < deadline:
            self.assertIsNone(self.process.poll(), "private OpenCode host exited during startup")
            try:
                status, health = request(self.base, "GET", "/global/health", password=self.password, timeout=1)
                last_health = (status, health)
                if status == 200:
                    self.assertEqual(health["version"], version)
                    break
            except OSError:
                pass
            time.sleep(0.05)
        else:
            self.log.seek(0)
            diagnostics = self.log.read()[-2000:].replace(self.token, "[redacted]").replace(self.password, "[redacted]")
            self.fail("private host did not become healthy: last_health=" + str(last_health) + " " + diagnostics)

    @staticmethod
    def stop_server(server):
        server.shutdown()
        server.server_close()

    def stop_host(self):
        if self.process:
            self.guard.stop(self.process)
        with socket.socket() as sock:
            self.assertNotEqual(sock.connect_ex(("127.0.0.1", self.host_port)), 0, "private host port leaked")
        self.log.seek(0)
        logs = self.log.read()
        self.assertNotIn(self.token, logs, "bridge credential leaked into host logs")

    def call(self, method, path, body=None):
        return request(self.base, method, path, body, password=self.password)

    def prompt(self):
        status, session = self.call("POST", "/session", {"title": "Bridge fence test"})
        self.assertEqual(status, 200)
        self.session_id = session["id"]
        status, result = self.call("POST", "/session/" + self.session_id + "/message", {
            "model": {"providerID": "probe", "modelID": "probe"},
            "parts": [{"type": "text", "text": "HISTORY_BYTES"}],
        })
        history_status, messages = self.call("GET", "/session/" + self.session_id + "/message")
        self.assertEqual(history_status, 200)
        return status, result, messages

    def test_missing_module_refuses_model_request(self):
        status, result, messages = self.prompt()
        self.assertEqual(len(Mock.requests), 0, "unreachable module must fence the outgoing provider call")
        self.assertIn("THALAMUS_MODEL_SEND_REFUSED", json.dumps([result, messages]))
        print("absent module: provider requests=0; refusal visible", flush=True)

    def test_admitted_module_sends_model_request(self):
        status, result, messages = self.prompt()
        self.assertEqual(status, 200)
        self.assertEqual(len(Mock.requests), 1)
        self.assertIn("PROBE_DONE", json.dumps([result, messages]))
        self.assertIn(self.session_id, self.module.admitted)
        gates = [r["body"] for r in self.module.requests if r["path"] == "/bridge/v2/hook"]
        self.assertTrue(any(g["hook"] == "experimental.chat.messages.transform" for g in gates))
        print("admitted module: provider requests=1; admission and gate reached", flush=True)


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode-plugin-live-v1")
    print("Python", sys.version.split()[0], flush=True)
    unittest.main(verbosity=2)
