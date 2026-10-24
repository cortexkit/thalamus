#!/usr/bin/env python3
"""Local-only pinned OpenCode command/history and attached-TUI proof; model is fake."""
import importlib.util
import fcntl
import json
import os
from pathlib import Path
import pty
import secrets
import select
import shutil
import subprocess
import struct
import sys
import threading
import termios
import time
import unittest
import urllib.request
from urllib.parse import urlsplit
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("oc_probe", ROOT / "probes/opencode/probe.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
ProcessGroupManager, ensure_private_port = probe.ProcessGroupManager, probe.ensure_private_port
COMMANDS = ["ctx-status", "ctx-recomp", "ctx-rescore", "ctx-wrapup", "ctx-flush", "ctx-dream", "ctx-embed"]
RPCS = ["sidebar-snapshot", "session-owner", "status-detail", "embed-detail", "compartment-count", "rescore", "recomp", "flush", "wrapup", "embed", "toast-duration", "get-announcement", "mark-announced", "debug.memoryUsage", "debug.heapSnapshot"]


class Module(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, value, status=200):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(value).encode())

    def target(self):
        return dict(session=self.headers.get("X-Thalamus-Session"), scope_epoch=7, project_generation=1, lineage_generation=1)

    def do_GET(self):
        self.server.calls.append((self.path, {"session": self.target()["session"]}))
        if self.headers.get("Authorization") != "Bearer " + self.server.token:
            return self.reply({}, 401)
        if self.path.endswith("binding"):
            if self.target()["session"] not in self.server.admitted:
                return self.reply({"error": dict(source="relay", code="not_admitted", message="Admission pending")}, 400)
            return self.reply(dict(harness="opencode", project_root=str(self.server.work), target=self.target()))
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson")
        self.end_headers()
        self.wfile.write(b'{"kind":"heartbeat"}\n')
        self.wfile.flush()
        while not self.server.stopped.wait(0.05):
            if self.server.publish.is_set() and not self.server.acks:
                event = dict(schema_version="1", event_id="live-event-1", sequence=1,
                             target=self.target(), kind="terminal", title="Magic Context result",
                             text="UI_NATIVE_COMPLETION", level="info", read_model_generation=1,
                             currentness=dict(policy="current_until_withdrawn", notice_id="notice-1"))
                self.wfile.write((json.dumps(dict(kind="event", value=event)) + "\n").encode())
                self.wfile.flush()
                return

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.headers.get("Authorization") != "Bearer " + self.server.token:
            return self.reply({}, 401)
        self.server.calls.append((self.path, body))
        if self.path.endswith("ack"):
            self.server.acks.append(body)
            return self.reply(dict(acknowledged=body["event_id"]))
        if self.path.endswith("/ui/request"):
            req = body["request"]
            op = req["operation"]
            if op == "mc.ui_capabilities":
                value = dict(schema_version="1", ui_capabilities={name: dict(support="supported") for name in
                             ["command/" + n for n in COMMANDS] + ["opencode.rpc/" + n for n in RPCS]}, release=dict(version="fake-1"))
                response = dict(kind="capabilities", value=value)
            elif op.startswith("mc.read_"):
                response = dict(kind="read", value=dict(model=op[8:], read=dict(schema_version="1", provenance=dict(authority="mc", source="live-fake"),
                                generation=1, as_of_ms=1000, state="available", value=dict(count=0, marker="UI_RESULT_ONLY"))))
            else:
                response = dict(kind="admission", value=dict(result="accepted", command_id=req["command_id"], job_id="live-job-1"))
            return self.reply(dict(schema_version="1", request_id=req["request_id"], command_id=req["command_id"], response=response))
        if self.path.endswith("admit"):
            self.server.admitted.add(body["session_id"])
        reply = dict(protocol_version=2, request_id=body["request_id"])
        reply.update(dict(accepted=True) if self.path.endswith("observe") else dict(decision="allow"))
        self.reply(reply)


class NativeUiProof(unittest.TestCase):
    def setUp(self):
        self.guard = ProcessGroupManager("opencode-plugin-mc-ui-live")
        self.addCleanup(self.guard.cleanup)
        self.binary = shutil.which("opencode")
        self.assertEqual(subprocess.check_output([self.binary, "--version"], text=True).strip(), "1.18.35")
        print("OpenCode 1.18.35; Python", sys.version.split()[0], flush=True)
        self.root = self.guard.new_runtime_dir(prefix="thalamus-ui-live-").resolve()
        self.addCleanup(shutil.rmtree, self.root)
        self.work = self.root / "work"
        self.work.mkdir()
        self.token = secrets.token_hex(24)
        self.module = ThreadingHTTPServer(("127.0.0.1", 0), Module)
        self.module.daemon_threads = True
        self.module.token, self.module.work = self.token, self.work
        self.module.admitted, self.module.calls, self.module.acks = set(), [], []
        self.module.stopped, self.module.publish = threading.Event(), threading.Event()
        threading.Thread(target=self.module.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_module)
        probe.Mock.requests = []
        probe.Mock.hold_next = probe.Mock.fail_next = False
        probe.Mock.release.set()
        self.provider = ThreadingHTTPServer(("127.0.0.1", 0), probe.Mock)
        threading.Thread(target=self.provider.serve_forever, daemon=True).start()
        self.addCleanup(lambda: (self.provider.shutdown(), self.provider.server_close()))
        plugin = self.root / "plugin"
        shutil.copytree(ROOT / "opencode-plugin/thalamus", plugin, ignore=shutil.ignore_patterns("test", "__pycache__"))
        self.config = self.root / "opencode.json"
        config = {
            "model": "probe/probe", "permission": "allow", "enabled_providers": ["probe"],
            "plugin": [[(plugin / "index.mjs").as_uri(), {"mcUi": True}]],
            "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Fake provider",
                "options": {"baseURL": f"http://127.0.0.1:{self.provider.server_port}/v1", "apiKey": "fake"},
                "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}},
        }
        self.config.write_text(json.dumps(config))
        self.tui_config = self.root / "tui.json"
        self.tui_config.write_text(json.dumps(dict(plugin=[[(plugin / "mc-ui/tui.mjs").as_uri(), dict(enabled=True, stateRoot=str(self.root / "state/thalamus/mc-ui"))]])))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("OPENCODE_", "THALAMUS_")) and k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        self.password = secrets.token_hex(24)
        self.env.update(HOME=str(self.root / "home"), XDG_CONFIG_HOME=str(self.root / "config"), XDG_DATA_HOME=str(self.root / "data"),
                        XDG_STATE_HOME=str(self.root / "state"), XDG_CACHE_HOME=str(self.root / "cache"), OPENCODE_CONFIG=str(self.config),
                        OPENCODE_TUI_CONFIG=str(self.tui_config), OPENCODE_DISABLE_DEFAULT_PLUGINS="true", OPENCODE_DISABLE_AUTOUPDATE="true",
                        OPENCODE_SERVER_PASSWORD=self.password, THALAMUS_BRIDGE_URL=f"http://127.0.0.1:{self.module.server_port}", THALAMUS_OPENCODE_VERSION="1.18.35")
        fd, writer = os.pipe()
        os.write(writer, self.token.encode())
        os.close(writer)
        self.env["THALAMUS_BRIDGE_TOKEN_FD"] = str(fd)
        self.port = probe.free_port()
        ensure_private_port(self.port)
        self.assertNotEqual(self.port, 9999)
        self.base = f"http://127.0.0.1:{self.port}"
        self.log = (self.root / "host.log").open("w+")
        self.addCleanup(self.log.close)
        try:
            self.host = self.guard.start(
                [self.binary, "serve", "--hostname", "127.0.0.1", "--port", str(self.port),
                 "--dir", str(self.work), "--print-logs"],
                runtime_dir=self.root, cwd=self.work, env=self.env, stdout=self.log, stderr=self.log, pass_fds=(fd,))
        finally:
            os.close(fd)
        self.addCleanup(self.stop_host)
        self.until(lambda: self.call("GET", "/global/health")[0] == 200)
        status, session = self.call("POST", "/session", {"title": "MC UI proof"})
        self.assertEqual(status, 200)
        self.session = session["id"]
        self.until(lambda: self.session in self.module.admitted)

    def until(self, check, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if check():
                    return
            except (OSError, ValueError):
                pass
            time.sleep(0.05)
        self.log.seek(0)
        self.fail("Timed out: " + self.log.read()[-2500:].replace(self.token, "[redacted]").replace(self.password, "[redacted]"))

    def stop_module(self):
        self.module.stopped.set()
        self.module.shutdown()
        self.module.server_close()

    def stop_host(self):
        self.guard.stop(self.host)
        self.log.seek(0)
        evidence = ROOT / ".cortexkit/internal-docs/research/mc-ui-live"
        evidence.mkdir(parents=True, exist_ok=True)
        text = self.log.read().replace(self.token, "[redacted]").replace(self.password, "[redacted]").replace(str(self.root), "[scratch]")
        (evidence / (self._testMethodName + ".log")).write_text(text)
        (evidence / (self._testMethodName + ".json")).write_text(json.dumps(dict(calls=self.module.calls, acks=self.module.acks, provider_requests=probe.Mock.requests), indent=2))
        print("retained fake-only host log:", evidence / (self._testMethodName + ".log"), flush=True)

    def call(self, method, path, body=None):
        return probe.request(self.base, method, path, body, password=self.password)

    def test_headless_commands_and_next_serialized_provider_request(self):
        for command in COMMANDS:
            self.call("POST", f"/session/{self.session}/command", {"command": command, "arguments": ""})
        self.assertEqual(len(probe.Mock.requests), 0, "UI command made an LLM request")
        self.module.publish.set()
        self.until(lambda: len(self.module.acks) == 1)
        self.assertEqual(self.module.acks[0]["outcome"], "shown")
        status, _ = self.call("POST", f"/session/{self.session}/message", {"model": dict(providerID="probe", modelID="probe"), "parts": [dict(type="text", text="GENUINE_NEXT_PROMPT")]})
        self.assertEqual(status, 200)
        self.assertEqual(len(probe.Mock.requests), 1)
        serialized = json.dumps(probe.Mock.requests[0])
        for text in ["UI_RESULT_ONLY", "UI_NATIVE_COMPLETION", "/ctx-status", "/ctx-embed"]:
            self.assertNotIn(text, serialized)
        print("headless: 7 commands, 0 LLM requests; 1 next provider request excludes UI bytes", flush=True)

    def test_attached_tui_renders_native_sidebar_and_result_before_receipt(self):
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 140, 0, 0))
        env = dict(self.env, TERM="xterm-256color", COLORTERM="truecolor")
        env.pop("THALAMUS_BRIDGE_TOKEN_FD", None)
        env.pop("OPENCODE_CONFIG", None)
        tui = self.guard.start(
            [self.binary, "attach", self.base, "--dir", str(self.work), "--session", self.session],
            runtime_dir=self.root, cwd=self.work, env=env, stdin=slave, stdout=slave, stderr=slave)
        os.close(slave)
        captured = bytearray()
        done = threading.Event()

        def read_terminal():
            while not done.is_set():
                if select.select([master], [], [], 0.1)[0]:
                    try:
                        data = os.read(master, 65536)
                        captured.extend(data)
                        # The private PTY has no terminal emulator to answer these probes.
                        if b"\x1b[6n" in data:
                            os.write(master, b"\x1b[1;1R")
                        if b"\x1b[c" in data:
                            os.write(master, b"\x1b[?1;2c")
                    except OSError:
                        return

        threading.Thread(target=read_terminal, daemon=True).start()

        def stop_tui():
            self.guard.stop(tui)
            done.set()
            os.close(master)
            evidence = ROOT / ".cortexkit/internal-docs/research/mc-ui-live"
            evidence.mkdir(parents=True, exist_ok=True)
            (evidence / "attached-tui.txt").write_text(captured.decode("utf8", errors="replace").replace(str(self.root), "[scratch]").replace(self.password, "[redacted]").replace(self.token, "[redacted]"))

        self.addCleanup(stop_tui)
        self.until(lambda: b"ctx-dream" in captured, timeout=30)
        self.assertIsNone(tui.poll(), "native TUI exited")
        def native_attached():
            for path in (self.root / "state/thalamus/mc-ui").glob("*.json"):
                endpoint = json.loads(path.read_text())
                origin = endpoint["origin"]
                ensure_private_port(urlsplit(origin).port)
                req = urllib.request.Request(origin + "/rpc", method="POST",
                    headers={"Authorization": "Bearer " + endpoint["token"], "Content-Type": "application/json"},
                    data=json.dumps(dict(method="session-owner", params=dict(sessionId=self.session))).encode())
                with urllib.request.urlopen(req, timeout=2) as response:
                    if json.load(response)["value"]["native_attached"]:
                        return True
            return False
        self.until(native_attached)
        self.module.publish.set()
        self.until(lambda: b"UI_NATIVE_COMPLETION" in captured)
        self.until(lambda: len(self.module.acks) == 1)
        self.assertEqual(self.module.acks[0]["outcome"], "shown")
        self.assertEqual(len(probe.Mock.requests), 0)
        print("attached TUI: native sidebar and result displayed; shown receipt; 0 LLM requests", flush=True)


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode-plugin-mc-ui-live")
    unittest.main(verbosity=2)
