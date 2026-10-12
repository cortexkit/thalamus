#!/usr/bin/env python3
"""Local real OpenCode/Magic Context proof with probes/opencode/probe.py's HTTP Mock; no paid model calls."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from typing import Type, cast
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("mc_probe", ROOT / "probes/opencode/probe.py")
if spec is None or spec.loader is None:
    raise RuntimeError("Could not load the quota-free OpenCode probe")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
Mock = probe.Mock


class PressureMock(Mock):
    pressure = False

    def do_POST(self):
        original = self.wfile
        if self.pressure:
            class UsageWriter:
                def write(_self, data):
                    return original.write(data.replace(b'"prompt_tokens": 1', b'"prompt_tokens": 320000').replace(b'"total_tokens": 2', b'"total_tokens": 320001'))
            self.wfile = UsageWriter()
        try:
            super().do_POST()
        finally:
            self.wfile = original


def required(name):
    path = Path(os.environ[name]).resolve(strict=True)
    if not path.is_absolute():
        raise RuntimeError(name + " must be absolute")
    return path


def until(check, label, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.05)
    raise AssertionError("Timed out: " + label)


def stop(process):
    if process and process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=5)


class Bridge(ThreadingHTTPServer):
    def __init__(self, token, binding):
        super().__init__(("127.0.0.1", 0), BridgeHandler)
        assert self.server_port != 9999
        self.token, self.binding = token, binding
        self.session = None
        self.admitted = False
        self.failure = None
        self.requests = []


class BridgeHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        server = cast(Bridge, self.server)
        server.requests.append((self.path, body))
        valid = self.headers.get("Authorization") == "Bearer " + server.token
        valid = valid and body.get("protocol_version") == 2
        session = body.get("session_id")
        valid = valid and (server.session is None or server.session == session)
        reply = {"protocol_version": 2, "request_id": body.get("request_id")}
        if valid and self.path == "/bridge/v2/admit":
            server.session, server.admitted = session, False
            reply.update(decision="prepare", magic_context={**server.binding, "session": session})
        elif valid and self.path == "/bridge/v2/magic-context/ready":
            server.admitted = body.get("ready") is True
            server.failure = body.get("last_failure")
            reply["decision"] = "allow" if server.admitted else "deny"
        elif valid and server.admitted and self.path == "/bridge/v2/observe":
            status = body.get("payload", {}).get("magic_context")
            if status:
                server.failure = status.get("last_failure")
            reply["accepted"] = True
        else:
            reply["decision"] = "allow" if valid and server.admitted else "deny"
        self.send_response(200 if valid else 401)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(reply).encode())


class Flow:
    def __init__(self, root):
        self.root = root.resolve()
        self.host_runner = required("THALAMUS_MC_HOST_RUNNER")
        self.mc_binary = required("THALAMUS_MC_BIN")
        self.fixture = required("THALAMUS_MC_CONTEXT_FIXTURE")
        self.subc_binary = required("THALAMUS_SUBC_BIN")
        self.opencode = required("THALAMUS_OPENCODE_BIN")
        self.bun = shutil.which("bun")
        assert self.bun, "Bun is required"
        self.processes, self.logs, self.servers = [], [], []
        self.project = self.root / "project"
        self.project.mkdir()
        subprocess.run(["git", "init", "--quiet", str(self.project)], check=True)
        self.data = self.root / "mc-data"
        self.store = self.data / "cortexkit/magic-context"
        self.store.mkdir(parents=True)
        shutil.copyfile(self.fixture, self.store / "context.db")
        self.connection = self.data / "cortexkit/run/subc-connection.json"
        self.config = self.root / "mc-config/cortexkit/magic-context.jsonc"
        self.config.parent.mkdir(parents=True)
        self.config.write_text(json.dumps({
            "compaction": {"enabled": True}, "memory": {"enabled": True, "injection_budget_tokens": 4000, "user_profile_budget_tokens": 1000},
            "historian": {"disable": True, "host_runner": {"enabled": False}}, "dreamer": {"disable": True},
        }))
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(("OPENCODE_", "SUBC_", "MAGIC_CONTEXT_", "THALAMUS_"))
                    and key not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        self.env.update(HOME=str(self.root / "home"), XDG_DATA_HOME=str(self.data),
                        XDG_CONFIG_HOME=str(self.root / "daemon-config"), XDG_CACHE_HOME=str(self.root / "cache"),
                        XDG_STATE_HOME=str(self.root / "state"), XDG_RUNTIME_DIR=str(self.data / "cortexkit/run"),
                        SUBC_PORT="0", NO_COLOR="1")
        config = self.root / "daemon-config/cortexkit/subc.jsonc"
        config.parent.mkdir(parents=True)
        config.write_text(json.dumps({"version": 1, "modules": {}}))
        self.marker = "mcsharedprojectmemory" + secrets.token_hex(8)
        self.seed_memory(self.marker)
        self.order = {"seeded_before_mc_start": True, "seeded_before_opencode_start_and_adapter_construction": True, "seeded_before_first_run": True}
        self.daemon = self.spawn(self.subc_binary, [], "daemon", self.env)
        until(lambda: self.connection.exists() and self.daemon.poll() is None, "private daemon connection")
        self.start_mc()
        Mock.requests, Mock.hold_next, Mock.fail_next = [], False, False
        Mock.release.set()
        self.provider = ThreadingHTTPServer(("127.0.0.1", 0), cast(Type[BaseHTTPRequestHandler], PressureMock))
        self.start_server(self.provider)
        self.binding = {"enabled": True, "harness": "opencode", "project_root": str(self.project),
                        "host_runner": str(self.host_runner), "storage_dir": str(self.store),
                        "config_path": str(self.config), "subc": {"connection_file": str(self.connection)},
                        "serializer_profile": "opencode-aisdk", "observation": "answer"}
        self.token = secrets.token_hex(24)
        self.bridge = Bridge(self.token, self.binding)
        self.start_server(self.bridge)
        self.start_host()
        status, session = self.call("POST", "/session", {"title": "MC local proof"})
        assert status == 200
        self.session = session["id"]

    def spawn(self, binary, args, name, env, pass_fds=()):
        log = (self.root / (name + ".log")).open("w+")
        self.logs.append(log)
        process = subprocess.Popen([str(binary), *args], cwd=self.project, env=env,
                                   stdout=log, stderr=log, start_new_session=True, pass_fds=pass_fds)
        self.processes.append(process)
        return process

    def start_server(self, server):
        assert server.server_port != 9999
        self.servers.append(server)
        threading.Thread(target=server.serve_forever, daemon=True).start()

    def peer(self, action, *args):
        bun = self.bun
        if bun is None:
            raise RuntimeError("Bun is required for the local MC fixture")
        result = subprocess.run([bun, str(Path(__file__).with_name("mc-peer.mjs")),
                                 str(self.host_runner), str(self.connection), action, *map(str, args)],
                                env=self.env, capture_output=True, text=True, timeout=15)
        if result.returncode:
            raise RuntimeError(result.stderr[-2000:])
        return json.loads(result.stdout)

    def registered(self):
        if self.mc.poll() is not None:
            raise RuntimeError("ck-mc exited during registration")
        try:
            return self.peer("catalog")["registered"] >= 1
        except RuntimeError as error:
            self.peer_error = str(error)
            return False

    def start_mc(self):
        env = {**self.env, "SUBC_MODULE_ID": "magic-context", "SUBC_LAUNCH_NONCE": "",
               "XDG_CONFIG_HOME": str(self.config.parent.parent),
               "MAGIC_CONTEXT_CONFIG_PATH": str(self.config), "MAGIC_CONTEXT_STORAGE_DIR": str(self.store)}
        self.mc = self.spawn(self.mc_binary, ["--subc", str(self.connection)], "mc", env)
        try:
            until(self.registered, "MC registration", 30)
        except AssertionError as error:
            raise AssertionError(str(error) + ": " + getattr(self, "peer_error", "no catalog error")) from error

    def start_host(self):
        version = subprocess.check_output([str(self.opencode), "--version"], env=self.env, text=True).strip()
        assert version == "1.18.35", version
        print("OpenCode", version, flush=True)
        plugin = self.root / "plugin"
        plugin.mkdir(exist_ok=True)
        for name in ("index.mjs", "bridge.mjs", "transport.mjs", "magic-context.mjs", "native-tools.mjs"):
            shutil.copyfile(Path(__file__).resolve().parents[1] / name, plugin / name)
        config = self.root / "opencode.json"
        config.write_text(json.dumps({"model": "probe/probe", "enabled_providers": ["probe"], "permission": "allow",
            "plugin": [(plugin / "index.mjs").as_uri()], "provider": {"probe": {"npm": "@ai-sdk/openai-compatible",
            "options": {"baseURL": "http://127.0.0.1:%s/v1" % self.provider.server_port, "apiKey": "fake"},
            "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}}}))
        self.password = secrets.token_hex(24)
        env = {**self.env, "XDG_DATA_HOME": str(self.root / "opencode-data"),
               "XDG_CONFIG_HOME": str(self.root / "opencode-config"), "OPENCODE_CONFIG": str(config),
               "OPENCODE_SERVER_PASSWORD": self.password, "OPENCODE_DISABLE_AUTOUPDATE": "true",
               "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true",
               "THALAMUS_BRIDGE_URL": "http://127.0.0.1:%s" % self.bridge.server_port,
               "THALAMUS_OPENCODE_VERSION": version, "MAGIC_CONTEXT_STORAGE_DIR": str(self.store),
               "MAGIC_CONTEXT_CONFIG_PATH": str(self.config)}
        self.port = probe.free_port()
        assert self.port != 9999
        self.base = "http://127.0.0.1:%s" % self.port
        # The bridge takes its token only from an inherited pipe, as the module's host passes
        # it; a token in this environment would be readable by the model's shell tool.
        token_fd, writer = os.pipe()
        os.write(writer, self.token.encode())
        os.close(writer)
        env["THALAMUS_BRIDGE_TOKEN_FD"] = str(token_fd)
        try:
            self.host = self.spawn(self.opencode, ["serve", "--hostname", "127.0.0.1", "--port", str(self.port), "--print-logs"],
                                   "host", env, pass_fds=(token_fd,))
        finally:
            os.close(token_fd)
        until(self.healthy, "private OpenCode health", 20)

    def healthy(self):
        if self.host.poll() is not None:
            raise RuntimeError("OpenCode exited during startup")
        try:
            return probe.request(self.base, "GET", "/global/health", password=self.password, timeout=1)[0] == 200
        except OSError:
            return False

    def call(self, method, path, body=None):
        return probe.request(self.base, method, path, body, password=self.password)

    def prompt(self, text):
        before = len(Mock.requests)
        status, result = self.call("POST", "/session/" + self.session + "/message", {
            "model": {"providerID": "probe", "modelID": "probe"}, "parts": [{"type": "text", "text": text}]})
        return status, result, Mock.requests[before:]

    def close(self):
        for process in reversed(self.processes):
            stop(process)
        for server in reversed(self.servers):
            server.shutdown()
            server.server_close()
        for log in self.logs:
            log.close()

    def seed_memory(self, marker):
        # Magic Context's built resolveProjectIdentity/computeNormalizedHash helpers
        # own fixture key encoding; production uses only its public constructor.
        fixture = self.peer("seed", self.project, marker)
        self.seed_fixture = fixture
        now = int(time.time() * 1000)
        with sqlite3.connect(self.store / "context.db") as db:
            db.execute("INSERT INTO memories (project_path,category,content,normalized_hash,scope,status,first_seen_at,created_at,updated_at,last_seen_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                       (fixture["projectIdentity"], "ARCHITECTURE", marker, fixture["normalizedHash"], "project", "active", now, now, now, now))
            rows = db.execute("SELECT content FROM memories WHERE project_path=? AND content=?", (fixture["projectIdentity"], marker)).fetchall()
        assert rows == [(marker,)], "MC's memory tool did not commit the project marker"

    def frozen(self):
        with sqlite3.connect(self.store / "context.db") as db:
            return dict(db.execute("SELECT message_id, hook_json FROM host_runner_entries WHERE session_id=? AND harness='opencode'", (self.session,)).fetchall())

    def prove(self):
        marker = self.marker
        status, result, first = self.prompt("MC_BOOTSTRAP_CONTROL")
        if len(first) != 1:
            with sqlite3.connect(self.store / "context.db") as db:
                states = db.execute("SELECT plan_json,setup_json,bootstrap_refused_json,pipeline_exit_json FROM host_runner_state WHERE session_id=?", (self.session,)).fetchall()
            print("MC bootstrap durable diagnostics:", states, flush=True)
            for log in self.store.rglob("*"):
                if log.is_file() and self.session in log.name and log.suffix in (".log", ".jsonl", ".txt"):
                    print("MC session diagnostics:", log.read_text(errors="replace")[-3000:], flush=True)
        assert len(first) == 1, "MC_BOOTSTRAP_REACHED_NO_PROVIDER: status=%s failure=%s result=%s" % (status, self.bridge.failure, str(result)[:400])
        if marker not in json.dumps(first[0]["body"]):
            with sqlite3.connect(self.store / "context.db") as db:
                print("MC published setup:", db.execute("SELECT setup_json FROM host_runner_state WHERE session_id=?", (self.session,)).fetchall(), flush=True)
                print("MC project bindings:", db.execute("SELECT * FROM session_projects WHERE session_id=?", (self.session,)).fetchall(), flush=True)
            for path in self.root.rglob("*.db"):
                try:
                    with sqlite3.connect("file:" + str(path) + "?mode=ro", uri=True) as db:
                        if db.execute("SELECT 1 FROM sqlite_master WHERE name='memories'").fetchone():
                            print("MC store visibility:", path.relative_to(self.root), db.execute("SELECT project_path, count(*) FROM memories GROUP BY project_path").fetchall(), flush=True)
                except sqlite3.Error:
                    pass
        print("MC bootstrap: provider requests=1", flush=True)
        _, _, second = self.prompt("MC_FROZEN_OUTCOME_CONTROL")
        assert len(second) == 1, "second MC step did not reach the provider"
        memory_present = marker in json.dumps(first[0]["body"]) and marker in json.dumps(second[0]["body"])
        self.save_reproduction(marker, first[0]["body"], second[0]["body"])
        print("MC shared project memory: " + ("reached the request" if memory_present else "FAILED; remaining controls continue"), flush=True)
        frozen = self.frozen()
        assert any(json.loads(value).get("outcomes") for value in frozen.values()), "no per-subject outcome was committed"
        prefix = second[0]["body"]["messages"]
        _, _, third = self.prompt("MC_REPLAY_CONTROL")
        assert len(third) == 1
        assert third[0]["body"]["messages"][:len(prefix)] == prefix, "MC's frozen provider prefix changed across steps"
        assert all(self.frozen().get(key) == value for key, value in frozen.items()), "frozen outcomes changed across steps"
        print("MC frozen outcomes: identical across steps", flush=True)
        os.killpg(self.mc.pid, signal.SIGKILL)
        self.mc.wait(timeout=5)
        _, result, outage = self.prompt("MC_OUTAGE_CONTROL")
        if outage:
            assert len(outage) == 1
            assert outage[0]["body"]["messages"][:len(prefix)] == prefix, "MC outage sent unmanaged history"
            print("MC stopped: admissible frozen view reached provider", flush=True)
        else:
            assert "THALAMUS_MODEL_SEND_REFUSED" in json.dumps(result), "MC outage did not produce a visible refusal"
            print("MC stopped: refused send; provider requests=0", flush=True)
        self.start_mc()
        self.call("POST", "/global/dispose")
        _, _, restarted = self.prompt("MC_RESTART_CONTROL")
        assert len(restarted) == 1, "MC/plugin restart failed to send a managed step"
        assert restarted[0]["body"]["messages"][:len(prefix)] == prefix, "frozen provider prefix changed after MC/plugin restart"
        assert all(self.frozen().get(key) == value for key, value in frozen.items()), "outcomes changed after restart"
        print("MC/module and plugin restarted: frozen outcomes and request prefix unchanged", flush=True)
        self.compaction_declined()
        self.schema_refusal()
        assert memory_present, "shared project memory did not reach both bootstrap and ordinary requests"

    def compaction_declined(self):
        PressureMock.pressure = True
        try:
            _, _, requests = self.prompt("MC_HOST_PRESSURE_CONTROL")
        finally:
            PressureMock.pressure = False
        _, history = self.call("GET", "/session/" + self.session + "/message")
        automatic = [part for row in history for part in row.get("parts", []) if part.get("type") == "compaction" and part.get("auto") is True]
        assert automatic, "pressure control never triggered native automatic compaction"
        assert len(requests) == 1, "native OpenCode auto-compaction reached the provider after the primary response"
        assert "THALAMUS_MODEL_SEND_REFUSED" in json.dumps(history), "native auto-compaction refusal was not visible"
        status, occupancy = self.call("GET", "/session/status")
        assert status == 200 and occupancy.get(self.session, {}).get("type", "idle") == "idle", "declined auto-compaction wedged the host loop"
        print("OpenCode native auto-compaction: declined; summary provider requests=0", flush=True)

    def save_reproduction(self, marker, first, second):
        destination = ROOT / "probes/captures_mc_repro"
        destination.mkdir(exist_ok=True)
        with sqlite3.connect(self.store / "context.db") as db:
            bindings = db.execute("SELECT * FROM session_projects WHERE session_id=?", (self.session,)).fetchall()
            seeded = db.execute("SELECT project_path,category,content,normalized_hash,status FROM memories WHERE content=?", (marker,)).fetchall()
        open_files = {}
        for name, process in (("ck-mc", self.mc), ("opencode", self.host)):
            inventory = subprocess.run(["lsof", "-nP", "-p", str(process.pid), "-Fn"], capture_output=True, text=True, timeout=10)
            assert inventory.returncode == 0, "lsof failed for " + name
            (destination / ("lsof-" + name + ".txt")).write_text(inventory.stdout)
            paths = [line[1:] for line in inventory.stdout.splitlines() if line.startswith("n") and line.endswith("/context.db")]
            assert str(self.store / "context.db") in paths, name + " does not hold the shared context.db"
            open_files[name] = paths
        (destination / "fixture.json").write_text(json.dumps({"session_id": self.session, "host_project_root": str(self.project), "seed": self.seed_fixture, "memory_rows": seeded, "session_projects": bindings, "order": self.order, "same_store_open_files": open_files, "module_xdg_config_home": str(self.config.parent.parent), "facade_config_path": str(self.config)}, indent=2))
        (destination / "magic-context.jsonc").write_text(self.config.read_text())
        (destination / "provider-bootstrap.json").write_text(json.dumps(first, indent=2))
        (destination / "provider-ordinary.json").write_text(json.dumps(second, indent=2))
        variables = {"THALAMUS_MC_HOST_RUNNER": self.host_runner, "THALAMUS_MC_BIN": self.mc_binary, "THALAMUS_MC_CONTEXT_FIXTURE": self.fixture, "THALAMUS_SUBC_BIN": self.subc_binary, "THALAMUS_OPENCODE_BIN": self.opencode}
        (destination / "reproduce.txt").write_text(" ".join(name + "=" + str(value) for name, value in variables.items()) + " python3 opencode-plugin/thalamus/test/magic-context-live.py\n")
        print("MC reproduction artifacts:", destination, flush=True)

    def schema_refusal(self):
        bad = self.root / "version-95"
        bad.mkdir()
        with sqlite3.connect(self.store / "context.db") as source, sqlite3.connect(bad / "context.db") as copy:
            source.backup(copy)
            copy.execute("DELETE FROM schema_migrations WHERE version > 95 AND version <= 100")
            copy.commit()
        before = hashlib.sha256((bad / "context.db").read_bytes()).hexdigest()
        self.bridge.binding["storage_dir"] = str(bad)
        self.call("POST", "/global/dispose")
        _, _, sent = self.prompt("MC_SCHEMA_REFUSAL_CONTROL")
        assert not sent, "a mismatched MC store authorized a provider request"
        assert self.bridge.failure == "store_version_mismatch", "schema refusal was not distinguished from other failures"
        assert not self.bridge.admitted, "mismatched store kept the lane admitted"
        assert hashlib.sha256((bad / "context.db").read_bytes()).hexdigest() == before, "refused store was migrated or modified"
        print("MC store version mismatch: ready=false; code=store_version_mismatch; copy unchanged", flush=True)


def main():
    print("Python", sys.version.split()[0], flush=True)
    flow = Flow.__new__(Flow)
    with tempfile.TemporaryDirectory(prefix=".mc-e2e-", dir=ROOT / "probes") as root:
        try:
            flow.__init__(Path(root))
            flow.prove()
            print("1 real Magic Context end-to-end flow passed", flush=True)
        except Exception:
            destination = ROOT / "probes/captures_mc_repro"
            destination.mkdir(exist_ok=True)
            for name in ("mc", "host", "daemon"):
                path = Path(root) / (name + ".log")
                if path.exists():
                    text = path.read_text(errors="replace")
                    for secret in (getattr(flow, "token", ""), getattr(flow, "password", "")):
                        if secret:
                            text = text.replace(secret, "[redacted test credential]")
                    (destination / (name + ".log")).write_text(text)
                    print(name + " failure log:\n" + text[-3000:], file=sys.stderr)
            raise
        finally:
            if hasattr(flow, "processes"):
                flow.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
