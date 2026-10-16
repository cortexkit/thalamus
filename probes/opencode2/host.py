"""Shared plumbing for the OpenCode 2 probes: a private server, a scripted model and SSE.

Every launch gets a fresh scratch root holding HOME, all four XDG roots, TMPDIR, the
working directory and the config file. OpenCode 2 roots its temporary directory at
`os.tmpdir()/opencode` (util/src/global-roots.ts), so without a private TMPDIR two
OpenCode 2 servers on one machine share `/tmp/opencode`. Nothing here reads the
operator's OpenCode config or data. The operator's own OpenCode server listens on
port 9999; probes never connect to it and only list its listener with `lsof`, so a run
can prove it left that server alone.
"""
import base64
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
import urllib.error
import urllib.request
from urllib.parse import urlsplit
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "opencode"))
from process_guard import (ProcessGroupManager, command_points_into_runtime, ensure_private_port,
                            process_identity)  # type: ignore[reportMissingImports]  # noqa: E402
USERNAME = "opencode"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def listener_9999():
    result = subprocess.run(["lsof", "-nP", "-iTCP:9999", "-sTCP:LISTEN"], capture_output=True, text=True)
    return result.stdout.strip()


def emit(label, *values):
    print(label, *[v if isinstance(v, str) else json.dumps(v, default=str) for v in values], flush=True)


class Model(BaseHTTPRequestHandler):
    """OpenAI-compatible streaming chat model driven by markers in the conversation.

    TOOL_TURN asks for one `shell` call (OpenCode 2's built-in name) until a tool result
    exists; GATE_DENY makes that call the gated command; ECHO_TURN calls the plugin tool
    `probe_echo`; HOLD parks the first matching request until `release` is set;
    FAIL_TURN returns a non-retryable HTTP 400. Otherwise it answers PROBE_DONE.
    """
    requests = []
    release = threading.Event()
    arrived = threading.Event()
    hold_marker = "HOLD"
    prompt_tokens = 10

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
        Model.requests.append({"path": self.path, "time": time.monotonic(), "body": body})
        messages = body.get("messages", [])
        text = json.dumps(messages)
        has_tool_result = any(m.get("role") == "tool" for m in messages)
        if "FAIL_TURN" in text:
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"PROBE_FAILURE","type":"invalid_request_error"}}')
            return
        if Model.hold_marker in text and not has_tool_result and not Model.arrived.is_set():
            Model.arrived.set()
            Model.release.wait(timeout=20)
        message = {"role": "assistant", "content": "PROBE_DONE"}
        finish = "stop"
        if "TOOL_TURN" in text and not has_tool_result:
            command = "printf PROBE_GATE" if "GATE_DENY" in text else "printf PROBE_TOOL"
            if "SLEEP_TOOL" in text:
                runtime_dir = getattr(self.server, "runtime_dir", None)
                executable = str(Path(runtime_dir) / "sleep") if runtime_dir else "sleep"
                command = executable + " 31.5; printf PROBE_SLEPT" if runtime_dir else "sleep 31.5; printf PROBE_SLEPT"
            name, arguments = "shell", {"command": command, "description": "Print a probe marker"}
            if "ECHO_TURN" in text:
                name, arguments = "probe_echo", {"text": "ECHO_BYTES"}
            message = {"role": "assistant", "content": None, "tool_calls": [{
                "index": 0, "id": "call_probe_%d" % len(Model.requests), "type": "function",
                "function": {"name": name, "arguments": json.dumps(arguments)}}]}
            finish = "tool_calls"
        usage = {"prompt_tokens": Model.prompt_tokens, "completion_tokens": 2,
                 "total_tokens": Model.prompt_tokens + 2}
        try:
            if body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                chunk = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1, "model": "probe",
                         "choices": [{"index": 0, "delta": message, "finish_reason": None}]}
                end = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1, "model": "probe",
                       "choices": [{"index": 0, "delta": {}, "finish_reason": finish}], "usage": usage}
                payload = "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n" % (json.dumps(chunk), json.dumps(end))
            else:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                payload = json.dumps({"id": "chatcmpl-probe", "object": "chat.completion", "created": 1,
                                      "model": "probe", "choices": [{"index": 0, "message": message,
                                                                     "finish_reason": finish}], "usage": usage})
            self.wfile.write(payload.encode())
        except (BrokenPipeError, ConnectionResetError):
            pass


class Events:
    """Collects one SSE subscription with local arrival times."""

    def __init__(self, host, path="/api/event"):
        self.rows = []
        self.host, self.path = host, path
        self.ready = threading.Event()
        self.status = None
        self.content_type = None
        threading.Thread(target=self.read, daemon=True).start()
        assert self.ready.wait(10), "SSE subscription deadline"

    def read(self):
        req = urllib.request.Request(self.host.base + self.path, headers=self.host.headers())
        try:
            response = urllib.request.urlopen(req, timeout=120)
        except urllib.error.HTTPError as error:
            self.status = error.code
            self.ready.set()
            return
        self.status = response.status
        self.content_type = response.headers.get("Content-Type")
        self.ready.set()
        frame = {}
        try:
            for raw in response:
                line = raw.decode().rstrip("\n").rstrip("\r")
                if not line:
                    if "data" in frame:
                        try:
                            data = json.loads(frame["data"])
                        except ValueError:
                            data = frame["data"]
                        self.rows.append({"time": time.monotonic(), "event": frame.get("event"), "data": data})
                    frame = {}
                elif ":" in line:
                    key, value = line.split(":", 1)
                    frame[key] = frame.get(key, "") + value.strip()
        except (OSError, ValueError):
            pass

    def of(self, sid, start=0):
        return [r for r in self.rows[start:] if sid in json.dumps(r["data"])]

    def wait(self, predicate, timeout=20, start=0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for row in self.rows[start:]:
                if predicate(row["data"]):
                    return row
            time.sleep(0.01)
        return None


class Host:
    def __init__(self, binary, plugin=None, password_env="OPENCODE_PASSWORD", password=True, extra_config=None,
                 extra_args=(), no_password_env=False, plugin_layout="package", context_limit=32768,
                 script_name="opencode2-probe"):
        self.binary = str(Path(binary).resolve())
        self.guard = ProcessGroupManager(script_name)
        self.root = self.guard.new_runtime_dir(prefix="thalamus-opencode2-probe-")
        self.model = ThreadingHTTPServer(("127.0.0.1", 0), Model)
        threading.Thread(target=self.model.serve_forever, daemon=True).start()
        self.password = None if no_password_env else secrets.token_hex(16)
        self.password_env = password_env
        self.plugin = plugin
        self.plugin_layout = plugin_layout
        self.context_limit = context_limit
        self.extra_config = extra_config or {}
        self.extra_args = list(extra_args)
        self.process = None
        self.port = None
        self.base = None
        self.log_path = self.root / "server.log"
        self.plugin_log = self.root / "plugin.log"

    def headers(self, password=None, username=USERNAME):
        password = self.password if password is None else password
        headers = {"Content-Type": "application/json"}
        if password:
            token = base64.b64encode(("%s:%s" % (username, password)).encode()).decode()
            headers["Authorization"] = "Basic " + token
        return headers

    def request(self, method, path, body=None, password=None, username=USERNAME, timeout=20):
        if self.base is None:
            raise RuntimeError("private host has not started")
        if urlsplit(self.base).port == 9999:
            raise ValueError("refusing to contact operator port 9999")
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers=self.headers(password, username))
        try:
            with urllib.request.urlopen(req, timeout=timeout) as response:
                raw = response.read().decode()
                kind = response.headers.get("Content-Type", "")
                status = response.status
        except urllib.error.HTTPError as error:
            raw, kind, status = error.read().decode(), error.headers.get("Content-Type", ""), error.code
        try:
            value = json.loads(raw) if raw else None
        except ValueError:
            value = raw[:200]
        return status, kind.split(";")[0], value

    def env(self):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("OPENCODE_", "SUBC_", "MAGIC_CONTEXT_", "THALAMUS_"))
               and k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        for name in ("home", "config", "data", "state", "cache", "tmp", "work"):
            (self.root / name).mkdir(exist_ok=True)
        env.update({
            "HOME": str(self.root / "home"), "XDG_CONFIG_HOME": str(self.root / "config"),
            "XDG_DATA_HOME": str(self.root / "data"), "XDG_STATE_HOME": str(self.root / "state"),
            "XDG_CACHE_HOME": str(self.root / "cache"), "TMPDIR": str(self.root / "tmp"),
            "OPENCODE_CONFIG": str(self.root / "opencode.json"),
            "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_MODELS_FETCH": "true",
            "OPENCODE_DISABLE_PROJECT_CONFIG": "true",
            "PROBE_PLUGIN_LOG": str(self.plugin_log),
        })
        if self.password:
            env[self.password_env] = self.password
        return env

    def config(self):
        # The legacy 1.x keys `provider` and `plugin` are what our 1.x host writes today;
        # OpenCode 2 migrates them (core/src/config/normalize.ts), which these probes rely on.
        config = {"$schema": "https://opencode.ai/config.json", "model": "probe/probe",
                  "enabled_providers": ["probe"],
                  "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback probe",
                                         "options": {"baseURL": "http://127.0.0.1:%d/v1" % self.model.server_port,
                                                     "apiKey": "fake"},
                                         "models": {"probe": {"name": "Probe",
                                                              "limit": {"context": self.context_limit, "output": 1024}}}}},
                  "permission": "allow"}
        if self.plugin:
            # OpenCode 2 drops a configured plugin that is a plain file, with only a
            # warning (core/src/config/plugin/source.ts); configured local plugins must be
            # directories. "file" keeps the 1.x layout to measure that refusal.
            if Path(self.plugin).is_dir():
                # A whole plugin directory as it ships, such as the 1.x bridge.
                target = self.root / "plugin"
                shutil.copytree(self.plugin, target, ignore=shutil.ignore_patterns("test"))
            elif self.plugin_layout == "dual":
                # One directory, two entries: index.mjs keeps the 1.x function export and
                # server.mjs carries the 2.x definition, which OpenCode 2 resolves first
                # (plugin/src/host.ts tries "server" before the directory itself).
                target = self.root / "plugin"
                target.mkdir()
                shutil.copyfile(HERE.parent / "opencode" / "plugin.mjs", target / "index.mjs")
                shutil.copyfile(self.plugin, target / "server.mjs")
            elif self.plugin_layout == "file":
                target = self.root / Path(self.plugin).name
                shutil.copyfile(self.plugin, target)
            else:
                target = self.root / "plugin"
                target.mkdir()
                shutil.copyfile(self.plugin, target / "index.mjs")
                if self.plugin_layout == "package":
                    (target / "package.json").write_text(json.dumps(
                        {"name": "thalamus-probe2", "type": "module", "main": "./index.mjs"}))
            config["plugin"] = [target.as_uri()]
        config.update(self.extra_config)
        return config

    def start(self, ready_path="/api/info"):
        (self.root / "opencode.json").write_text(json.dumps(self.config()))
        env = self.env()
        self.port = free_port()
        ensure_private_port(self.port)
        self.base = "http://127.0.0.1:%d" % self.port
        log = self.log_path.open("w+")
        self.started = time.monotonic()
        self.argv = [self.binary, "serve", "--hostname", "127.0.0.1", "--port", str(self.port),
                     "--dir", str(self.root / "work"), "--print-logs"]
        self.argv += self.extra_args
        # Descriptors the caller asked to hand to the server (the bridge token pipe) are
        # inherited by this launch only and closed here once the child holds its copy.
        pass_fds = tuple(getattr(self, "pass_fds", ()))
        try:
            self.process = self.guard.start(self.argv, runtime_dir=self.root, env=env, cwd=self.root / "work",
                                             stdout=log, stderr=log, stdin=subprocess.DEVNULL, pass_fds=pass_fds)
        finally:
            for fd in pass_fds:
                os.close(fd)
            self.pass_fds = ()
        while time.monotonic() - self.started < 30:
            if self.process.poll() is not None:
                raise RuntimeError("server exited: " + self.log_path.read_text()[-3000:])
            try:
                status, _, value = self.request("GET", ready_path, timeout=2)
                if status == 200:
                    self.ready_seconds = round(time.monotonic() - self.started, 3)
                    return value
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError("readiness deadline exceeded")

    def tree(self):
        if self.process is None:
            return []
        out = subprocess.run(["ps", "-axo", "pid=,ppid=,pgid=,command="], capture_output=True, text=True).stdout
        rows = []
        for line in out.splitlines():
            parts = line.split(None, 3)
            if len(parts) == 4 and int(parts[2]) == self.process.pid:
                rows.append({"pid": int(parts[0]), "ppid": int(parts[1]), "pgid": int(parts[2]),
                             "command": parts[3][:160]})
        return rows

    def stop(self):
        result = {}
        if self.process:
            began = time.monotonic()
            self.guard.stop(self.process)
            result["signal"] = "TERM/KILL"
            result["seconds"] = round(time.monotonic() - began, 3)
            result["returncode"] = self.process.returncode
            time.sleep(0.2)
            result["group_left"] = self.tree()
            with socket.socket() as sock:
                result["port_closed"] = sock.connect_ex(("127.0.0.1", self.port)) != 0
        self.model.shutdown()
        self.model.server_close()
        return result

    def plugin_entries(self):
        if not self.plugin_log.exists():
            return []
        return [json.loads(line) for line in self.plugin_log.read_text().splitlines() if line.strip()]

    def cleanup(self):
        try:
            self.stop()
        finally:
            self.guard.cleanup()
            shutil.rmtree(self.root, ignore_errors=True)
        return not self.root.exists()
