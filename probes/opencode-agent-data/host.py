#!/usr/bin/env python3
"""Private OpenCode 1 host and loopback-only, controllable model provider."""
import base64
import ctypes
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import threading
import time
from typing import Any, cast
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = Path(__file__).resolve().parent
sys.path.append(str(HERE.parent / "opencode"))
# The shared guard lives in a sibling probe directory, added to sys.path above.
from process_guard import ProcessGroupManager, ensure_private_port, process_identity  # pyright: ignore[reportMissingImports]


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    ensure_private_port(port)
    return port


def scratch_processes(root):
    """List command lines, not names, so unrelated OpenCode servers are never signaled."""
    if sys.platform == "darwin":
        # Some worker sandboxes forbid executing ps but admit libproc's read-only API.
        library = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        count = library.proc_listallpids(None, 0)
        if count <= 0:
            raise OSError("proc_listallpids failed")
        pids = (ctypes.c_int * (count + 1024))()
        count = library.proc_listallpids(pids, ctypes.sizeof(pids))
        if count <= 0 or count >= len(pids):
            raise OSError("incomplete process enumeration")
        rows = []
        for pid in pids[:count]:
            identity = process_identity(pid) if pid > 0 else None
            if identity and str(root) in identity["command"]:
                rows.append(identity)
        return rows
    output = subprocess.check_output(["ps", "-axo", "pid=,pgid=,command="], text=True)
    return [line.strip() for line in output.splitlines() if str(root) in line]


class Model(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model = cast(ProviderServer, self.server)
        with model.lock:
            model.requests.append({"path": self.path, "body": body})
            hold = model.hold_next
            model.hold_next = False
        if hold:
            model.arrived.set()
            model.release.wait(60)
        answer = {"id": "chatcmpl-private-probe", "object": "chat.completion", "created": 1,
                  "model": "probe", "choices": [{"index": 0, "message": {
                      "role": "assistant", "content": "PROBE_DONE"}, "finish_reason": "stop"}],
                  "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6}}
        self.send_response(200)
        if body.get("stream"):
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            chunk = {"id": answer["id"], "object": "chat.completion.chunk", "created": 1,
                     "model": "probe", "choices": [{"index": 0, "delta": {
                         "role": "assistant", "content": "PROBE_DONE"}, "finish_reason": None}]}
            end = {**chunk, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                   "usage": answer["usage"]}
            payload = "data: " + json.dumps(chunk) + "\n\ndata: " + json.dumps(end) + "\n\ndata: [DONE]\n\n"
        else:
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            payload = json.dumps(answer)
        try:
            self.wfile.write(payload.encode())
        except (BrokenPipeError, ConnectionResetError):
            pass


class ProviderServer(ThreadingHTTPServer):
    def __init__(self, address):
        super().__init__(address, Model)
        self.daemon_threads = True
        self.lock = threading.Lock()
        self.requests: list[dict[str, Any]] = []
        self.hold_next = False
        self.arrived = threading.Event()
        self.release = threading.Event()


class Events:
    def __init__(self, host, path="/event"):
        self.rows: list[dict[str, Any]] = []
        self.error = None
        self.response = urllib.request.urlopen(host.http_request("GET", path), timeout=120)
        self.thread = threading.Thread(target=self.read, daemon=True)
        self.thread.start()

    def read(self):
        try:
            for line in self.response:
                if line.startswith(b"data: "):
                    self.rows.append(json.loads(line[6:]))
        except (OSError, ValueError) as error:
            self.error = str(error)

    def close(self):
        # Stop the host before closing this reader: an idle SSE read can hold its IO lock.
        self.thread.join(3)
        self.response.close()


class Host:
    def __init__(self, binary, scratch):
        self.scratch = Path(scratch).resolve()
        self.guard = ProcessGroupManager("opencode-agent-data", private_dir=self.scratch)
        self.root = self.guard.new_runtime_dir("run-")
        self.process = None
        self.log = None
        for name in ("home", "config", "data", "state", "cache", "tmp", "work", "bin"):
            (self.root / name).mkdir()
        self.binary = self.root / "bin" / "opencode"
        shutil.copy2(binary, self.binary)
        self.db = self.root / "data" / "opencode" / "opencode.db"
        self.port = free_port()
        self.base = "http://127.0.0.1:%d" % self.port
        self.password = base64.b64encode(os.urandom(24)).decode()
        self.model = ProviderServer(("127.0.0.1", free_port()))
        threading.Thread(target=self.model.serve_forever, daemon=True).start()
        config = {"model": "probe/probe", "small_model": "probe/probe", "enabled_providers": ["probe"],
                  "permission": "deny", "share": "disabled", "plugin": [],
                  "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Private probe",
                    "options": {"baseURL": "http://127.0.0.1:%d/v1" % self.model.server_port, "apiKey": "fake"},
                    "models": {"probe": {"name": "Probe", "limit": {"context": 1048576, "output": 1024}}}}}}
        (self.root / "opencode.json").write_text(json.dumps(config))
        # Do not inherit credentials, provider URLs, plugins, or the operator's OpenCode flags.
        self.env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL", "SYSTEMROOT") if key in os.environ}
        self.env.update({"HOME": str(self.root / "home"), "XDG_CONFIG_HOME": str(self.root / "config"),
                         "XDG_DATA_HOME": str(self.root / "data"), "XDG_STATE_HOME": str(self.root / "state"),
                         "XDG_CACHE_HOME": str(self.root / "cache"), "TMPDIR": str(self.root / "tmp"),
                         "OPENCODE_DB": str(self.db), "OPENCODE_CONFIG": str(self.root / "opencode.json"),
                         "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_MODELS_FETCH": "true",
                         "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true", "OPENCODE_DISABLE_PROJECT_CONFIG": "true",
                         "OPENCODE_SERVER_PASSWORD": self.password})
        # A nested repository prevents project discovery from walking into the enclosing checkout.
        subprocess.run(["git", "init", "--quiet", "--template=", str(self.root / "work")],
                       env=self.env, check=True, stdout=subprocess.DEVNULL)

    def http_request(self, method, path, body=None):
        ensure_private_port(self.port)
        token = base64.b64encode(("opencode:" + self.password).encode()).decode()
        return urllib.request.Request(self.base + path, method=method,
                                      headers={"Content-Type": "application/json", "Authorization": "Basic " + token},
                                      data=None if body is None else json.dumps(body).encode())

    def request(self, method, path, body=None, timeout=30) -> tuple[int, Any]:
        try:
            with urllib.request.urlopen(self.http_request(method, path, body), timeout=timeout) as response:
                raw = response.read()
                return int(response.status), json.loads(raw) if raw else None
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode()

    def ok(self, method, path, body=None, timeout=30) -> Any:
        code, value = self.request(method, path, body, timeout=timeout)
        if code not in (200, 204):
            raise AssertionError((method, path, code, value))
        return value

    def start(self):
        self.log = (self.root / "server.log").open("a")
        self.argv = [str(self.binary), "serve", "--hostname", "127.0.0.1", "--port", str(self.port),
                     "--print-logs"]
        self.process = self.guard.start(self.argv, runtime_dir=self.root, env=self.env,
                                        cwd=self.root / "work", stdout=self.log, stderr=self.log,
                                        stdin=subprocess.DEVNULL)
        start = time.monotonic()
        while time.monotonic() - start < 40:
            if self.process.poll() is not None:
                raise RuntimeError("server exited: " + (self.root / "server.log").read_text()[-4000:])
            try:
                code, _ = self.request("GET", "/global/health", timeout=1)
                if code == 200:
                    return round(time.monotonic() - start, 4)
            except (OSError, urllib.error.URLError):
                pass
            time.sleep(0.05)
        raise TimeoutError("private server readiness deadline")

    def stop(self):
        self.guard.stop(self.process)
        if self.log:
            self.log.close()
            self.log = None

    def close(self):
        self.model.release.set()
        try:
            self.stop()
        finally:
            self.guard.cleanup()
            self.model.shutdown()
            self.model.server_close()
