"""Private OpenCode 2.2.3 servers and HTTP helpers for the row-move rehearsal.

Everything a server writes stays under the root it is given, which must be in the
build job's temporary folder. Only processes this module started are ever
signalled, through the Popen handle it holds (recorded pid), never by name or group.
"""

import base64
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import signal
import sqlite3
import subprocess
import threading
import time
from typing import Any, Optional

LOG_LOCK = threading.Lock()


def emit(kind, **values):
    # One JSON object per line: the job transcript is the measurement record.
    with LOG_LOCK:
        print(json.dumps({"kind": kind, "t": round(time.time(), 3), **values},
                         ensure_ascii=False), flush=True)


def rss(pid):
    try:
        fields = Path(f"/proc/{pid}/status").read_text().splitlines()
        return {line.split(":")[0]: int(line.split()[1]) * 1024
                for line in fields if line.startswith(("VmRSS:", "VmHWM:"))}
    except (FileNotFoundError, ProcessLookupError):
        return {}


def provider_config(standin_port):
    """An OpenAI-compatible provider whose base URL is the loopback stand-in model."""
    return {
        "$schema": "https://opencode.ai/config.json",
        "model": "standin/standin-model",
        "small_model": "standin/standin-model",
        "enabled_providers": ["standin"],
        "provider": {"standin": {
            "npm": "@ai-sdk/openai-compatible",
            "name": "Loopback stand-in",
            "options": {"baseURL": f"http://127.0.0.1:{standin_port}/v1", "apiKey": "fake"},
            "models": {"standin-model": {
                "name": "Stand-in", "limit": {"context": 1_000_000, "output": 4096},
                "modalities": {"input": ["text", "image"], "output": ["text"]}}},
        }},
    }


class Server:
    """One private `opencode serve`; can be stopped and started again on the same store."""

    def __init__(self, binary, root, config):
        self.binary, self.root, self.config = str(binary), Path(root), config
        self.root.mkdir(parents=True, exist_ok=True)
        self.password = secrets.token_hex(24)
        self.auth = "Basic " + base64.b64encode(("opencode:" + self.password).encode()).decode()
        self.port = 0
        self.proc: Optional[subprocess.Popen] = None
        self.logpath = self.root / "server.log"
        self.work = self.root / "work"

    def env(self):
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("OPENCODE_", "SUBC_", "THALAMUS_BRIDGE_"))
               and key not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GIT_DIR",
                               "GIT_WORK_TREE", "GIT_COMMON_DIR")}
        for key, folder in (("HOME", "home"), ("XDG_CONFIG_HOME", "config"),
                            ("XDG_DATA_HOME", "data"), ("XDG_STATE_HOME", "state"),
                            ("XDG_CACHE_HOME", "cache"), ("TMPDIR", "tmp")):
            env[key] = str(self.root / folder)
        env.update(OPENCODE_PASSWORD=self.password, SHELL="/bin/sh",
                   OPENCODE_CONFIG=str(self.root / "opencode.json"),
                   OPENCODE_DISABLE_AUTOUPDATE="true", OPENCODE_DISABLE_PROJECT_CONFIG="true",
                   OPENCODE_DISABLE_EXTERNAL_SKILLS="true", OPENCODE_DISABLE_MODELS_FETCH="true")
        return env

    def start(self):
        for name in ("home", "config", "data", "state", "cache", "tmp", "work"):
            (self.root / name).mkdir(mode=0o700, exist_ok=True)
        env = self.env()
        (self.root / "opencode.json").write_text(json.dumps(self.config))
        if not (self.work / ".git").exists():
            subprocess.run(["git", "init", "-q", "-b", "main", str(self.work)], env=env, check=True)
            subprocess.run(["git", "-C", str(self.work), "-c", "user.email=p@example.invalid",
                            "-c", "user.name=probe", "commit", "-q", "--allow-empty", "-m", "init"],
                           env=env, check=True)
        offset = self.logpath.stat().st_size if self.logpath.exists() else 0
        self.log = self.logpath.open("ab")
        command = [self.binary, "serve", "--hostname", "127.0.0.1", "--port", "0",
                   "--print-logs", "--log-level", "info"]
        self.proc = subprocess.Popen(command, cwd=self.work, env=env, stdin=subprocess.DEVNULL,
                                     stdout=self.log, stderr=self.log)
        self.started_at = time.time()
        emit("server_start", root=str(self.root), pid=self.proc.pid)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            text = self.logpath.read_bytes()[offset:].decode(errors="replace")
            matches = re.findall(r"127\.0\.0\.1:(\d+)", text)
            if matches:
                self.port = int(matches[-1])
                record, value = self.request("GET", "/api/info", timeout=2)
                if record["http"] == 200:
                    emit("server_ready", root=str(self.root), port=self.port,
                         seconds=round(time.time() - self.started_at, 3))
                    return self
            if self.proc.poll() is not None:
                break
            time.sleep(0.1)
        emit("startup_failure", log=self.logpath.read_bytes()[offset:].decode(errors="replace")[-8000:])
        self.stop()
        raise RuntimeError("private server did not become ready")

    def stop(self):
        if self.proc is None:
            return
        if self.proc.poll() is None:
            # Only our own child, by the handle we started it with.
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        self.log.close()
        emit("server_stopped", root=str(self.root), pid=self.proc.pid,
             returncode=self.proc.returncode)
        self.proc = None

    def request(self, method, path, body=None, timeout=600) -> tuple[dict, Any]:
        headers = {"Authorization": self.auth, "Content-Type": "application/json"}
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        start = time.monotonic()
        status, raw, error = None, b"", None
        try:
            data = None if body is None else json.dumps(body).encode()
            connection.request(method, path, body=data, headers=headers)
            response = connection.getresponse()
            status, raw = response.status, response.read()
        except (OSError, http.client.HTTPException) as exc:
            error = f"{type(exc).__name__}: {exc}"
        finally:
            connection.close()
        record = {"method": method, "path": path, "http": status,
                  "seconds": round(time.monotonic() - start, 6), "error": error}
        try:
            value = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            value = raw.decode(errors="replace")
        return record, value

    def call(self, method, path, body=None, expect=200, timeout=600):
        record, value = self.request(method, path, body, timeout=timeout)
        if expect is not None and record["http"] not in ((expect, 204) if expect == 200 else (expect,)):
            emit("unexpected_http", **record, response=str(value)[:4000])
            raise AssertionError(f"{method} {path}: {record['http']} {str(value)[:500]}")
        return value

    def db(self) -> Path:
        candidates = [p for p in (self.root / "data").rglob("opencode.db")]
        assert len(candidates) == 1, candidates
        return candidates[0]

    def log_text(self, offset=0):
        return self.logpath.read_bytes()[offset:].decode(errors="replace")

    def log_size(self):
        return self.logpath.stat().st_size

    # --- session helpers -------------------------------------------------------------

    def create_session(self, title):
        value = self.call("POST", "/api/session", {"title": title})
        sid = value["data"]["id"]
        self.call("POST", f"/api/session/{sid}/model",
                  {"model": {"id": "standin-model", "providerID": "standin"}})
        return sid

    def newest(self, sid, limit=5):
        value = self.call("GET", f"/api/session/{sid}/message?limit={limit}&order=desc")
        return value["data"]

    def prompt(self, sid, text, files=None, mid=None):
        mid = mid or "msg_" + secrets.token_hex(16)
        body = {"id": mid, "text": text, "delivery": "steer"}
        if files:
            body["files"] = files
        self.call("POST", f"/api/session/{sid}/prompt", body)
        return mid

    def wait_idle(self, sid, after_mid, timeout=120):
        """Wait until the session is not active and an assistant answer follows `after_mid`."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            record, active = self.request("GET", "/api/session/active", timeout=30)
            busy = record["http"] != 200 or sid in json.dumps(active.get("data", ""))
            if not busy:
                messages = self.newest(sid, 4)
                ids = [m["id"] for m in messages]
                if after_mid in ids:
                    position = ids.index(after_mid)
                    answers = [m for m in messages[:position] if m.get("type") == "assistant"
                               and (m.get("time") or {}).get("completed")]
                    if answers:
                        return answers[0]
            time.sleep(0.02)
        raise AssertionError(f"session {sid} did not answer after {after_mid} in {timeout}s")

    def turn(self, sid, text, files=None):
        start = time.monotonic()
        mid = self.prompt(sid, text, files)
        answer = self.wait_idle(sid, mid)
        return mid, answer, round(time.monotonic() - start, 4)

    def page_all(self, sid, page=100):
        """Every message id of a session, oldest first, through server-issued cursors."""
        ids, cursor, pages = [], None, 0
        while True:
            path = f"/api/session/{sid}/message?limit={page}"
            path += "&order=asc" if cursor is None else "&cursor=" + cursor
            value = self.call("GET", path)
            batch = [m["id"] for m in value["data"]]
            ids += batch
            pages += 1
            cursor = (value.get("cursor") or {}).get("next")
            if not cursor or not batch:
                return ids, pages


def readonly(path):
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


def schema(path):
    with readonly(path) as connection:
        return {row["name"]: row["sql"] for row in connection.execute(
            "SELECT name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY type, name")}


def session_rows(path, sid):
    """Rows of every table that name `sid` in a session-like column, with counts."""
    out = {}
    with readonly(path) as connection:
        tables = [row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        for table in tables:
            columns = [row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')]
            keys = [c for c in columns if c in ("session_id", "aggregate_id")]
            if table == "session_v2":
                keys = ["id"]
            total = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
            scoped = {k: connection.execute(f'SELECT COUNT(*) FROM "{table}" WHERE "{k}"=?',
                                            (sid,)).fetchone()[0] for k in keys}
            out[table] = {"total": total, "columns": columns, "session": scoped}
    return out
