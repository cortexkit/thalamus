#!/usr/bin/env python3
"""Drive Claude Code 2.1.318 against the stand-in Anthropic server.

Every scenario gets its own folder with a private HOME, XDG folders,
TMPDIR and CLAUDE_CONFIG_DIR, its own stand-in server, and a working
directory with two small files. Nothing reads or writes the operator's own
Claude Code configuration, and no request leaves the machine: the API key is
a dummy and ANTHROPIC_BASE_URL is the loopback stand-in.

Usage:
  python3 probe.py --claude /path/to/claude --out OUTDIR [--only NAME ...]

Each scenario folder ends up with:
  out/requests.jsonl      every HTTP request with the session files as they
                          stood when it arrived (see standin.py)
  out/*.stdout.jsonl      Claude Code's stream-json output, one event a line,
                          each wrapped as {"t": seconds, "event": {...}}
  out/*.debug.log         Claude Code's debug log (--debug-file)
  out/mod/                one JSON file per event the mod observed
  out/sessions-final/     the session files when the scenario ended
  out/notes.json          what the driver did and saw, in order
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import fcntl
import json
import os
import pty
import shutil
import signal
import struct
import subprocess
import sys
import termios
import threading
import time
import traceback
import zlib
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import standin  # noqa: E402

MODEL = "claude-haiku-5-5"
DUMMY_KEY = "sk-ant-standin-dummy-key-0000000000000000"


class Run:
    """One scenario: private folders, a stand-in server and helpers."""

    def __init__(self, root: Path, name: str, claude: Path):
        self.name = name
        self.claude = claude
        self.dir = root / name
        if self.dir.exists():
            shutil.rmtree(self.dir)
        self.home = self.dir / "home"
        self.cfg = self.home / "cfg"
        self.cwd = self.dir / "cwd"
        self.out = self.dir / "out"
        self.modout = self.out / "mod"
        for d in (self.cfg, self.cwd, self.modout, self.home / "tmp"):
            d.mkdir(parents=True, exist_ok=True)
        (self.cwd / "a.txt").write_text("alpha\n")
        (self.cwd / "b.txt").write_text("beta\n")
        self.mod = self.dir / "mod"
        shutil.copytree(HERE / "mod", self.mod)
        self.seed_config()
        self.server, self.port = standin.start(self.out, self.cfg, self.cwd)
        self.notes: list[dict] = []
        self.children: list[subprocess.Popen] = []  # helper servers to stop at the end
        self.count = 0
        self._watching = True
        threading.Thread(target=self._watch_sessions, daemon=True).start()

    def _watch_sessions(self):
        """Every 20 ms, note when each session file gains lines, and which
        request-journal ids it holds, in out/file-timeline.jsonl. Shows how
        far the file lags behind the requests on the wire."""
        seen: dict[str, int] = {}
        with open(self.out / "file-timeline.jsonl", "w") as f:
            while self._watching:
                proj = self.cfg / "projects"
                for p in proj.rglob("*.jsonl") if proj.is_dir() else []:
                    try:
                        text = p.read_text()
                    except OSError:
                        continue
                    lines = text.count("\n")
                    if seen.get(str(p)) != lines:
                        seen[str(p)] = lines
                        ids = []
                        for raw in text.splitlines():
                            if '"api-request"' in raw:
                                try:
                                    e = json.loads(raw)
                                except json.JSONDecodeError:
                                    continue
                                if e.get("type") == "api-request":
                                    ids.append(e.get("id"))
                        f.write(json.dumps({"t": time.time(), "file": p.name, "lines": lines,
                                            "api_request_ids": ids}) + "\n")
                        f.flush()
                time.sleep(0.02)

    def seed_config(self):
        # Pre-answer the first-run questions an interactive session would ask
        # (theme, onboarding, folder trust, use of a custom API key), so a
        # scripted terminal session reaches its prompt box.
        cfg = {
            "hasCompletedOnboarding": True,
            "lastOnboardingVersion": "2.1.318",
            "theme": "dark",
            "bypassPermissionsModeAccepted": True,
            "customApiKeyResponses": {"approved": [DUMMY_KEY[-20:]], "rejected": []},
            "projects": {str(self.cwd): {"hasTrustDialogAccepted": True,
                                         "hasCompletedProjectOnboarding": True,
                                         "allowedTools": []}},
        }
        (self.cfg / ".claude.json").write_text(json.dumps(cfg, indent=1))

    def note(self, what: str, **kw):
        kw.update(what=what, t=round(time.time(), 3))
        self.notes.append(kw)
        print(f"[{self.name}] {what} {json.dumps({k: v for k, v in kw.items() if k not in ('what', 't')})[:300]}",
              flush=True)

    def env(self, extra: dict | None = None) -> dict:
        e = {
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "HOME": str(self.home),
            "XDG_CONFIG_HOME": str(self.home / "xdg-config"),
            "XDG_DATA_HOME": str(self.home / "xdg-data"),
            "XDG_CACHE_HOME": str(self.home / "xdg-cache"),
            "XDG_STATE_HOME": str(self.home / "xdg-state"),
            "TMPDIR": str(self.home / "tmp"),
            "CLAUDE_CONFIG_DIR": str(self.cfg),
            "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{self.port}",
            "ANTHROPIC_API_KEY": DUMMY_KEY,
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "DISABLE_TELEMETRY": "1",
            "DISABLE_ERROR_REPORTING": "1",
            "DISABLE_AUTOUPDATER": "1",
            "CCSPIKE_OUT": str(self.modout),
            "TERM": "xterm-256color",
            "LANG": "C.UTF-8",
        }
        e.update(extra or {})
        return {k: v for k, v in e.items() if v is not None}

    def base_args(self, tag: str, plugin: bool = True) -> list[str]:
        a = ["--model", MODEL, "--debug-file", str(self.out / f"{tag}.debug.log")]
        if plugin:
            a += ["--plugin-dir", str(self.mod)]
        return a

    def tag(self, label: str) -> str:
        self.count += 1
        return f"{self.count:02d}-{label}"

    # --- one-shot `claude -p` -------------------------------------------------
    def print_run(self, label: str, prompt: str, args: list[str], env: dict | None = None,
                  plugin: bool = True, timeout: float = 120) -> subprocess.CompletedProcess:
        tag = self.tag(label)
        cmd = [str(self.claude), "-p", prompt, *self.base_args(tag, plugin), *args]
        self.note("print-run", tag=tag, args=args, env=env or {})
        p = subprocess.run(cmd, cwd=self.cwd, env=self.env({"CCSPIKE_OUT": str(self.modout / tag), **(env or {})}),
                           capture_output=True, text=True, timeout=timeout)
        (self.out / f"{tag}.stdout.txt").write_text(p.stdout)
        (self.out / f"{tag}.stderr.txt").write_text(p.stderr)
        self.note("print-run-exit", tag=tag, code=p.returncode)
        return p

    # --- stream-json session ------------------------------------------------
    def stream(self, label: str, args: list[str], env: dict | None = None, plugin: bool = True) -> "Stream":
        tag = self.tag(label)
        cmd = [str(self.claude), "-p", "--input-format", "stream-json", "--output-format", "stream-json",
               "--verbose", *self.base_args(tag, plugin), *args]
        self.note("stream-start", tag=tag, args=args, env=env or {})
        return Stream(self, tag, cmd, self.env({"CCSPIKE_OUT": str(self.modout / tag), **(env or {})}))

    def wait_request(self, pred, timeout=60.0):
        return self.server.state.recorder.wait_for(pred, timeout)  # type: ignore[attr-defined]

    def request_count(self) -> int:
        return len(self.server.state.recorder.entries)  # type: ignore[attr-defined]

    def release(self, name: str):
        (self.out / name).write_text("go")

    def finish(self):
        dest = self.out / "sessions-final"
        proj = self.cfg / "projects"
        if proj.is_dir():
            for p in proj.rglob("*"):
                if p.is_file():
                    t = dest / p.relative_to(proj)
                    t.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(p, t)
        self._watching = False
        for child in self.children:
            child.terminate()
            try:
                child.wait(5)
            except subprocess.TimeoutExpired:
                child.kill()
        time.sleep(0.1)
        (self.out / "notes.json").write_text(json.dumps(self.notes, indent=1))
        (self.out / "paths.json").write_text(json.dumps({"run": str(self.dir), "cwd": str(self.cwd),
                                                         "cfg": str(self.cfg)}))
        self.server.shutdown()


class Stream:
    """A Claude Code process in stream-json mode, driven over stdin."""

    def __init__(self, run: Run, tag: str, cmd: list[str], env: dict):
        self.run, self.tag = run, tag
        self.events: list[dict] = []
        self.cond = threading.Condition()
        self.out_f = open(run.out / f"{tag}.stdout.jsonl", "w")
        self.err_f = open(run.out / f"{tag}.stderr.txt", "w")
        self.in_f = open(run.out / f"{tag}.stdin.jsonl", "w")
        self.t0 = time.time()
        self.p = subprocess.Popen(cmd, cwd=run.cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=self.err_f, text=True, bufsize=1, start_new_session=True)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        assert self.p.stdout
        for line in self.p.stdout:
            line = line.rstrip("\n")
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                ev = {"type": "_unparsed", "line": line}
            rec = {"t": round(time.time() - self.t0, 3), "event": ev}
            self.out_f.write(json.dumps(rec) + "\n")
            self.out_f.flush()
            with self.cond:
                self.events.append(ev)
                self.cond.notify_all()
        with self.cond:
            self.events.append({"type": "_eof"})
            self.cond.notify_all()

    def send(self, obj: dict):
        line = json.dumps(obj)
        self.in_f.write(json.dumps({"t": round(time.time() - self.t0, 3), "line": obj}) + "\n")
        self.in_f.flush()
        assert self.p.stdin
        self.p.stdin.write(line + "\n")
        self.p.stdin.flush()

    def user(self, text: str):
        self.send({"type": "user", "message": {"role": "user", "content": text},
                   "parent_tool_use_id": None, "session_id": ""})

    def wait(self, pred, timeout=60.0, start: int = 0) -> dict | None:
        deadline = time.time() + timeout
        with self.cond:
            while True:
                for ev in self.events[start:]:
                    if pred(ev):
                        return ev
                if any(e.get("type") == "_eof" for e in self.events):
                    return None
                left = deadline - time.time()
                if left <= 0:
                    return None
                self.cond.wait(left)

    def results(self) -> int:
        with self.cond:
            return sum(1 for e in self.events if e.get("type") == "result")

    def turn(self, text: str, timeout=60.0) -> dict | None:
        """Send one prompt and wait for the result event that ends its run."""
        n = self.results()
        self.user(text)
        return self.wait_nth_result(n + 1, timeout)

    def wait_nth_result(self, n: int, timeout=60.0) -> dict | None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.results() >= n:
                with self.cond:
                    return [e for e in self.events if e.get("type") == "result"][n - 1]
            if self.wait(lambda e: False, timeout=0.2) is None and self.p.poll() is not None:
                return None
        return None

    def session_id(self) -> str | None:
        """The session id from the first event that names one. In stream-json
        input mode Claude Code prints nothing before the first input, so call
        this after the first turn."""
        ev = self.wait(lambda e: bool(e.get("session_id")), timeout=30)
        return ev.get("session_id") if ev else None

    def close(self, timeout=30.0) -> int | None:
        try:
            assert self.p.stdin
            self.p.stdin.close()
        except Exception:
            pass
        try:
            code = self.p.wait(timeout)
        except subprocess.TimeoutExpired:
            os.killpg(self.p.pid, signal.SIGTERM)
            try:
                code = self.p.wait(5)
            except subprocess.TimeoutExpired:
                os.killpg(self.p.pid, signal.SIGKILL)
                code = self.p.wait()
        self.run.note("stream-exit", tag=self.tag, code=code)
        self.out_f.close()
        self.err_f.close()
        self.in_f.close()
        return code


class Terminal:
    """An interactive Claude Code session in a pseudo-terminal."""

    def __init__(self, run: Run, tag: str, cmd: list[str], env: dict, rows=40, cols=140):
        self.run, self.tag = run, tag
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))
        self.master = master
        self.buf = bytearray()
        self.log = open(run.out / f"{tag}.pty.log", "wb")
        self.p = subprocess.Popen(cmd, cwd=run.cwd, env=env, stdin=slave, stdout=slave, stderr=slave,
                                  start_new_session=True, close_fds=True)
        os.close(slave)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        while True:
            try:
                data = os.read(self.master, 65536)
            except OSError:
                break
            if not data:
                break
            self.buf.extend(data)
            self.log.write(data)
            self.log.flush()
            # Answer the terminal's "where is the cursor" query, which some
            # full-screen programs send at start and wait on.
            if b"\x1b[6n" in data:
                os.write(self.master, b"\x1b[1;1R")

    def type(self, text: str, delay=0.02):
        for ch in text:
            os.write(self.master, ch.encode())
            time.sleep(delay)

    def key(self, seq: bytes):
        os.write(self.master, seq)

    def text(self) -> str:
        return self.buf.decode("utf-8", "replace")

    def stop(self):
        for _ in range(2):
            try:
                self.key(b"\x03")
            except OSError:
                pass
            time.sleep(0.5)
        try:
            self.p.wait(5)
        except subprocess.TimeoutExpired:
            os.killpg(self.p.pid, signal.SIGTERM)
            try:
                self.p.wait(5)
            except subprocess.TimeoutExpired:
                os.killpg(self.p.pid, signal.SIGKILL)
        self.run.note("terminal-exit", tag=self.tag, code=self.p.returncode)
        self.log.close()


def last_user_text(entry: dict) -> str:
    try:
        body = json.loads(entry["body"])
    except Exception:
        return ""
    for m in reversed(body.get("messages") or []):
        if m.get("role") == "user":
            return standin._text_of(m.get("content"))
    return ""


def has_marker(entry: dict, text: str) -> bool:
    return text in entry.get("body", "")


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

def sc_types(run: Run):
    """Have Claude Code write the mod API's type declarations next to the mod.

    It writes them only for a --plugin-dir folder it watches for changes, and
    it watches none under -p unless CLAUDE_CODE_PLUGIN_DIR_WATCH=1. The files
    are copied to out/types/ (they are Claude Code's own; do not commit them).
    """
    run.print_run("types", "[[script:plain]] hi", ["--output-format", "stream-json", "--verbose"],
                  env={"CLAUDE_CODE_PLUGIN_DIR_WATCH": "1"})
    src = run.mod / ".claude-plugin" / "types"
    if src.is_dir():
        shutil.copytree(src, run.out / "types")
    run.note("types written", files=sorted(str(p.relative_to(src)) for p in src.rglob("*") if p.is_file())
             if src.is_dir() else [])


def sc_print_mode(run: Run):
    """Q1: does a --plugin-dir mod load in a plain -p run? Q5 baseline."""
    run.print_run("print-text", "[[script:one-tool]] run the echo", ["--dangerously-skip-permissions"])
    run.print_run("print-stream", "[[script:plain]] say something",
                  ["--output-format", "stream-json", "--verbose", "--include-hook-events"])


def sc_stream_basic(run: Run):
    """Q2-Q4: a multi-turn stream-json session with tool calls, then resume."""
    s = run.stream("stream", ["--permission-mode", "bypassPermissions", "--replay-user-messages",
                              "--include-hook-events"])
    for prompt in ("[[script:two-rounds]] read a and b, then write c",
                   "[[script:one-tool]] now run the echo",
                   "[[script:big-output]] print a lot",
                   "[[script:plain]] thanks"):
        r = s.turn(prompt)
        run.note("turn-result", prompt=prompt, subtype=r and r.get("subtype"), is_error=r and r.get("is_error"))
    sid = s.session_id()
    run.note("session-id", sid=sid)
    s.send({"type": "control_request", "request_id": "ctx-1", "request": {"subtype": "get_context_usage"}})
    s.wait(lambda e: e.get("type") == "control_response", timeout=15)
    s.close()
    # Resume the same session in a new process.
    s2 = run.stream("resume", ["--resume", sid or "", "--permission-mode", "bypassPermissions"])
    r = s2.turn("[[script:one-tool]] after resume, run the echo again")
    run.note("turn-result", prompt="after resume", subtype=r and r.get("subtype"))
    run.note("resumed-session-id", sid=s2.session_id())
    s2.close()


def sc_steer_interrupt(run: Run):
    """Q4: input while a turn runs (a steer), and an interrupt."""
    s = run.stream("stream", ["--permission-mode", "bypassPermissions", "--replay-user-messages",
                              "--include-hook-events"])
    n0 = s.results()
    s.user("[[script:slow]] start the slow job")
    held = run.wait_request(lambda e: e.get("kind") == "main" and has_marker(e, "script:slow"), 30)
    run.note("slow request held", seq=held and held["seq"])
    time.sleep(0.5)
    s.user("[[script:plain]] steer: also mention the weather")
    run.note("steer sent while the first request is held")
    time.sleep(1.0)
    run.release("release")
    run.note("released first hold")
    nxt = run.wait_request(lambda e: e.get("kind") == "main" and held is not None and e["seq"] > held["seq"], 30)
    run.note("request after steer", seq=nxt and nxt["seq"], last_user=nxt and last_user_text(nxt)[:300])
    run.release("release2")
    s.wait_nth_result(n0 + 1, 60)
    time.sleep(1.0)
    run.note("results so far", n=s.results())
    # A steer while the turn's last step (a final answer, no tool call) runs.
    (run.out / "release").unlink(missing_ok=True)
    before = run.request_count()
    nf = s.results()
    s.user("[[script:slowfinal]] answer slowly")
    heldf = run.wait_request(lambda e: e["seq"] > before and e.get("kind") == "main", 30)
    run.note("slow final answer held", seq=heldf and heldf["seq"])
    time.sleep(0.5)
    s.user("[[script:plain]] steer during the final answer")
    run.note("steer sent while the final answer is held")
    time.sleep(1.0)
    run.release("release")
    s.wait_nth_result(nf + 1, 30)
    time.sleep(2.0)
    run.note("results after final-answer steer", n=s.results(), requests=run.request_count() - before)
    # Second turn: interrupt it while its request is held.
    (run.out / "release").unlink(missing_ok=True)
    (run.out / "release2").unlink(missing_ok=True)
    before = run.request_count()
    n1 = s.results()
    s.user("[[script:slow]] start another slow job")
    held2 = run.wait_request(lambda e: e["seq"] > before and e.get("kind") == "main", 30)
    run.note("second slow request held", seq=held2 and held2["seq"])
    time.sleep(0.5)
    s.send({"type": "control_request", "request_id": "int-1", "request": {"subtype": "interrupt"}})
    run.note("interrupt sent")
    res = s.wait_nth_result(n1 + 1, 30)
    run.note("result after interrupt", subtype=res and res.get("subtype"), is_error=res and res.get("is_error"))
    run.release("release")
    run.release("release2")
    time.sleep(0.5)
    r = s.turn("[[script:plain]] after the interrupt")
    run.note("turn after interrupt", subtype=r and r.get("subtype"))
    s.close()


def sc_compact(run: Run, mode: str, keep: str = "2", resume: bool = False):
    """Q1/Q2: a compaction through the mod's session.compact hook."""
    env = {"CCSPIKE_COMPACT": mode, "CCSPIKE_KEEP": keep}
    s = run.stream("stream", ["--permission-mode", "bypassPermissions", "--include-hook-events"], env)
    for prompt in ("[[script:two-rounds]] read a and b, then write c",
                   "[[script:one-tool]] run the echo",
                   "[[script:plain]] what did we do?"):
        s.turn(prompt)
    sid = s.session_id()
    before = run.request_count()
    r = s.turn("/compact keep the file names", timeout=60)
    run.note("compact-result", subtype=r and r.get("subtype"), result=r and str(r.get("result"))[:300],
             requests_during=run.request_count() - before)
    for prompt in ("[[script:one-tool]] after the compaction, run the echo",
                   "[[script:plain]] and answer once more"):
        r = s.turn(prompt)
        run.note("turn-result", prompt=prompt, subtype=r and r.get("subtype"))
    s.close()
    if resume:
        s2 = run.stream("resume", ["--resume", sid or "", "--permission-mode", "bypassPermissions"], env)
        s2.turn("[[script:plain]] after resume")
        s2.close()


def sc_surface(run: Run):
    """Q5: plan tools only (over MCP), built-ins off, own system prompt."""
    mcp = {"mcpServers": {"plan": {"type": "stdio", "command": "python3",
                                   "args": [str(HERE / "mcp_stub.py"), str(run.out / "mcp.log")]}}}
    common = ["--tools", "", "--strict-mcp-config", "--mcp-config", json.dumps(mcp),
              "--allowedTools", "mcp__plan__echo", "--permission-mode", "dontAsk",
              "--system-prompt", "You are the plan runner. Use only the plan's tools.",
              "--setting-sources", "", "--disable-slash-commands",
              "--output-format", "stream-json", "--verbose"]
    run.print_run("restricted", "[[script:mcp-echo]] call the plan tool", common)
    run.print_run("restricted-bare", "[[script:mcp-echo]] call the plan tool", common + ["--bare"])
    run.print_run("restricted-no-plugin", "[[script:mcp-echo]] call the plan tool", common, plugin=False)
    run.print_run("default-surface", "[[script:plain]] hello", ["--output-format", "stream-json", "--verbose"],
                  plugin=False)
    run.print_run("exclude-dynamic", "[[script:plain]] hello",
                  ["--exclude-dynamic-system-prompt-sections", "--output-format", "stream-json", "--verbose"],
                  plugin=False)


def sc_autocompact(run: Run, label: str, tokens: int, args: list[str], env: dict | None = None):
    """Q6: does a reply reporting `tokens` input tokens trigger compaction?"""
    s = run.stream(label, ["--permission-mode", "bypassPermissions", *args], env)
    # Some history first, so a compaction has turns to summarise.
    s.turn("[[script:one-tool]] warm up")
    s.turn("[[script:plain]] and again")
    s.turn(f"[[script:usage-{tokens}]] report a big context")
    before = run.request_count()
    r = s.turn("[[script:plain]] next turn", timeout=60)
    reqs = run.server.state.recorder.entries[before:]  # type: ignore[attr-defined]
    run.note("after-big-turn", tokens=tokens, args=args, env=env or {}, kinds=[e.get("kind") for e in reqs],
             subtype=r and r.get("subtype"), result=r and str(r.get("result"))[:200])
    s.close()


def sc_interactive(run: Run):
    """Q4: a person attaches to the session in a terminal."""
    s = run.stream("headless", ["--permission-mode", "bypassPermissions"])
    s.turn("[[script:one-tool]] headless turn one")
    sid = s.session_id()
    run.note("headless turn one done", sid=sid)
    # A person resumes the same session while the headless process is alive.
    tag = run.tag("person-while-alive")
    cmd = [str(run.claude), "--resume", sid or "", *run.base_args(tag)]
    before = run.request_count()
    term = Terminal(run, tag, cmd, run.env({"CCSPIKE_OUT": str(run.modout / tag)}))
    time.sleep(8)
    term.type("[[script:plain]] typed by a person while headless runs")
    time.sleep(0.5)
    term.key(b"\r")
    got = run.wait_request(lambda e: e["seq"] > before and has_marker(e, "typed by a person while"), 30)
    run.note("person request (headless alive)", seq=got and got["seq"],
             session_header=got and got["headers"].get("x-claude-code-session-id"))
    time.sleep(3)
    term.stop()
    r = s.turn("[[script:one-tool]] headless turn two, after the person")
    run.note("headless turn two", subtype=r and r.get("subtype"))
    s.close()
    # A person resumes after the headless process exited.
    tag = run.tag("person-after-exit")
    cmd = [str(run.claude), "--resume", sid or "", *run.base_args(tag)]
    before = run.request_count()
    term = Terminal(run, tag, cmd, run.env({"CCSPIKE_OUT": str(run.modout / tag)}))
    time.sleep(8)
    term.type("[[script:plain]] typed by a person after exit")
    time.sleep(0.5)
    term.key(b"\r")
    got = run.wait_request(lambda e: e["seq"] > before and has_marker(e, "typed by a person after"), 30)
    run.note("person request (after exit)", seq=got and got["seq"],
             session_header=got and got["headers"].get("x-claude-code-session-id"))
    time.sleep(3)
    term.stop()
    # And the headless side picks the session up again.
    s3 = run.stream("headless-again", ["--resume", sid or "", "--permission-mode", "bypassPermissions"])
    s3.turn("[[script:plain]] headless after the person")
    s3.close()


def sc_compact_plugin(run: Run):
    """Can the mod start a compaction itself ($.session.compact from turn.complete)?"""
    env = {"CCSPIKE_COMPACT": "own", "CCSPIKE_KEEP": "2", "CCSPIKE_PLUGIN_COMPACT": "1"}
    s = run.stream("stream", ["--permission-mode", "bypassPermissions"], env)
    for prompt in ("[[script:one-tool]] run the echo", "[[script:plain]] say something",
                   "[[script:compact-me]] ask for a compaction"):
        s.turn(prompt)
    time.sleep(3)
    s.turn("[[script:plain]] after the plugin's compaction")
    s.close()


def sc_surface_strip(run: Run):
    """Q5: the restricted surface again, with the mod removing what it can."""
    mcp = {"mcpServers": {"plan": {"type": "stdio", "command": "python3",
                                   "args": [str(HERE / "mcp_stub.py"), str(run.out / "mcp.log")]}}}
    common = ["--tools", "", "--strict-mcp-config", "--mcp-config", json.dumps(mcp),
              "--allowedTools", "mcp__plan__echo", "--permission-mode", "dontAsk",
              "--system-prompt", "You are the plan runner. Use only the plan's tools.",
              "--setting-sources", "", "--disable-slash-commands",
              "--output-format", "stream-json", "--verbose"]
    run.print_run("restricted-observe", "[[script:mcp-echo]] call the plan tool", common)
    run.print_run("restricted-strip", "[[script:mcp-echo]] call the plan tool", common,
                  env={"CCSPIKE_SURFACE": "strip"})
    run.print_run("default-strip", "[[script:plain]] hello", ["--output-format", "stream-json", "--verbose"],
                  env={"CCSPIKE_SURFACE": "strip"})


# ---------------------------------------------------------------------------
# Parity spikes: MCP tools/list_changed, a model switch from turn.step, and
# image and document blocks on stdin
# ---------------------------------------------------------------------------

PLAN_SYSTEM = "You are the plan runner. Use only the plan's tools."
ALLOW_ALL = "mcp__plan__echo,mcp__plan__retired,mcp__plan__fresh"


def plan_flags(mcp: dict, allowed: str) -> list[str]:
    """The flags the module's Claude Code host launches with (process.rs):
    MCP tools only, no settings files, refusals instead of questions."""
    return ["--tools", "", "--strict-mcp-config", "--mcp-config", json.dumps(mcp),
            "--setting-sources", "", "--permission-mode", "dontAsk", "--allowedTools", allowed,
            "--system-prompt", PLAN_SYSTEM]


def dynamic_mcp(run: Run, transport: str) -> tuple[dict, Path]:
    """Start mcp_dynamic.py for `transport` (stdio, http-get, http-noget or
    http-modern) and return the --mcp-config value and its control folder."""
    ctl = run.out / "mcp"
    ctl.mkdir(parents=True, exist_ok=True)
    script = str(HERE / "mcp_dynamic.py")
    if transport == "stdio":
        return {"mcpServers": {"plan": {"type": "stdio", "command": "python3",
                                       "args": [script, "--ctl", str(ctl)]}}}, ctl
    args = [sys.executable, script, "--ctl", str(ctl), "--http"]
    if transport in ("http-get", "http-modern"):
        args.append("--get")
    if transport == "http-modern":
        args += ["--protocol", "2026-07-28"]
    run.children.append(subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=open(ctl / "stderr.txt", "w")))
    port_file = ctl / "port"
    deadline = time.time() + 10
    while not port_file.exists() and time.time() < deadline:
        time.sleep(0.05)
    port = port_file.read_text().strip()
    return {"mcpServers": {"plan": {"type": "http", "url": f"http://127.0.0.1:{port}/mcp"}}}, ctl


def mcp_log(ctl: Path) -> list[dict]:
    try:
        return [json.loads(x) for x in (ctl / "mcp.log").read_text().splitlines() if x.strip()]
    except OSError:
        return []


def wait_listed(ctl: Path, state: int, timeout: float) -> dict | None:
    """Wait until the server has answered a tools/list in `state`."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for e in mcp_log(ctl):
            if e.get("kind") == "listed" and e.get("state") == state:
                return e
        time.sleep(0.1)
    return None


def change_list(run: Run, ctl: Path, state: int, wait: float = 15.0):
    """Change the server's list by its state file, then wait for a re-list."""
    t0 = time.time()
    (ctl / "state").write_text(str(state))
    got = wait_listed(ctl, state, wait)
    run.note("list changed by the state file", state=state, relisted=got is not None,
             relisted_after_s=got and round(got["t"] - t0, 3))


def note_turn(run: Run, label: str, r: dict | None):
    run.note("turn-result", label=label, subtype=r and r.get("subtype"), is_error=r and r.get("is_error"),
             result=r and str(r.get("result"))[:300], denials=r and r.get("permission_denials"))


def sc_mcp_between(run: Run, transport: str, allowed: str = ALLOW_ALL):
    """Spike 1: the tool list changes between two turns.

    Turn 1 calls `retired` (listed at start). Then the server switches to
    (echo, fresh) and notifies. Turn 2 calls `fresh`, turn 3 `retired` again."""
    mcp, ctl = dynamic_mcp(run, transport)
    s = run.stream("stream", plan_flags(mcp, allowed))
    note_turn(run, "retired before the change", s.turn("[[script:mcp-retired]] call the retired tool"))
    time.sleep(1.0)
    change_list(run, ctl, 1)
    time.sleep(1.0)
    note_turn(run, "fresh after the change", s.turn("[[script:mcp-fresh]] call the fresh tool"))
    note_turn(run, "retired after the change", s.turn("[[script:mcp-retired]] call the retired tool again"))
    s.close()


def sc_mcp_midturn(run: Run, transport: str):
    """Spike 1, mid-turn: the server changes its list inside a tool call (it
    notifies before that call's result), and the turn's next model request
    calls `fresh`. Turn 1 adds `fresh`; turn 2 runs the same plan, whose call
    switches the list back, so its call of `fresh` is to a removed tool."""
    mcp, ctl = dynamic_mcp(run, transport)
    s = run.stream("stream", plan_flags(mcp, ALLOW_ALL))
    note_turn(run, "switch in a call, then fresh (added)",
              s.turn("[[script:mcp-switch]] switch inside a call, then call fresh"))
    note_turn(run, "switch in a call, then fresh (removed)",
              s.turn("[[script:mcp-switch]] switch back inside a call, then call fresh"))
    s.close()


def sc_mcp_inflight(run: Run, transport: str):
    """Spike 1, mid-turn: the list changes while a model request is in
    flight (the stand-in holds it), and the held reply calls `fresh`. Turn 1
    adds `fresh` while held; turn 2 removes it while held."""
    mcp, ctl = dynamic_mcp(run, transport)
    s = run.stream("stream", plan_flags(mcp, ALLOW_ALL))
    for state, label in ((1, "fresh added while the request was held"),
                         (2, "fresh removed while the request was held")):
        (run.out / "release-held").unlink(missing_ok=True)
        before = run.request_count()
        n = s.results()
        s.user(f"[[script:mcp-held-fresh]] {label}")
        held = run.wait_request(lambda e: e["seq"] > before and e.get("kind") == "main", 30)
        run.note("request held", seq=held and held["seq"])
        change_list(run, ctl, state, wait=10)
        time.sleep(0.5)
        run.release("release-held")
        note_turn(run, label, s.wait_nth_result(n + 1, 60))
    s.close()


def sc_mcp_burst(run: Run, transport: str = "stdio"):
    """Spike 1: pairs of list changes in quick succession between turns
    (0.3 s, 0.6 s and 1.5 s apart), to time Claude Code's re-lists; then a
    turn calls `retired`, listed in the final state, to see whether the
    last change was taken."""
    mcp, ctl = dynamic_mcp(run, transport)
    s = run.stream("stream", plan_flags(mcp, ALLOW_ALL))
    note_turn(run, "first turn", s.turn("[[script:plain]] a first turn"))
    state = 0
    for gap in (0.3, 0.6, 1.5):
        t0 = time.time()
        state += 1
        (ctl / "state").write_text(str(state))
        time.sleep(gap)
        state += 1
        (ctl / "state").write_text(str(state))
        time.sleep(3.0)
        lists = [round(e["t"] - t0, 3) for e in mcp_log(ctl) if e.get("kind") == "listed" and e["t"] >= t0]
        run.note("burst", gap_s=gap, states=[state - 1, state], relisted_at_s=lists,
                 last_list_state=[e for e in mcp_log(ctl) if e.get("kind") == "listed"][-1].get("state"))
    note_turn(run, "retired after the bursts", s.turn("[[script:mcp-retired]] call the retired tool"))
    s.close()


# The model and effort the mod's turn.step hook sends, by turn (from 1) and
# step index (from 0). claude-opus-4-5 takes effort; claude-haiku-4-5 has a
# smaller window than the session's claude-haiku-5-5 (1,000,000).
STEP_RULES = [
    {"turn": 2, "index": 0, "model": "claude-opus-4-5", "effort": "high"},
    {"turn": 3, "index": 1, "model": "claude-opus-4-5", "effort": "low"},
    {"turn": 4, "index": 0, "model": "sonnet"},
    {"turn": 5, "index": 0, "model": "claude-haiku-4-5"},
    {"turn": 7, "index": 0, "model": "claude-haiku-4-5"},
    # Effort alone, on the session's model: on a step whose new input is tool
    # results, on a step with a prompt (step 1 then left alone), and a number.
    {"turn": 9, "index": 1, "effort": "high"},
    {"turn": 10, "index": 0, "effort": "low"},
    {"turn": 11, "index": 0, "effort": 4000},
]
STEP_PROMPTS = [
    "[[script:one-tool]] turn 1: no switch",
    "[[script:one-tool]] turn 2: step 0 on claude-opus-4-5 with effort high, step 1 left alone",
    "[[script:one-tool]] turn 3: step 0 left alone, step 1 on claude-opus-4-5 with effort low",
    "[[script:plain]] turn 4: the alias sonnet",
    "[[script:usage-170000]] turn 5: claude-haiku-4-5 reports 170000 input tokens",
    "[[script:plain]] turn 6: next turn, no switch",
    "[[script:usage-190000]] turn 7: claude-haiku-4-5 reports 190000 input tokens",
    "[[script:plain]] turn 8: next turn, no switch",
    "[[script:one-tool]] turn 9: step 1 (tool results) with effort high, model left alone",
    "[[script:one-tool]] turn 10: step 0 with effort low, step 1 left alone",
    "[[script:one-tool]] turn 11: step 0 with effort 4000, step 1 left alone",
]


def sc_step_model(run: Run):
    """Spike 2: the mod's turn.step hook sends some steps with another model
    and effort (STEP_RULES). After every turn the driver asks for the context
    usage Claude Code computes (get_context_usage) and keeps the answer."""
    env = {"CCSPIKE_STEP_RULES": json.dumps(STEP_RULES)}
    s = run.stream("stream", ["--permission-mode", "bypassPermissions"], env)
    for i, prompt in enumerate(STEP_PROMPTS, 1):
        before = run.request_count()
        r = s.turn(prompt)
        reqs = run.server.state.recorder.entries[before:]  # type: ignore[attr-defined]
        run.note("turn-result", turn=i, subtype=r and r.get("subtype"), kinds=[e.get("kind") for e in reqs],
                 model_usage=r and {k: {"contextWindow": v.get("contextWindow"), "inputTokens": v.get("inputTokens")}
                                    for k, v in (r.get("modelUsage") or {}).items()})
        rid = f"ctx-{i}"
        start = len(s.events)
        s.send({"type": "control_request", "request_id": rid, "request": {"subtype": "get_context_usage"}})
        ev = s.wait(lambda e: e.get("type") == "control_response"
                    and (e.get("response") or {}).get("request_id") == rid, timeout=15, start=start)
        (run.out / f"context-usage-{i}.json").write_text(json.dumps(ev, indent=1))
        resp = ((ev or {}).get("response") or {}).get("response") or {}
        run.note("context-usage", turn=i, **{k: resp.get(k) for k in (
            "model", "maxTokens", "rawMaxTokens", "totalTokens", "percentage", "autocompactSource",
            "isAutoCompactEnabled", "autoCompactThreshold")})
    s.close()


def png_bytes(width: int, height: int, rgb=(200, 30, 30)) -> bytes:
    """A valid PNG of one colour."""
    def chunk(kind: bytes, data: bytes) -> bytes:
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF))
    raw = (b"\x00" + bytes(rgb) * width) * height
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b""))


def bmp_bytes(width: int = 2, height: int = 2) -> bytes:
    """A valid 24-bit BMP of one colour, a format the Messages API does not take."""
    row = b"\x10\x20\xc0" * width
    row += b"\x00" * ((4 - len(row) % 4) % 4)
    pixels = row * height
    header = struct.pack("<2sIHHI", b"BM", 54 + len(pixels), 0, 0, 54)
    dib = struct.pack("<IiiHHIIiiII", 40, width, height, 1, 24, 0, len(pixels), 2835, 2835, 0, 0)
    return header + dib + pixels


def pdf_bytes(text: str) -> bytes:
    """A valid one-page PDF showing `text`."""
    stream = f"BT /F1 18 Tf 20 70 Td ({text}) Tj ET".encode()
    objects = [
        b"<</Type/Catalog/Pages 2 0 R>>",
        b"<</Type/Pages/Kids[3 0 R]/Count 1>>",
        b"<</Type/Page/Parent 2 0 R/MediaBox[0 0 300 144]/Contents 4 0 R"
        b"/Resources<</Font<</F1 5 0 R>>>>>>",
        b"<</Length %d>>\nstream\n" % len(stream) + stream + b"\nendstream",
        b"<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for i, body in enumerate(objects, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % i + body + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    for off in offsets:
        out += b"%010d 00000 n \n" % off
    out += b"trailer\n<</Size %d/Root 1 0 R>>\nstartxref\n%d\n%%%%EOF\n" % (len(objects) + 1, xref)
    return bytes(out)


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def image_block(data: bytes, media_type: str = "image/png") -> dict:
    return {"type": "image", "source": {"type": "base64", "media_type": media_type, "data": b64(data)}}


def document_block(data: bytes, media_type: str = "application/pdf") -> dict:
    return {"type": "document", "source": {"type": "base64", "media_type": media_type, "data": b64(data)}}


def text_block(text: str) -> dict:
    return {"type": "text", "text": text}


def media_flags(run: Run) -> list[str]:
    mcp = {"mcpServers": {"plan": {"type": "stdio", "command": "python3",
                                   "args": [str(HERE / "mcp_stub.py"), str(run.out / "mcp.log")]}}}
    return plan_flags(mcp, "mcp__plan__echo") + ["--replay-user-messages"]


def send_content(s: Stream, content) -> None:
    s.send({"type": "user", "message": {"role": "user", "content": content},
            "parent_tool_use_id": None, "session_id": ""})


def media_turn(run: Run, s: Stream, label: str, content, timeout: float = 60.0) -> dict | None:
    before = run.request_count()
    n = s.results()
    send_content(s, content)
    r = s.wait_nth_result(n + 1, timeout)
    run.note("media-turn", label=label, subtype=r and r.get("subtype"), is_error=r and r.get("is_error"),
             result=r and str(r.get("result"))[:400], requests=run.request_count() - before,
             alive=s.p.poll() is None)
    return r


def config_files(run: Run):
    """Note every file Claude Code left in its config folder, with sizes, to
    see whether media went anywhere but the session file."""
    run.note("config files", files=sorted(f"{p.relative_to(run.cfg)} ({p.stat().st_size} bytes)"
                                          for p in run.cfg.rglob("*") if p.is_file()))


def sc_media(run: Run):
    """Spike 3: stdin user lines whose content carries image and document
    blocks, in one session. What was sent is kept in out/media-sent.json."""
    cases = [
        ("image", [text_block("[[script:plain]] media: text and a PNG"), image_block(png_bytes(8, 8))]),
        ("document", [text_block("[[script:plain]] media: text and a PDF"),
                      document_block(pdf_bytes("ccspike pdf"))]),
        ("image-only", [image_block(png_bytes(8, 8, (30, 200, 30)))]),
        ("image-large", [text_block("[[script:plain]] media: a 2400x1800 PNG"),
                         image_block(png_bytes(2400, 1800, (30, 30, 200)))]),
        ("image-and-document", [text_block("[[script:plain]] media: both"),
                                image_block(png_bytes(8, 8, (200, 200, 30))),
                                document_block(pdf_bytes("second pdf"))]),
    ]
    s = run.stream("stream", media_flags(run))
    for label, content in cases:
        media_turn(run, s, label, content)
    note_turn(run, "plain after the media", s.turn("[[script:plain]] media: a plain turn after them"))
    (run.out / "media-sent.json").write_text(json.dumps(dict(cases)))
    s.close()
    config_files(run)


def sc_media_unsupported(run: Run):
    """Spike 3: blocks the Messages API does not take (or that are malformed),
    each in a process of its own, followed by a plain turn to see whether the
    process is still usable."""
    say = text_block("[[script:plain]] media: an unusual block")
    cases = [
        ("audio-block", [say, {"type": "audio", "source": {"type": "base64", "media_type": "audio/wav",
                                                            "data": b64(b"RIFF\x24\x00\x00\x00WAVE")}}]),
        ("image-bmp", [say, image_block(bmp_bytes(), "image/bmp")]),
        ("image-png-labelled-jpeg", [say, image_block(png_bytes(8, 8, (90, 90, 90)), "image/jpeg")]),
        ("image-bad-base64", [say, {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                                                 "data": "this is not base64!!"}}]),
        ("document-zip", [say, document_block(b"PK\x05\x06" + b"\x00" * 18, "application/zip")]),
        ("document-text-source", [say, {"type": "document", "source": {"type": "text", "media_type": "text/plain",
                                                                        "data": "a plain text document"}}]),
        ("image-url-source", [say, {"type": "image", "source": {"type": "url",
                                                                 "url": "https://example.invalid/ccspike.png"}}]),
    ]
    for label, content in cases:
        s = run.stream(label, media_flags(run))
        media_turn(run, s, label, content, timeout=40)
        if s.p.poll() is None:
            note_turn(run, f"plain after {label}", s.turn("[[script:plain]] media: a plain turn after it", 40))
        s.close()
    (run.out / "media-sent.json").write_text(json.dumps(dict(cases)))
    config_files(run)


def scenarios() -> dict:
    sc: dict = {
        "types": sc_types,
        "print-mode": sc_print_mode,
        "stream-basic": sc_stream_basic,
        "steer-interrupt": sc_steer_interrupt,
        "surface": sc_surface,
        "interactive": sc_interactive,
    }
    for mode in ("observe", "own", "own-built", "trim", "skip", "throw"):
        sc[f"compact-{mode}"] = (lambda m: lambda run: sc_compact(run, m, resume=m in ("observe", "own", "own-built")))(mode)
    sc["compactkeep6-own"] = lambda run: sc_compact(run, "own", keep="6", resume=True)
    sc["compactkeep6-own-built"] = lambda run: sc_compact(run, "own-built", keep="6", resume=True)
    sc["compactkeep0-own"] = lambda run: sc_compact(run, "own", keep="0", resume=True)
    sc["compactplugin"] = sc_compact_plugin
    sc["surfacestrip"] = sc_surface_strip
    for transport in ("stdio", "http-get", "http-noget"):
        sc[f"mcp-between-{transport}"] = (lambda t: lambda run: sc_mcp_between(run, t))(transport)
        sc[f"mcp-midturn-{transport}"] = (lambda t: lambda run: sc_mcp_midturn(run, t))(transport)
        sc[f"mcp-inflight-{transport}"] = (lambda t: lambda run: sc_mcp_inflight(run, t))(transport)
    sc["mcp-between-http-modern"] = lambda run: sc_mcp_between(run, "http-modern")
    # Permissions for a tool that arrives later: --allowedTools naming only the
    # tools listed at launch, or the whole server.
    sc["mcp-between-stdio-allow-launch"] = lambda run: sc_mcp_between(run, "stdio",
                                                                      "mcp__plan__echo,mcp__plan__retired")
    sc["mcp-between-stdio-allow-server"] = lambda run: sc_mcp_between(run, "stdio", "mcp__plan")
    sc["mcp-burst-stdio"] = sc_mcp_burst
    sc["stepmodel"] = sc_step_model
    sc["media"] = sc_media
    sc["media-unsupported"] = sc_media_unsupported
    # Auto-compaction points. Each run reports one context size, then sends
    # another prompt and records whether a compaction ran before it.
    auto = []
    for t in (60000, 64000, 66000, 66900, 67100, 68000, 70000, 90000):
        auto.append((f"auto-flag100k-{t}", t, ["--autocompact", "100k"], None))
    auto.append(("auto-env100k-66900", 66900, [], {"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "100000"}))
    auto.append(("auto-env100k-67100", 67100, [], {"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "100000"}))
    auto.append(("auto-settings100k-67100", 67100, ["--settings", json.dumps({"autoCompactWindow": 100000})], None))
    auto.append(("auto-flag100k-own-70000", 70000, ["--autocompact", "100k"], {"CCSPIKE_COMPACT": "own"}))
    auto.append(("auto-default-150000", 150000, [], None))
    auto.append(("auto-default-190000", 190000, [], None))
    auto.append(("auto-off-150000", 150000, ["--autocompact", "100k"], {"DISABLE_AUTO_COMPACT": "1"}))
    auto.append(("auto-allcompact-off-150000", 150000, ["--autocompact", "100k"], {"DISABLE_COMPACT": "1"}))
    auto.append(("auto-mod-skip-95000", 95000, ["--autocompact", "100k"], {"CCSPIKE_COMPACT": "skip"}))
    for name, t, args, env in auto:
        sc[name] = (lambda n, t, a, e: lambda run: sc_autocompact(run, n, t, a, e))(name, t, args, env)
    return sc


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--claude", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--only", nargs="*")
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    version = subprocess.run([str(a.claude), "--version"], capture_output=True, text=True).stdout.strip()
    print("claude --version:", version, flush=True)
    (a.out / "version.txt").write_text(version + "\n")
    sc = scenarios()
    names = [n for n in sc if not a.only or any(n.startswith(o) for o in a.only)]

    def one(name):
        run = Run(a.out, name, a.claude)
        try:
            sc[name](run)
            return name, "ok"
        except Exception:
            run.note("scenario-error", error=traceback.format_exc())
            return name, "error"
        finally:
            run.finish()

    with concurrent.futures.ThreadPoolExecutor(a.jobs) as ex:
        for name, status in ex.map(one, names):
            print(f"== {name}: {status}", flush=True)


if __name__ == "__main__":
    main()
