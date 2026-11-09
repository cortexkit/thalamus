#!/usr/bin/env python3
"""Measure Claude Code 2.1.318's compaction under the module's own launch, offline.

Each scenario starts the pinned Claude Code the way `claude_code/process.rs` does (the
same flags and the same environment built from nothing: stream-json both ways, `--tools ""`,
`--strict-mcp-config`, `--setting-sources ""`, the plan's system text from a file, an MCP
server named `thalamus` as the only tool source, `--permission-mode dontAsk`, our mod with
`--plugin-dir`, `--session-id`/`--resume`), plus `--debug-file`, against the scripted
stand-in Anthropic server of `probes/claude-code-spike/standin.py` on loopback. Only the
compaction switch (`DISABLE_COMPACT=1` today, or `DISABLE_AUTO_COMPACT=1`) and the odd
flag a question is about differ.

The mod is a copy of `claude-code-plugin/thalamus/` whose one refusing `session.compact`
line is replaced by `compaction_hook.mjs` (see that file for the answers it can give).

    compaction_probe.py --claude PATH --out DIR [--only PREFIX ...] [--jobs N]

Every scenario writes DIR/<scenario>/: the stdin lines and stdout events of each Claude
Code process (`<n>-<label>.stdin.jsonl`, `.stdout.jsonl`), its debug log, the requests the
stand-in received (`requests.jsonl`), the mod's records (`mod/`), the session files at the
end (`sessions/`), `notes.json`, and `summary.txt`, the readable digest the report quotes.
Nothing leaves the loopback interface; the API key is a dummy and every folder is new.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid
from http.server import ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(ROOT / "probes" / "claude-code-spike"))
import standin  # noqa: E402

MODEL = "claude-haiku-5-5"
DUMMY_KEY = "sk-ant-standin-dummy-key-0000000000000000"
# The character the host puts in front of a person's text that starts with `/`
# (`claude_code/stream/prompt_text.rs`, MARK).
MARK = "\ue000"
ECHO = "mcp__thalamus__echo"
MOD_SOURCE = ROOT / "claude-code-plugin" / "thalamus"
REFUSING_LINE = '  on("session.compact", () => ({ skip: NOT_COMPACTED }));'


def marker(ident: str, checkpoint: int) -> str:
    """The marker text the runner plans to send after `/compact`."""
    return f'<thalamus-marker id="{ident}" checkpoint="{checkpoint}"/>'


standin.PLANS.update({
    # One plan tool call over MCP, then the answer.
    "echo": [
        {"text": "Calling echo.", "tools": [{"name": ECHO, "input": {"text": "hi"}}]},
        {"text": "Echo said hi."},
    ],
    # A tool-calling step held until `release` exists in the stand-in's folder.
    "hold-tool": [
        {"text": "Working.", "hold": 60, "hold_file": "{out}/release",
         "tools": [{"name": ECHO, "input": {"text": "slow"}}]},
        {"text": "Finished after the tool."},
    ],
    # A final answer held until `release` exists.
    "hold-final": [{"text": "Final, slowly.", "hold": 60, "hold_file": "{out}/release"}],
    # The API refuses the request as too long.
    "ptl": [{"error": {"status": 400, "type": "invalid_request_error",
                       "message": "prompt is too long: 1200000 tokens > 1000000 maximum"}}],
})


class ProbeHandler(standin.Handler):
    """The spike's stand-in, plus scripted API errors and a light record (no bodies) for
    the long sessions of the cost scenarios."""

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n) if n else b""
        text = raw.decode("utf-8", "replace")
        path = self.path.split("?")[0]
        try:
            body = json.loads(text) if text else {}
        except json.JSONDecodeError:
            body = {}
        kind = standin.classify(body) if path.endswith("/v1/messages") else "other"
        light = getattr(self.server, "light", False)
        entry = {"method": "POST", "path": self.path, "kind": kind, "bytes": len(raw),
                 "messages": len(body.get("messages") or [])}
        if not light:
            entry.update(headers=self._headers(), body=text)
        seq = self.st.recorder.record(entry)
        if path.endswith("/count_tokens"):
            return self._send_json(200, {"input_tokens": max(1, len(text) // 4)})
        if not path.endswith("/v1/messages"):
            return self._send_json(404, {"type": "error", "error": {"type": "not_found_error", "message": "stand-in"}})
        step, _ = self.pick_step(body, kind)
        self.hold(step)
        if "error" in step:
            err = step["error"]
            return self._send_json(err["status"], {"type": "error", "error": {"type": err["type"],
                                                                               "message": err["message"]}})
        blocks = self.blocks_for(step, body, seq)
        stop = "tool_use" if any(b["type"] == "tool_use" for b in blocks) else "end_turn"
        usage = {"input_tokens": 1000, "output_tokens": 50, "cache_creation_input_tokens": 0,
                 "cache_read_input_tokens": 0}
        usage.update(step.get("usage", {}))
        msg_id = f"msg_standin_{seq:04d}"
        model = body.get("model", "standin")
        if body.get("stream"):
            self.stream(msg_id, model, blocks, stop, usage)
        else:
            self._send_json(200, {"id": msg_id, "type": "message", "role": "assistant", "model": model,
                                  "content": blocks, "stop_reason": stop, "stop_sequence": None, "usage": usage})


def start_standin(out: Path, config_dir: Path | None, cwd: Path, light: bool):
    out.mkdir(parents=True, exist_ok=True)
    srv = ThreadingHTTPServer(("127.0.0.1", 0), ProbeHandler)
    srv.daemon_threads = True
    srv.state = standin.State(out, config_dir, cwd)  # type: ignore[attr-defined]
    srv.light = light  # type: ignore[attr-defined]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, srv.server_address[1]


def build_mod(dest: Path):
    """Our mod with its refusing compaction line replaced by the probe's hook."""
    shutil.copytree(MOD_SOURCE, dest, ignore=shutil.ignore_patterns("test"))
    source = (dest / "hooks" / "thalamus.mjs").read_text()
    if source.count(REFUSING_LINE) != 1:
        raise SystemExit(f"thalamus.mjs no longer holds exactly one line {REFUSING_LINE!r}")
    hook, helpers = (HERE / "compaction_hook.mjs").read_text().split("// END OF HOOKS\n")
    source = source.replace(REFUSING_LINE, hook.rstrip("\n")) + "\n" + helpers
    (dest / "hooks" / "thalamus.mjs").write_text(source)


def cpu_seconds(pid: int) -> float | None:
    """User plus system CPU of `pid` and its waited-for children, from /proc."""
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except OSError:
        return None
    ticks = sum(int(fields[i]) for i in (11, 12, 13, 14))  # utime stime cutime cstime
    return ticks / os.sysconf("SC_CLK_TCK")


def rss_mib(pid: int) -> float | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    except OSError:
        return None
    return None


class Scenario:
    """One scenario: a session's private folder laid out as `process.rs` lays it out, a
    project folder, the mod, the MCP server and a stand-in."""

    def __init__(self, root: Path, name: str, claude: Path, light: bool = False, snapshots: bool = True):
        self.name, self.claude = name, claude
        self.dir = root / name
        if self.dir.exists():
            shutil.rmtree(self.dir)
        self.folder = self.dir / "session"
        self.home = self.folder / "home"
        self.config = self.folder / "config"
        self.project = self.dir / "project"
        self.out = self.dir / "out"
        self.modout = self.out / "mod"
        for d in (self.home / ".config", self.home / ".local/share", self.home / ".local/state",
                  self.home / ".cache", self.folder / "tmp", self.config, self.project, self.modout):
            d.mkdir(parents=True, exist_ok=True)
        self.mod = self.dir / "plugin"
        build_mod(self.mod)
        (self.folder / "system-prompt.txt").write_text("You are the plan runner. Use only the plan's tools.")
        mcp = {"mcpServers": {"thalamus": {"type": "stdio", "command": "python3",
                                           "args": [str(ROOT / "probes/claude-code-spike/mcp_stub.py"),
                                                    str(self.out / "mcp.log")]}}}
        (self.folder / "mcp-config.json").write_text(json.dumps(mcp))
        self.server, self.port = start_standin(self.out, self.config if snapshots else None, self.project, light)
        self.session = str(uuid.uuid4())
        self.count = 0
        self.notes: list[dict] = []

    def note(self, what: str, **kw):
        kw.update(what=what, t=round(time.time(), 3))
        self.notes.append(kw)
        print(f"[{self.name}] {what} {json.dumps({k: v for k, v in kw.items() if k not in ('what', 't')})[:400]}",
              flush=True)

    def args(self, resume: bool, extra: list[str], tag: str) -> list[str]:
        """`Spec::arguments` of `process.rs`, plus `--debug-file`."""
        a = ["-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
             "--tools", "", "--strict-mcp-config", "--setting-sources", "",
             "--mcp-config", str(self.folder / "mcp-config.json"),
             "--system-prompt-file", str(self.folder / "system-prompt.txt"),
             "--permission-mode", "dontAsk", "--plugin-dir", str(self.mod),
             "--allowedTools", "mcp__thalamus", "--model", MODEL,
             "--resume" if resume else "--session-id", self.session]
        return [*a, *extra, "--debug-file", str(self.out / f"{tag}.debug.log")]

    def env(self, compaction: str, extra: dict | None, tag: str) -> dict:
        """`process::environment` and `Spec::environment`, with `compaction` (the name of
        the switch to set to 1, or "" for none) in place of `DISABLE_COMPACT=1`."""
        e = {
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "HOME": str(self.home),
            "XDG_CONFIG_HOME": str(self.home / ".config"),
            "XDG_DATA_HOME": str(self.home / ".local/share"),
            "XDG_STATE_HOME": str(self.home / ".local/state"),
            "XDG_CACHE_HOME": str(self.home / ".cache"),
            "TMPDIR": str(self.folder / "tmp"),
            "CLAUDE_CONFIG_DIR": str(self.config),
            "THALAMUS_RUN_SELECTION": str(self.folder / "run-selection.json"),
            "CLAUDE_CODE_ELEGANT_MEADOW": "1",
            "DISABLE_AUTOUPDATER": "1",
            "DISABLE_TELEMETRY": "1",
            "DISABLE_ERROR_REPORTING": "1",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH": "1000000",
            "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{self.port}",
            "ANTHROPIC_API_KEY": DUMMY_KEY,
            "CCPROBE_OUT": str(self.modout / tag),
        }
        if compaction:
            e[compaction] = "1"
        e.update(extra or {})
        (self.modout / tag).mkdir(parents=True, exist_ok=True)
        return {k: v for k, v in e.items() if v is not None}

    def start(self, label: str, compaction: str = "DISABLE_AUTO_COMPACT", resume: bool = False,
              extra_args: list[str] | None = None, env: dict | None = None) -> "Proc":
        self.count += 1
        tag = f"{self.count:02d}-{label}"
        args = self.args(resume, extra_args or [], tag)
        environment = self.env(compaction, env, tag)
        self.note("start", tag=tag, compaction=compaction, resume=resume, extra_args=extra_args or [],
                  env=env or {})
        (self.out / f"{tag}.command.json").write_text(json.dumps(
            {"argv": [str(self.claude), *args], "env": environment, "cwd": str(self.project)}, indent=1))
        return Proc(self, tag, [str(self.claude), *args], environment)

    def requests(self) -> list[dict]:
        return list(self.server.state.recorder.entries)  # type: ignore[attr-defined]

    def wait_request(self, pred, timeout=60.0):
        return self.server.state.recorder.wait_for(pred, timeout)  # type: ignore[attr-defined]

    def release(self):
        (self.out / "release").write_text("go")

    def finish(self):
        dest = self.out / "sessions"
        proj = self.config / "projects"
        if proj.is_dir():
            for p in proj.rglob("*"):
                if p.is_file():
                    t = dest / p.relative_to(proj)
                    t.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(p, t)
        (self.out / "notes.json").write_text(json.dumps(self.notes, indent=1))
        self.server.shutdown()


class Proc:
    """One Claude Code process, driven over stream-json stdin."""

    def __init__(self, sc: Scenario, tag: str, cmd: list[str], env: dict):
        self.sc, self.tag = sc, tag
        self.events: list[dict] = []
        self.times: list[float] = []
        self.cond = threading.Condition()
        self.out_f = open(sc.out / f"{tag}.stdout.jsonl", "w")
        self.err_f = open(sc.out / f"{tag}.stderr.txt", "w")
        self.in_f = open(sc.out / f"{tag}.stdin.jsonl", "w")
        self.t0 = time.time()
        self.p = subprocess.Popen(cmd, cwd=sc.project, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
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
                ev = {"type": "_unparsed", "line": line[:2000]}
            now = time.time()
            self.out_f.write(json.dumps({"t": round(now - self.t0, 3), "event": ev}) + "\n")
            self.out_f.flush()
            with self.cond:
                self.events.append(ev)
                self.times.append(now)
                self.cond.notify_all()
        with self.cond:
            self.events.append({"type": "_eof"})
            self.times.append(time.time())
            self.cond.notify_all()

    def send(self, obj: dict, log: bool = True):
        line = json.dumps(obj)
        if log:
            shown = obj
            content = (obj.get("message") or {}).get("content")
            if isinstance(content, str) and len(content) > 2000:
                shown = json.loads(line)
                shown["message"]["content"] = f"{content[:200]}…({len(content)} chars)"
            self.in_f.write(json.dumps({"t": round(time.time() - self.t0, 3), "line": shown}) + "\n")
            self.in_f.flush()
        assert self.p.stdin
        self.p.stdin.write(line + "\n")
        self.p.stdin.flush()

    def user(self, text: str, log: bool = True) -> str:
        ident = str(uuid.uuid4())
        self.send({"type": "user", "message": {"role": "user", "content": text},
                   "parent_tool_use_id": None, "session_id": "", "uuid": ident}, log)
        return ident

    def results(self) -> int:
        with self.cond:
            return sum(1 for e in self.events if e.get("type") == "result")

    def wait(self, pred, timeout=60.0, start: int = 0) -> dict | None:
        deadline = time.time() + timeout
        with self.cond:
            while True:
                for ev in self.events[start:]:
                    if pred(ev):
                        return ev
                if any(e.get("type") == "_eof" for e in self.events[start:]):
                    return None
                left = deadline - time.time()
                if left <= 0:
                    return None
                self.cond.wait(left)

    def wait_results(self, n: int, timeout=60.0) -> dict | None:
        """The n-th `result` event, once it is out."""
        deadline = time.time() + timeout
        with self.cond:
            while True:
                found = [e for e in self.events if e.get("type") == "result"]
                if len(found) >= n:
                    return found[n - 1]
                if any(e.get("type") == "_eof" for e in self.events):
                    return None
                left = deadline - time.time()
                if left <= 0:
                    return None
                self.cond.wait(left)

    def turn(self, text: str, timeout=60.0, log: bool = True) -> dict | None:
        n = self.results()
        self.user(text, log)
        r = self.wait_results(n + 1, timeout)
        if log:
            self.sc.note("turn", tag=self.tag, prompt=text[:200], subtype=r and r.get("subtype"),
                         result=r and str(r.get("result"))[:300], terminal_reason=r and r.get("terminal_reason"))
        return r

    def control(self, request: dict, timeout=15.0) -> dict | None:
        ident = f"probe-{uuid.uuid4().hex[:8]}"
        start = len(self.events)
        self.send({"type": "control_request", "request_id": ident, "request": request})
        r = self.wait(lambda e: e.get("type") == "control_response"
                      and (e.get("response") or {}).get("request_id") == ident, timeout, start)
        self.sc.note("control", tag=self.tag, request=request, response=r)
        return r

    def cpu(self) -> float | None:
        return cpu_seconds(self.p.pid)

    def rss(self) -> float | None:
        return rss_mib(self.p.pid)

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
        self.sc.note("exit", tag=self.tag, code=code)
        self.out_f.close()
        self.err_f.close()
        self.in_f.close()
        return code


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

def history(p: Proc):
    """Two turns before a compaction: one plan tool call over MCP, one plain answer."""
    p.turn("[[script:echo]] call the echo tool")
    p.turn("[[script:plain]] answer plainly")


def compact(sc: Scenario, p: Proc, line: str, timeout=30.0) -> dict | None:
    before = len(sc.requests())
    r = p.turn(line, timeout)
    time.sleep(0.5)
    sc.note("compact-line", tag=p.tag, line=line, requests_during=[e.get("kind") for e in sc.requests()[before:]],
            subtype=r and r.get("subtype"), result=r and str(r.get("result"))[:300])
    return r


def sc_types(sc: Scenario):
    """The mod API's declarations, written by Claude Code next to a watched mod."""
    p = sc.start("types", env={"CLAUDE_CODE_PLUGIN_DIR_WATCH": "1"})
    p.turn("[[script:plain]] hi")
    time.sleep(3)
    p.close()
    src = sc.mod / ".claude-plugin" / "types"
    if src.is_dir():
        shutil.copytree(src, sc.out / "types")
    sc.note("types", files=sorted(str(f.relative_to(src)) for f in src.rglob("*") if f.is_file())
            if src.is_dir() else [])


def sc_q1_today(sc: Scenario):
    """Q1/Q2: `/compact` under today's DISABLE_COMPACT=1."""
    p = sc.start("today", compaction="DISABLE_COMPACT", env={"CCPROBE_RECORD": "full"})
    history(p)
    compact(sc, p, "/compact " + marker("today", 4))
    compact(sc, p, "/compact")
    p.turn("[[script:plain]] after the compaction line")
    p.close()


def sc_q1_auto(sc: Scenario):
    """Q1, Q3, Q4: `/compact <marker>` under DISABLE_AUTO_COMPACT=1, answered by the planned
    hook with the marker alone; two turns after it; then `--resume` and one more turn."""
    env = {"CCPROBE_RECORD": "full"}
    p = sc.start("auto", env=env)
    history(p)
    compact(sc, p, "/compact " + marker("m1", 4))
    p.turn("[[script:plain]] first prompt after the marker")
    p.turn("[[script:echo]] second prompt after the marker")
    p.close()
    p = sc.start("resume", resume=True, env=env)
    p.turn("[[script:plain]] first prompt after resume")
    p.close()


def sc_q1_twice(sc: Scenario):
    """Q3/Q4: two markers in a row, a turn between them, then `--resume`."""
    env = {"CCPROBE_RECORD": "full"}
    p = sc.start("auto", env=env)
    history(p)
    compact(sc, p, "/compact " + marker("m1", 4))
    p.turn("[[script:echo]] between the markers")
    compact(sc, p, "/compact " + marker("m2", 9))
    p.turn("[[script:plain]] after the second marker")
    p.close()
    p = sc.start("resume", resume=True, env=env)
    p.turn("[[script:plain]] after resume")
    p.close()


def sc_q1_disable_slash(sc: Scenario):
    """Q1: does `--disable-slash-commands` stop `/compact` (and other commands) on stdin?"""
    for compaction in ("DISABLE_AUTO_COMPACT", "DISABLE_COMPACT"):
        sc.session = str(uuid.uuid4())
        p = sc.start(f"noslash-{compaction}", compaction=compaction, extra_args=["--disable-slash-commands"],
                     env={"CCPROBE_RECORD": "full"})
        history(p)
        compact(sc, p, "/compact " + marker("noslash", 4))
        p.turn("/cost")
        p.turn("[[script:plain]] after")
        p.close()


def sc_q1_escape(sc: Scenario):
    """Q1: the host's escape. The marked line reaches the model as text; the same line
    without the mark is the command."""
    p = sc.start("escape", env={"CCPROBE_RECORD": "full"})
    history(p)
    compact(sc, p, MARK + "/compact " + marker("escaped", 4))
    compact(sc, p, "/compact " + marker("unescaped", 6))
    p.turn("[[script:plain]] after")
    p.close()


CONTROL_GUESSES = [
    {"subtype": "compact"},
    {"subtype": "compact", "instructions": marker("control", 4)},
    {"subtype": "local_command", "command": "/compact " + marker("control", 4)},
    {"subtype": "slash_command", "command": "/compact " + marker("control", 4)},
    {"subtype": "run_command", "command": "compact", "args": marker("control", 4)},
    {"subtype": "get_context_usage"},
]


def sc_q1_control(sc: Scenario):
    """Q1: a control_request that compacts? Each guess's answer is recorded."""
    p = sc.start("control", env={"CCPROBE_RECORD": "full"})
    history(p)
    for request in CONTROL_GUESSES:
        p.control(request)
    p.turn("[[script:plain]] after the control requests")
    p.close()


def sc_q1_plugin(sc: Scenario):
    """Q1: can the mod start a compaction itself (`$.session.compact` from turn.complete)?"""
    p = sc.start("plugin", env={"CCPROBE_PLUGIN_COMPACT": "1", "CCPROBE_RECORD": "full"})
    p.turn("[[script:plain]] first")
    time.sleep(3)
    p.turn("[[script:plain]] second")
    time.sleep(1)
    p.close()


HOOK_MODES = ["native", "skip", "throw", "empty-object", "messages-empty", "messages-string", "no-tooluses",
              "assistant-summary", "bad-handle", "string", "undefined"]


def sc_q2_mode(sc: Scenario, mode: str):
    """Q2: one hook answer for `/compact <marker>`, then one turn."""
    p = sc.start(mode, env={"CCPROBE_COMPACT": mode, "CCPROBE_RECORD": "full"})
    history(p)
    compact(sc, p, "/compact " + marker(mode, 4))
    p.turn("[[script:plain]] after the compaction line")
    p.close()


def sc_q2_inputs(sc: Scenario):
    """Q2: what `instructions` the hook gets for differently written `/compact` lines; the
    planned hook refuses each that is not exactly a marker."""
    p = sc.start("inputs", env={"CCPROBE_RECORD": "full"})
    history(p)
    for line in ("/compact", "/compact keep the file names", "/compact   " + marker("spaced", 4) + "  ",
                 "/compact " + marker("two-lines", 4) + "\nsecond line", "/compact\t" + marker("tab", 4),
                 "/compact " + marker("exact", 4)):
        compact(sc, p, line)
    p.turn("[[script:plain]] after")
    p.close()


def sc_q5_keep(sc: Scenario, mode: str):
    """Q5: the marker plus kept messages, a turn after, then `--resume` and one turn."""
    env = {"CCPROBE_COMPACT": mode, "CCPROBE_RECORD": "full"}
    p = sc.start("keep", env=env)
    p.turn("[[script:echo]] call the echo tool")
    p.turn("[[script:echo]] call the echo tool again")
    p.turn("[[script:plain]] answer plainly")
    compact(sc, p, "/compact " + marker("keep", 6))
    p.turn("[[script:plain]] after the compaction")
    p.close()
    p = sc.start("resume", resume=True, env=env)
    p.turn("[[script:plain]] after resume")
    p.close()


def sc_q6(sc: Scenario, plan: str):
    """Q6: `/compact <marker>` written while a turn's model request is held."""
    p = sc.start("during", env={"CCPROBE_RECORD": "full"})
    history(p)
    n = p.results()
    p.user(f"[[script:{plan}]] a long turn")
    held = sc.wait_request(lambda e: f"[[script:{plan}]]" in json.dumps(e.get("body", "")), 30)
    sc.note("held request", seq=held and held.get("seq"))
    start = len(p.events)
    p.user("/compact " + marker("during", 4))
    time.sleep(3)
    sc.note("events while held", events=[(e.get("type"), e.get("subtype")) for e in p.events[start:]])
    sc.release()
    r = p.wait_results(n + 1, 60)
    sc.note("first result after release", subtype=r and r.get("subtype"), result=r and str(r.get("result"))[:300])
    r2 = p.wait_results(n + 2, 20)
    sc.note("second result", subtype=r2 and r2.get("subtype"), result=r2 and str(r2.get("result"))[:300])
    p.turn("[[script:plain]] after")
    p.close()


def sc_q7(sc: Scenario, compaction: str, how: str, env: dict | None = None):
    """Q7: does Claude Code itself refuse or cut a request as the conversation grows?"""
    p = sc.start(how, compaction=compaction, env={"CCPROBE_RECORD": "full", **(env or {})})
    p.turn("[[script:plain]] warm up")
    if how.startswith("usage-"):
        p.turn(f"[[script:{how}]] report a large context")
    elif how == "bytes":
        filler = ("lorem ipsum dolor sit amet " * 170_000)[:4_400_000]
        p.turn("[[script:plain]] a large prompt: " + filler, timeout=120)
    elif how == "ptl":
        p.turn("[[script:ptl]] the API refuses this one", timeout=60)
    p.control({"subtype": "get_context_usage"})
    p.turn("[[script:plain]] the next turn", timeout=120)
    p.turn("[[script:plain]] and one more", timeout=120)
    p.close()


def sc_q7_gradual(sc: Scenario, compaction: str, turns: int = 30, chars: int = 160_000):
    """Q7: the history's bytes grow past the window (each prompt about 40,000 tokens by
    Claude Code's own estimate) while every response reports 1,000 input tokens."""
    p = sc.start("gradual", compaction=compaction, env={"CCPROBE_RECORD": "brief"})
    filler = ("lorem ipsum dolor sit amet " * (chars // 27 + 1))[:chars]
    for i in range(turns):
        before = len(sc.requests())
        r = p.turn(f"[[script:plain]] part {i}: " + filler, timeout=120, log=False)
        reqs = sc.requests()[before:]
        sc.note("gradual turn", turn=i, history_chars=(i + 1) * chars, terminal_reason=r and r.get("terminal_reason"),
                result=r and str(r.get("result"))[:80],
                requests=[(e.get("kind"), e.get("messages"), e.get("bytes")) for e in reqs])
        if r is None or r.get("terminal_reason") != "completed":
            break
    usage = p.control({"subtype": "get_context_usage"})
    sc.note("context usage", total=(((usage or {}).get("response") or {}).get("response") or {}).get("totalTokens"))
    p.close()


def sc_q7_then_compact(sc: Scenario):
    """Q7: once Claude Code refuses at its blocking limit, does `/compact <marker>` let the
    next turn go out?"""
    p = sc.start("blocked", env={"CCPROBE_RECORD": "brief"})
    p.turn("[[script:plain]] warm up")
    p.turn("[[script:usage-1200000]] report a large context")
    p.turn("[[script:plain]] refused?")
    compact(sc, p, "/compact " + marker("unblock", 6))
    p.control({"subtype": "get_context_usage"})
    p.turn("[[script:plain]] after the marker")
    p.close()


def sc_q8(sc: Scenario, messages: int):
    """Q8: the cost of one `/compact <marker>` round on a session of `messages` messages."""
    env = {"CCPROBE_RECORD": "brief"}
    p = sc.start("build", env=env)
    t0 = time.time()
    laps = []
    for i in range(messages // 2):
        p.turn(f"turn {i}: say something", log=False)
        if (i + 1) % 250 == 0:
            laps.append({"turns": i + 1, "seconds": round(time.time() - t0, 2), "cpu": p.cpu(), "rss_mib": p.rss()})
            sc.note("build", **laps[-1])
    p.close()
    files = list((sc.config / "projects").rglob("*.jsonl"))
    sc.note("session file", bytes=[f.stat().st_size for f in files],
            rows=[sum(1 for _ in f.open()) for f in files])

    def measured(p: Proc, label: str, line: str, timeout: float = 600):
        cpu0, t = p.cpu(), time.time()
        before = len(sc.requests())
        r = p.turn(line, timeout, log=True)
        wall = time.time() - t
        reqs = sc.requests()[before:]
        sc.note("measured", label=label, wall_s=round(wall, 3), cpu_s=round((p.cpu() or 0) - (cpu0 or 0), 3),
                rss_mib=p.rss(), requests=[(e.get("kind"), e.get("messages"), e.get("bytes")) for e in reqs],
                subtype=r and r.get("subtype"))

    # Repeats on forks of the built session (`--fork-session` copies it under a new id, so
    # each fork compacts the whole history), then once with Claude Code's own compaction.
    for label, fork_env in (("fork-1", env), ("fork-2", env), ("fork-3", env),
                            ("fork-native", {**env, "CCPROBE_COMPACT": "native"})):
        p = sc.start(label, resume=True, extra_args=["--fork-session"], env=fork_env)
        measured(p, f"{label}: first turn", "[[script:plain]] first on the fork")
        measured(p, f"{label}: /compact <marker>", "/compact " + marker(label, messages))
        measured(p, f"{label}: first turn after the compaction", "[[script:plain]] after the compaction")
        p.close()

    # A fresh process, as after a module restart: the first turn pays for loading the file.
    p = sc.start("resume-before", resume=True, env=env)
    measured(p, "first turn after resume, before compaction", "[[script:plain]] first after resume")
    measured(p, "a second turn, before compaction", "[[script:plain]] another")
    measured(p, "/compact <marker>", "/compact " + marker("cost", messages))
    measured(p, "first turn after the marker", "[[script:plain]] after the marker")
    measured(p, "second turn after the marker", "[[script:plain]] after the marker again")
    p.close()
    p = sc.start("resume-after", resume=True, env=env)
    measured(p, "first turn after resume, after compaction", "[[script:plain]] first after the second resume")
    p.close()
    files = list((sc.config / "projects").rglob("*.jsonl"))
    sc.note("session file at the end", bytes=[f.stat().st_size for f in files],
            rows=[sum(1 for _ in f.open()) for f in files])


def scenarios() -> dict:
    s = {
        "types": (sc_types, {}),
        "q1-today": (sc_q1_today, {}),
        "q1-auto": (sc_q1_auto, {}),
        "q1-twice": (sc_q1_twice, {}),
        "q1-disable-slash": (sc_q1_disable_slash, {}),
        "q1-escape": (sc_q1_escape, {}),
        "q1-control": (sc_q1_control, {}),
        "q1-plugin": (sc_q1_plugin, {}),
        "q2-inputs": (sc_q2_inputs, {}),
        "q6-tool": (lambda sc: sc_q6(sc, "hold-tool"), {}),
        "q6-final": (lambda sc: sc_q6(sc, "hold-final"), {}),
        "q8-500": (lambda sc: sc_q8(sc, 500), {"light": True, "snapshots": False}),
        "q8-5000": (lambda sc: sc_q8(sc, 5000), {"light": True, "snapshots": False}),
    }
    for mode in HOOK_MODES:
        s[f"q2-{mode}"] = ((lambda m: lambda sc: sc_q2_mode(sc, m))(mode), {})
    for mode in ("keep-handles:2", "keep-built:2", "handle-only:2", "keep-handles:6", "keep-built:6",
                 "handle-only:6", "keep-handles-edited:2"):
        s[f"q5-{mode.replace(':', '')}"] = ((lambda m: lambda sc: sc_q5_keep(sc, m))(mode), {})
    q7 = [("today", "DISABLE_COMPACT", None), ("auto", "DISABLE_AUTO_COMPACT", None)]
    for label, switch, env in q7:
        for how in ("usage-1200000", "usage-985000", "bytes", "ptl"):
            s[f"q7-{label}-{how}"] = ((lambda sw, h, e: lambda sc: sc_q7(sc, sw, h, e))(switch, how, env),
                                      {"snapshots": False})
    for usage in (960000, 975000, 976500, 977500, 979000, 981000):
        s[f"q7-scan-{usage}"] = ((lambda u: lambda sc: sc_q7(sc, "DISABLE_AUTO_COMPACT", f"usage-{u}"))(usage),
                                 {"snapshots": False})
    s["q7-auto-gradual"] = (lambda sc: sc_q7_gradual(sc, "DISABLE_AUTO_COMPACT"),
                            {"snapshots": False, "light": True})
    s["q7-today-gradual"] = (lambda sc: sc_q7_gradual(sc, "DISABLE_COMPACT"),
                             {"snapshots": False, "light": True})
    s["q7-auto-blocked-then-compact"] = (sc_q7_then_compact, {"snapshots": False})
    s["q7-today-maxctx-usage-250000"] = (
        lambda sc: sc_q7(sc, "DISABLE_COMPACT", "usage-250000", {"CLAUDE_CODE_MAX_CONTEXT_TOKENS": "200000"}),
        {"snapshots": False})
    return s


# ---------------------------------------------------------------------------
# Digest
# ---------------------------------------------------------------------------

def clip(value, n=240) -> str:
    s = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    s = s.replace("\n", "\\n")
    return s if len(s) <= n else f"{s[:n]}…({len(s)} chars)"


def short(ident) -> str:
    return ident[:8] if isinstance(ident, str) else str(ident)


def blocks_digest(content, n=200) -> str:
    if isinstance(content, str):
        return clip(content, n)
    parts = []
    for b in content or []:
        if not isinstance(b, dict):
            parts.append(clip(b, 60))
            continue
        t = b.get("type")
        cc = "+cc" if b.get("cache_control") else ""
        if t == "text":
            parts.append(f"text{cc}:{clip(b.get('text', ''), n)}")
        elif t == "tool_use":
            parts.append(f"tool_use{cc}:{b.get('id')}:{b.get('name')}:{clip(b.get('input'), 60)}")
        elif t == "tool_result":
            parts.append(f"tool_result{cc}:{b.get('tool_use_id')}:{clip(b.get('content'), 80)}")
        elif t == "thinking":
            parts.append(f"thinking{cc}:{clip(b.get('thinking'), 60)}")
        else:
            parts.append(f"{t}{cc}:{clip(b, 80)}")
    return "[" + " | ".join(parts) + "]"


def request_digest(entry: dict) -> list[str]:
    lines = [f"  request {entry.get('seq')} kind={entry.get('kind')} bytes={entry.get('bytes')} "
             f"messages={entry.get('messages')} path={entry.get('path')}"]
    try:
        body = json.loads(entry.get("body") or "{}")
    except json.JSONDecodeError:
        return lines + ["    (body not JSON)"]
    if not body:
        return lines
    system = body.get("system")
    if isinstance(system, list):
        lines.append("    system: " + " | ".join(clip(b.get("text", ""), 90) for b in system))
    tools = [t.get("name") for t in body.get("tools") or []]
    lines.append(f"    tools: {tools}")
    for i, m in enumerate(body.get("messages") or []):
        lines.append(f"    [{i}] {m.get('role')}: {blocks_digest(m.get('content'))}")
    return lines


def row_digest(row: dict) -> str:
    t = row.get("type")
    if t == "api-request":
        return (f"api-request id={short(row.get('id'))} base={short(row.get('base'))} keep={row.get('keep')} "
                f"tail={[short(h) for h in row.get('tail') or []]} querySource={row.get('querySource')}")
    if t == "api-request-blob":
        msg = row.get("message") or {}
        return f"api-request-blob hash={short(row.get('hash'))} {msg.get('role')}: {blocks_digest(msg.get('content'), 160)}"
    if t == "api-request-shape":
        return f"api-request-shape {short(row.get('shapeHash'))}"
    keys = ["subtype", "isCompactSummary", "isMeta", "isVisibleInTranscriptOnly", "isSidechain", "promptId"]
    flags = " ".join(f"{k}={row[k]}" for k in keys if k in row and row[k] not in (None, False))
    s = (f"{t} uuid={short(row.get('uuid'))} parent={short(row.get('parentUuid'))}"
         + (f" logicalParent={short(row.get('logicalParentUuid'))}" if "logicalParentUuid" in row else "")
         + (f" {flags}" if flags else ""))
    msg = row.get("message")
    if isinstance(msg, dict):
        s += f" {msg.get('role')}: {blocks_digest(msg.get('content'), 300)}"
        if msg.get("id"):
            s += f" msgid={msg.get('id')}"
    if row.get("content") is not None and t == "system":
        s += f" content={clip(row.get('content'), 300)}"
    if row.get("compactMetadata"):
        s += f" compactMetadata={clip(row['compactMetadata'], 600)}"
    if t == "attachment":
        s += f" attachment={clip(row.get('attachment'), 200)}"
    if t == "queue-operation":
        s += f" {row.get('operation')} {clip(row.get('content'), 120)}"
    return s


def event_digest(ev: dict) -> str:
    t, st = ev.get("type"), ev.get("subtype")
    if t == "system" and st == "init":
        return f"system/init session={ev.get('session_id')} tools={ev.get('tools')} plugins={clip(ev.get('plugins'), 120)}"
    if t == "system":
        rest = {k: v for k, v in ev.items() if k not in ("type", "subtype", "session_id", "uuid")}
        return f"system/{st} {clip(rest, 500)}"
    if t in ("user", "assistant"):
        msg = ev.get("message") or {}
        extra = " ".join(f"{k}={clip(ev[k], 80)}" for k in ("isReplay", "isSynthetic", "isCompactSummary",
                                                             "parent_tool_use_id") if ev.get(k) is not None)
        return f"{t}: {blocks_digest(msg.get('content'), 300)} {extra}"
    if t == "result":
        return (f"result/{st} result={clip(ev.get('result'), 300)} terminal_reason={ev.get('terminal_reason')} "
                f"is_error={ev.get('is_error')} num_turns={ev.get('num_turns')} errors={clip(ev.get('errors'), 200)}")
    if t == "control_response":
        return f"control_response {clip(ev.get('response'), 600)}"
    return f"{t}/{st} {clip(ev, 300)}"


DEBUG_PATTERN = re.compile(r"(?i)compact|slash|blocking|too long|hook failed|effectiveWindow|context window|"
                           r"autocompact|prompt_too_long|queued|enqueue|command\.run|control|refus|window=")
# Lines the pattern would catch that say nothing about the questions.
DEBUG_NOISE = re.compile(r"\.claude\.json|skills|plugin commands|STARTUP|/commands|run-selection")


def write_summary(sc_dir: Path, light: bool):
    out = sc_dir / "out"
    lines = [f"===== {sc_dir.name} ====="]
    notes = json.loads((out / "notes.json").read_text()) if (out / "notes.json").exists() else []
    lines.append("-- driver notes")
    lines += [f"  {clip({k: v for k, v in n.items() if k != 't'}, 900)}" for n in notes]
    for cmd in sorted(out.glob("*.command.json")):
        tag = cmd.name[: -len(".command.json")]
        c = json.loads(cmd.read_text())
        lines.append(f"-- process {tag}")
        lines.append("  argv: " + " ".join(json.dumps(a) if (" " in a or a == "") else a for a in c["argv"][1:]))
        switches = {k: v for k, v in c["env"].items() if "COMPACT" in k or k.startswith("CCPROBE")
                    or k == "CLAUDE_CODE_MAX_CONTEXT_TOKENS" or k == "CLAUDE_CODE_PLUGIN_DIR_WATCH"}
        lines.append(f"  env (besides process.rs's): {switches}")
        stdin = out / f"{tag}.stdin.jsonl"
        if stdin.exists():
            lines.append("  stdin:")
            lines += [f"    t={json.loads(x)['t']} {clip(json.loads(x)['line'], 400)}" for x in stdin.read_text().splitlines()]
        stdout = out / f"{tag}.stdout.jsonl"
        if stdout.exists():
            evs = [json.loads(x) for x in stdout.read_text().splitlines()]
            lines.append(f"  stdout ({len(evs)} events):")
            shown = evs if not light else [e for e in evs if e["event"].get("type") in ("result", "control_response")
                                           or e["event"].get("subtype") in ("compact_boundary", "status")][-40:]
            lines += [f"    t={e['t']} {event_digest(e['event'])}" for e in shown]
        debug = out / f"{tag}.debug.log"
        if debug.exists():
            hits = [x for x in debug.read_text(errors="replace").splitlines()
                    if DEBUG_PATTERN.search(x) and not DEBUG_NOISE.search(x)]
            lines.append(f"  debug log lines matching {DEBUG_PATTERN.pattern!r} ({len(hits)}):")
            lines += [f"    {clip(x, 400)}" for x in hits[:120]]
        stderr = out / f"{tag}.stderr.txt"
        if stderr.exists() and stderr.read_text().strip():
            lines.append(f"  stderr: {clip(stderr.read_text(), 800)}")
    mod = out / "mod"
    for f in sorted(mod.rglob("*.json")):
        lines.append(f"-- mod record {f.relative_to(mod)}")
        lines.append("  " + clip(json.loads(f.read_text()), 4000))
    req = out / "requests.jsonl"
    if req.exists():
        entries = [json.loads(x) for x in req.read_text().splitlines()]
        lines.append(f"-- requests ({len(entries)})")
        if light:
            lines += [f"  {e.get('seq')} {e.get('kind')} messages={e.get('messages')} bytes={e.get('bytes')}"
                      for e in entries[-12:]]
        else:
            for e in entries:
                lines += request_digest(e)
    if not light:
        for f in sorted((out / "sessions").rglob("*.jsonl")):
            rows = [json.loads(x) for x in f.read_text().splitlines() if x.strip()]
            lines.append(f"-- session file {f.relative_to(out / 'sessions')} ({len(rows)} rows)")
            lines += [f"  {i}: {row_digest(r)}" for i, r in enumerate(rows)]
    (sc_dir / "summary.txt").write_text("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--claude", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--only", nargs="*", default=[])
    ap.add_argument("--jobs", type=int, default=2)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    table = scenarios()
    names = [n for n in table if not a.only or any(n.startswith(p) for p in a.only)]
    # The cost scenarios run alone, after the others, so their timings are not shared.
    costly = [n for n in names if n.startswith("q8-")]
    rest = [n for n in names if n not in costly]

    def one(name):
        fn, opts = table[name]
        sc = Scenario(a.out, name, a.claude, **opts)
        try:
            fn(sc)
        except Exception:
            sc.note("scenario failed", error=traceback.format_exc())
        finally:
            sc.finish()
            write_summary(sc.dir, opts.get("light", False))
        return name

    with concurrent.futures.ThreadPoolExecutor(max_workers=a.jobs) as pool:
        for done in pool.map(one, rest):
            print(f"done {done}", flush=True)
    for name in costly:
        print(f"done {one(name)}", flush=True)
    with open(a.out / "summary-all.txt", "w") as f:
        for name in names:
            f.write((a.out / name / "summary.txt").read_text() + "\n")


if __name__ == "__main__":
    main()
