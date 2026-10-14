#!/usr/bin/env python3
"""Measure the installed Pi (1.1.0) in RPC mode without touching the operator's Pi.

Every Pi process gets a private HOME, agent directory, session directory and working
directory under one temporary root, and an environment built from scratch (no inherited
PI_*, provider keys or proxy variables). The only model is mock_provider.py on loopback;
nothing calls a real model service. The driver starts each Pi in its own process group,
stops it, deletes the scratch root and checks that the operator's ~/.pi/agent config files
were not modified.

Usage (write output outside the scratch root):
    python3 probes/pi/probe.py > /tmp/harness-pi-probe.log
    python3 probes/pi/probe.py --only process     # or sessions, tools, bridge

Each measurement prints one labelled line. Lines starting `CHECK` are assertions the
design relies on; the run exits non-zero listing every failed check, after cleanup.
"""
import argparse
import json
import os
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mock_provider  # noqa: E402
from mock_provider import Mock  # noqa: E402

HERE = Path(__file__).resolve().parent
OPERATOR_AGENT = Path.home() / ".pi" / "agent"
FAILED = []


def check(name, condition, detail=""):
    print("CHECK", name, "passed" if condition else "FAILED", detail, flush=True)
    if not condition:
        FAILED.append(name)


def say(label, *values):
    print(label, *[v if isinstance(v, str) else json.dumps(v, ensure_ascii=False) for v in values], flush=True)


def resolve_pi(explicit):
    """Use the managed release binary directly, as the harness module (ck-thalamus-harness)
    would when it launches one fixed Pi version: the ~/.local/bin/pi launcher re-resolves the
    current version on every start and exports PI_MANAGED_INSTALL_ROOT, and neither is wanted
    for a pinned launch."""
    if explicit:
        return Path(explicit)
    version = (OPERATOR_AGENT / "install" / "current-version").read_text().strip()
    return OPERATOR_AGENT / "install" / "releases" / version / "node_modules" / ".bin" / "pi"


def operator_fingerprint():
    """Names, sizes and mtimes of the operator's Pi config files: read as metadata only."""
    out = {}
    for name in ("settings.json", "models.json", "auth.json", "trust.json", "models-store.json"):
        path = OPERATOR_AGENT / name
        if path.exists():
            st = path.stat()
            out[name] = [st.st_size, st.st_mtime_ns]
    return out


# ---------------------------------------------------------------------------------------------
# Bridge stand-in: what the extension reaches over loopback HTTP with the launch bearer.


class Bridge(BaseHTTPRequestHandler):
    calls = []
    token = ""

    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0") or "0")) or b"{}")
        authorized = self.headers.get("Authorization") == "Bearer " + Bridge.token
        Bridge.calls.append({"path": self.path, "authorized": authorized, "body": body})
        raw = json.dumps({"decision": "allow" if authorized else "deny"}).encode()
        self.send_response(200 if authorized else 401)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


# ---------------------------------------------------------------------------------------------
# RPC client: strict LF framing on the byte stream (Unicode separators stay inside records).


class Rpc:
    def __init__(self, process, label):
        self.process = process
        self.label = label
        self.events = []
        self.responses = {}
        self.cond = threading.Condition()
        self.next_id = 0
        self.eof = False
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        buffer = b""
        stream = self.process.stdout
        while True:
            chunk = stream.read1(65536) if hasattr(stream, "read1") else stream.read(1)
            if not chunk:
                break
            buffer += chunk
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                line = line.rstrip(b"\r")
                if not line:
                    continue
                record = json.loads(line.decode("utf-8"))
                with self.cond:
                    if record.get("type") == "response" and record.get("id") is not None:
                        self.responses[record["id"]] = (time.monotonic(), record)
                    else:
                        self.events.append((time.monotonic(), record))
                    self.cond.notify_all()
        with self.cond:
            self.eof = True
            self.events.append((time.monotonic(), {"type": "__eof__"}))
            self.cond.notify_all()

    def send(self, command, timeout=15.0):
        self.next_id += 1
        rid = "%s-%d" % (self.label, self.next_id)
        command = dict(command, id=rid)
        sent = time.monotonic()
        self.process.stdin.write((json.dumps(command) + "\n").encode())
        self.process.stdin.flush()
        deadline = sent + timeout
        with self.cond:
            while rid not in self.responses:
                if self.eof:
                    raise EOFError("Pi closed stdout before answering %s" % command["type"])
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("no response to %s" % command["type"])
                self.cond.wait(remaining)
            at, record = self.responses[rid]
        record = dict(record)
        record["_elapsed_ms"] = round((at - sent) * 1000, 2)
        return record

    def mark(self):
        with self.cond:
            return len(self.events)

    def wait_event(self, predicate, since, timeout=15.0):
        deadline = time.monotonic() + timeout
        with self.cond:
            while True:
                for index in range(since, len(self.events)):
                    if predicate(self.events[index][1]):
                        return index, self.events[index]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None, None
                self.cond.wait(remaining)

    def wait_settled(self, since, timeout=20.0):
        return self.wait_event(lambda e: e.get("type") == "agent_settled", since, timeout)

    def types_since(self, since):
        with self.cond:
            return [e.get("type") for _, e in self.events[since:] if e.get("type") != "message_update"]


def text_of(message):
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def wire_tail(request, keep=6):
    """Non-system messages of a captured model request as (role, text) pairs."""
    out = []
    for m in request["body"].get("messages", []):
        if m.get("role") in ("system", "developer"):
            continue
        text = text_of(m)
        if m.get("tool_calls"):
            text = "tool_call:" + ",".join(c["function"]["name"] for c in m["tool_calls"])
        out.append([m.get("role"), text[:80]])
    return out[-keep:]


def requests_count():
    with Mock.lock:
        return len(Mock.requests)


def request_at(index):
    with Mock.lock:
        return Mock.requests[index]


# ---------------------------------------------------------------------------------------------
# Private Pi launch.


class Scratch:
    def __init__(self, pi_binary, provider_port, bridge_port, bridge_token):
        self.root = Path(tempfile.mkdtemp(prefix="thalamus-pi-probe-"))
        self.pi = pi_binary
        self.home = self.root / "home"
        self.agent = self.root / "agent"
        self.sessions = self.root / "sessions"
        self.work = self.root / "work"
        self.ext_log = self.root / "extension.log"
        for path in (self.home, self.agent, self.sessions, self.work):
            path.mkdir()
        self.extension = self.root / "extension.mjs"
        shutil.copyfile(HERE / "extension.mjs", self.extension)
        self.bridge_port = bridge_port
        self.bridge_token = bridge_token
        (self.agent / "models.json").write_text(json.dumps({"providers": {"probe": {
            "baseUrl": "http://127.0.0.1:%d/v1" % provider_port, "api": "openai-completions",
            "apiKey": "probe-fake-key",
            "models": [{"id": "probe", "name": "Probe", "contextWindow": 32768, "maxTokens": 1024,
                        "input": ["text"], "reasoning": False}]}}}))
        # Magic Context owns history in the target setup, so Pi's own compaction is off; retries
        # are off so a scripted failure ends the run instead of re-sending.
        (self.agent / "settings.json").write_text(json.dumps({
            "defaultProvider": "probe", "defaultModel": "probe",
            "compaction": {"enabled": False, "keepRecentTokens": 0}, "retry": {"enabled": False}}))

    def env(self, extra=None):
        node_dir = str(Path(shutil.which("node")).parent)
        env = {
            "PATH": node_dir + ":/usr/bin:/bin",
            "HOME": str(self.home),
            "TMPDIR": str(self.root),
            "LANG": "en_US.UTF-8",
            "PI_CODING_AGENT_DIR": str(self.agent),
            "PI_OFFLINE": "1",
            "PI_SKIP_VERSION_CHECK": "1",
            "PI_TELEMETRY": "0",
            "PROBE_EXT_LOG": str(self.ext_log),
            "PROBE_BRIDGE_URL": "http://127.0.0.1:%d" % self.bridge_port,
            "PROBE_BRIDGE_TOKEN": self.bridge_token,
        }
        env.update(extra or {})
        return env

    def args(self, session_id, extensions=None, extra=None):
        args = [str(self.pi), "--mode", "rpc", "--session-dir", str(self.sessions)]
        if session_id:
            args += ["--session-id", session_id]
        args += ["--no-extensions"]
        for path in extensions if extensions is not None else [self.extension]:
            args += ["--extension", str(path)]
        args += ["--no-skills", "--no-prompt-templates", "--no-context-files", "--no-mcp", "--no-approve",
                 "--offline", "--provider", "probe", "--model", "probe"]
        return args + (extra or [])

    def ext_entries(self):
        if not self.ext_log.exists():
            return []
        return [json.loads(line) for line in self.ext_log.read_text().splitlines() if line.strip()]


class Pi:
    """One owned Pi process in its own process group."""

    def __init__(self, scratch, label, session_id, extensions=None, env=None, extra=None):
        self.scratch = scratch
        self.label = label
        self.stderr_path = scratch.root / ("%s.stderr" % label)
        self.stderr = self.stderr_path.open("wb")
        self.argv = scratch.args(session_id, extensions, extra)
        self.started = time.monotonic()
        self.process = subprocess.Popen(self.argv, cwd=scratch.work, env=scratch.env(env), stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=self.stderr, start_new_session=True)
        self.rpc = Rpc(self.process, label)

    def ready(self):
        state = self.rpc.send({"type": "get_state"}, timeout=30)
        return round(time.monotonic() - self.started, 3), state

    def close_stdin(self, timeout=10):
        started = time.monotonic()
        try:
            self.process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            code = self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            code = "timeout"
        return code, round((time.monotonic() - started) * 1000, 1)

    def terminate(self, sig=signal.SIGTERM, timeout=10):
        started = time.monotonic()
        try:
            os.killpg(self.process.pid, sig)
        except ProcessLookupError:
            pass
        try:
            code = self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            code = "timeout"
        return code, round((time.monotonic() - started) * 1000, 1)

    def cleanup(self):
        if self.process.poll() is None:
            try:
                os.killpg(self.process.pid, signal.SIGTERM)
                self.process.wait(timeout=5)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                try:
                    os.killpg(self.process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                self.process.wait()
        self.stderr.close()

    def stderr_text(self):
        return self.stderr_path.read_text(errors="replace")[-3000:]


def long_tool_processes():
    """Processes running exactly the mock's long tool command (pid, pgid, ppid)."""
    out = subprocess.run(["ps", "-axo", "pid=,pgid=,ppid=,command="], capture_output=True, text=True).stdout
    found = []
    for line in out.splitlines():
        parts = line.split(None, 3)
        if len(parts) == 4 and parts[3].strip() == "sleep 41.731":
            found.append([int(parts[0]), int(parts[1]), int(parts[2])])
    return found


# ---------------------------------------------------------------------------------------------
# Phase 1: one session, every delivery/turn/bridge scenario in sequence.


def run_turn(pi, command, settle_timeout=20.0):
    """Send a prompt-like command, wait for agent_settled, return (response, event types, new requests)."""
    before = requests_count()
    mark = pi.rpc.mark()
    response = pi.rpc.send(command)
    index, _ = pi.rpc.wait_settled(mark, settle_timeout)
    return response, pi.rpc.types_since(mark), list(range(before, requests_count())), index is not None


def phase_sessions(scratch, sid):
    # The extension vetoes compaction in this process, to show the veto on a manual compact.
    pi = Pi(scratch, "p1", sid, env={"PROBE_CANCEL_COMPACT": "1"})
    try:
        ready, state = pi.ready()
        data = state.get("data", {})
        say("READY_SECONDS", ready)
        say("STATE", {k: data.get(k) for k in ("sessionId", "sessionFile", "isStreaming", "isCompacting",
                                              "steeringMode", "followUpMode", "autoCompactionEnabled",
                                              "messageCount", "pendingMessageCount")})
        say("PROCESS", {"pid": pi.process.pid, "pgid": os.getpgid(pi.process.pid), "argv": pi.argv[1:]})
        check("SESSION_ID_CHOSEN_BY_LAUNCHER", data.get("sessionId") == sid, data.get("sessionId"))
        check("SESSION_FILE_IN_PRIVATE_DIR", str(data.get("sessionFile", "")).startswith(str(scratch.sessions)),
              data.get("sessionFile"))
        check("AUTO_COMPACTION_OFF_FROM_SETTINGS", data.get("autoCompactionEnabled") is False)
        time.sleep(0.3)
        say("BRIDGE_CALLS", Bridge.calls)
        check("EXTENSION_REACHED_LOOPBACK_BRIDGE", any(c["authorized"] and c["body"].get("session_id") == sid
                                                      for c in Bridge.calls))

        # Normal turn and exact event order.
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "NORMAL_BYTES"})
        say("NORMAL_RESPONSE", response)
        say("NORMAL_EVENTS", types)
        check("NORMAL_ONE_MODEL_REQUEST", len(reqs) == 1 and settled, str(len(reqs)))
        say("NORMAL_WIRE", wire_tail(request_at(reqs[0])))
        state = pi.rpc.send({"type": "get_state"})["data"]
        check("IDLE_AFTER_SETTLED", state["isStreaming"] is False and state["pendingMessageCount"] == 0)

        # The same text again: Pi has no idempotency key, so it is a second turn.
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "NORMAL_BYTES"})
        messages = pi.rpc.send({"type": "get_messages"})["data"]["messages"]
        copies = sum(1 for m in messages if m.get("role") == "user" and text_of(m) == "NORMAL_BYTES")
        say("DUPLICATE_PROMPT", {"requests": len(reqs), "user_copies": copies})
        check("DUPLICATE_PROMPT_IS_A_SECOND_TURN", len(reqs) == 1 and copies == 2)
        say("MESSAGE_KEYS", sorted({k for m in messages for k in m.keys()}))

        busy_scenario(pi)
        idle_queue_scenario(pi)
        receipt_scenario(pi)
        notice_scenario(pi)
        transform_scenario(pi)
        fence_scenario(pi)
        gate_scenario(pi)
        interrupt_scenario(pi)
        failure_and_compaction_scenario(pi)

        entries = pi.rpc.send({"type": "get_entries"})["data"]
        say("ENTRY_TYPES", [[e["type"], e.get("id"), e.get("customType")] for e in entries["entries"]][:12])
        say("ENTRY_ID_SAMPLE", {"leafId": entries["leafId"], "count": len(entries["entries"])})
        first = entries["entries"][0]["id"]
        since = pi.rpc.send({"type": "get_entries", "since": first})["data"]["entries"]
        check("ENTRIES_SINCE_CURSOR", len(since) == len(entries["entries"]) - 1)
        missing = pi.rpc.send({"type": "get_entries", "since": "no-such-entry"})
        say("ENTRIES_SINCE_UNKNOWN", {k: missing.get(k) for k in ("success", "error")})

        # Leave a steer queued while idle, then close: is it kept anywhere across restart?
        stranded = pi.rpc.send({"type": "steer", "message": "STRANDED_BYTES"})
        say("STRANDED_STEER", stranded.get("data"), pi.rpc.send({"type": "get_state"})["data"]["pendingMessageCount"])
        code, elapsed = pi.close_stdin()
        say("STDIN_CLOSE_EXIT", {"code": code, "ms": elapsed})
        check("STDIN_CLOSE_EXITS_CLEANLY", code == 0, str(code))
        return entries
    finally:
        pi.cleanup()


def hold_turn(pi, message):
    """Start a turn whose first model request is held at the mock provider. Returns
    (event mark, model-request count before the prompt, prompt response, whether the held
    request arrived within 10 s)."""
    Mock.arrived.clear()
    Mock.release.clear()
    Mock.hold_next = True
    mark = pi.rpc.mark()
    before = requests_count()
    response = pi.rpc.send({"type": "prompt", "message": message})
    arrived = Mock.arrived.wait(10)
    return mark, before, response, arrived


def busy_scenario(pi):
    mark, before, response, arrived = hold_turn(pi, "TOOL_TURN BUSY_BYTES")
    say("BUSY_START", response.get("data"), arrived)
    no_behavior = pi.rpc.send({"type": "prompt", "message": "NO_BEHAVIOR_BYTES"})
    say("BUSY_PROMPT_WITHOUT_BEHAVIOR", {k: no_behavior.get(k) for k in ("success", "error")})
    check("BUSY_PROMPT_NEEDS_BEHAVIOR", no_behavior.get("success") is False)
    steer1 = pi.rpc.send({"type": "steer", "message": "STEER_BYTES"})
    steer2 = pi.rpc.send({"type": "steer", "message": "STEER_BYTES"})
    via_prompt = pi.rpc.send({"type": "prompt", "message": "PROMPT_STEER_BYTES", "streamingBehavior": "steer"})
    follow = pi.rpc.send({"type": "follow_up", "message": "QUEUE_BYTES"})
    notice = pi.rpc.send({"type": "prompt", "message": "/probe-notice BUSY_NOTICE_BYTES"})
    state = pi.rpc.send({"type": "get_state"})["data"]
    say("BUSY_DISPOSITIONS", {"steer": steer1.get("data"), "steer_again": steer2.get("data"),
                              "prompt_steer": via_prompt.get("data"), "follow_up": follow.get("data"),
                              "notice_command": notice.get("data"), "pending": state["pendingMessageCount"],
                              "isStreaming": state["isStreaming"]})
    queue_updates = [e for _, e in pi.rpc.events[mark:] if e.get("type") == "queue_update"]
    say("BUSY_QUEUE_UPDATE_LAST", queue_updates[-1] if queue_updates else None)
    Mock.release.set()
    # One settle closes the whole session-level run, including steering and follow-up work.
    index, _ = pi.rpc.wait_settled(mark, 30)
    time.sleep(0.3)
    reqs = list(range(before, requests_count()))
    say("BUSY_EVENTS", pi.rpc.types_since(mark))
    for n, r in enumerate(reqs):
        say("BUSY_WIRE_%d" % (n + 1), wire_tail(request_at(r), 9))
    texts = [[t for _, t in wire_tail(request_at(r), 50)] for r in reqs]
    first_with = lambda marker: next((n for n, t in enumerate(texts) if any(marker in x for x in t)), None)
    say("BUSY_FIRST_REQUEST_WITH", {m: first_with(m) for m in ("STEER_BYTES", "PROMPT_STEER_BYTES",
                                                                  "BUSY_NOTICE_BYTES", "QUEUE_BYTES")})
    check("STEER_ABSENT_FROM_HELD_REQUEST", not any("STEER_BYTES" in t for t in texts[0]))
    landed = False
    if len(reqs) > 1:
        tail = wire_tail(request_at(reqs[1]), 50)
        steer_pos = next((i for i, (r, t) in enumerate(tail) if r == "user" and t == "STEER_BYTES"), None)
        tool_pos = max((i for i, (r, _) in enumerate(tail) if r == "tool"), default=None)
        landed = steer_pos is not None and tool_pos is not None and tool_pos < steer_pos
    check("STEER_LANDS_ON_NEXT_REQUEST_AFTER_TOOL", landed)
    check("BUSY_SETTLED_ONCE", index is not None and pi.rpc.types_since(mark).count("agent_settled") == 1,
          str(pi.rpc.types_since(mark).count("agent_settled")))
    steer_copies = sum(t.count("STEER_BYTES") - t.count("PROMPT_STEER_BYTES") for t in [" ".join(texts[-1])])
    say("BUSY_DUPLICATE_STEER_COPIES_ON_LAST_REQUEST", steer_copies)

    # Steering mode "all": every queued steer joins the next request instead of one per request.
    pi.rpc.send({"type": "set_steering_mode", "mode": "all"})
    mark, before, response, arrived = hold_turn(pi, "TOOL_TURN BUSY_ALL_BYTES")
    pi.rpc.send({"type": "steer", "message": "ALL_STEER_A"})
    pi.rpc.send({"type": "prompt", "message": "/probe-notice ALL_NOTICE_B"})
    Mock.release.set()
    pi.rpc.wait_settled(mark, 30)
    reqs = list(range(before, requests_count()))
    for n, r in enumerate(reqs):
        say("BUSY_ALL_WIRE_%d" % (n + 1), wire_tail(request_at(r), 5))
    second = [t for _, t in wire_tail(request_at(reqs[1]), 50)] if len(reqs) > 1 else []
    check("STEERING_MODE_ALL_JOINS_ONE_REQUEST", len(reqs) == 2 and second[-2:] == ["ALL_STEER_A", "ALL_NOTICE_B"],
          str(len(reqs)))
    pi.rpc.send({"type": "set_steering_mode", "mode": "one-at-a-time"})


def idle_queue_scenario(pi):
    """Steer and follow-up sent while idle: RPC accepts them, but does anything run?"""
    before = requests_count()
    mark = pi.rpc.mark()
    steer = pi.rpc.send({"type": "steer", "message": "IDLE_STEER_BYTES"})
    follow = pi.rpc.send({"type": "follow_up", "message": "IDLE_FOLLOW_BYTES"})
    time.sleep(2.0)
    state = pi.rpc.send({"type": "get_state"})["data"]
    say("IDLE_QUEUE", {"steer": steer.get("data"), "follow_up": follow.get("data"),
                       "requests_in_2s": requests_count() - before, "isStreaming": state["isStreaming"],
                       "pending": state["pendingMessageCount"], "events": pi.rpc.types_since(mark)})
    check("IDLE_STEER_STARTS_NO_TURN", requests_count() == before and state["pendingMessageCount"] == 2)
    response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "AFTER_IDLE_BYTES"})
    for n, r in enumerate(reqs):
        say("IDLE_THEN_PROMPT_WIRE_%d" % (n + 1), wire_tail(request_at(r), 6))

    # One command for both states: prompt + streamingBehavior starts a turn when idle and queues
    # when busy. Pi decides internally, so the harness module (the RPC client that launches Pi)
    # never acts on a stale idle/busy reading of its own.
    for behavior in ("steer", "followUp"):
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "IDLE_%s_PROMPT" % behavior.upper(),
                                                       "streamingBehavior": behavior})
        say("IDLE_PROMPT_WITH_BEHAVIOR_" + behavior.upper(), {"response": response.get("data"), "requests": len(reqs),
                                                              "settled": settled})
        check("IDLE_PROMPT_WITH_%s_STARTS_TURN" % behavior.upper(),
              response.get("data", {}).get("disposition") == "started" and len(reqs) == 1 and settled)


def receipt_scenario(pi):
    """A steer that lands mid-run, followed by an extension-written receipt entry."""
    mark, before, response, arrived = hold_turn(pi, "TOOL_TURN RECEIPT_TURN")
    cursor = pi.rpc.send({"type": "get_entries"})["data"]["leafId"]
    pi.rpc.send({"type": "prompt", "message": "RECEIPT_PROBE_BYTES", "streamingBehavior": "steer"})
    Mock.release.set()
    pi.rpc.wait_settled(mark, 20)
    after = pi.rpc.send({"type": "get_entries", "since": cursor})["data"]["entries"]
    shape = [[e["type"], e["id"], e.get("parentId"), e.get("customType"),
              (e.get("message") or {}).get("role"), text_of(e.get("message") or {})[:30]] for e in after]
    say("RECEIPT_ENTRIES_SINCE_CURSOR", shape)
    landed = [e for e in after if e["type"] == "message" and text_of(e["message"]) == "RECEIPT_PROBE_BYTES"]
    receipts = [e for e in after if e["type"] == "custom" and e.get("customType") == "thalamus-receipt"]
    # Measured trap: a receipt appended from message_end is persisted BEFORE the message it names
    # (the message's parentId is the receipt), so a crash between the two leaves a receipt for a
    # message that never landed. A receipt therefore cannot be written from message_end.
    check("RECEIPT_FROM_MESSAGE_END_PRECEDES_MESSAGE", len(landed) == 1 and len(receipts) == 1
          and landed[0].get("parentId") == receipts[0]["id"])


def notice_scenario(pi):
    response, types, reqs, settled = run_turn(pi, {"type": "prompt",
                                                   "message": "/probe-notice IDLE_NOTICE_BYTES\nUnicode: café 🧭"})
    say("NOTICE_IDLE", {"response": response.get("data"), "requests": len(reqs), "settled": settled, "events": types})
    if reqs:
        say("NOTICE_IDLE_WIRE", wire_tail(request_at(reqs[0]), 3))
    check("NOTICE_COMMAND_STARTS_A_TURN_WHEN_IDLE", settled and len(reqs) == 1)
    entries = pi.rpc.send({"type": "get_entries"})["data"]["entries"]
    custom = [e for e in entries if e["type"] == "custom_message"]
    say("NOTICE_ENTRY", custom[-1] if custom else None)
    check("NOTICE_STORED_AS_CUSTOM_MESSAGE_ENTRY", bool(custom) and custom[-1].get("customType") == "thalamus-notice"
          and custom[-1].get("content") == "IDLE_NOTICE_BYTES\nUnicode: café 🧭")
    messages = pi.rpc.send({"type": "get_messages"})["data"]["messages"]
    say("NOTICE_MESSAGE_ROLES_TAIL", [m.get("role") + (":" + m["customType"] if m.get("customType") else "")
                                      for m in messages[-3:]])
    on_wire = reqs and any(r == "user" and t.startswith("IDLE_NOTICE_BYTES") for r, t in wire_tail(request_at(reqs[0]), 3))
    check("NOTICE_IS_USER_ROLE_ON_WIRE", bool(on_wire))

    before = requests_count()
    quiet = pi.rpc.send({"type": "prompt", "message": "/probe-notice-quiet QUIET_NOTICE_BYTES"})
    time.sleep(1.5)
    say("NOTICE_QUIET", {"response": quiet.get("data"), "requests_in_1_5s": requests_count() - before})
    check("QUIET_NOTICE_STARTS_NO_TURN", requests_count() == before)
    response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "AFTER_QUIET_BYTES"})
    say("NOTICE_QUIET_NEXT_WIRE", wire_tail(request_at(reqs[0]), 3))


def transform_scenario(pi):
    for mode in ("REWRITE_INPLACE", "REWRITE_RETURN"):
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": mode + " HISTORY_BYTES"})
        wire = [t for r, t in wire_tail(request_at(reqs[0]), 50) if r == "user"]
        messages = pi.rpc.send({"type": "get_messages"})["data"]["messages"]
        stored = [text_of(m) for m in messages if m.get("role") == "user" and mode in text_of(m)]
        say(mode, {"wire_newest_user": wire[-1], "stored": stored})
        check(mode + "_CHANGES_WIRE_ONLY", wire[-1] == mode + " WIRE_BYTES" and stored == [mode + " HISTORY_BYTES"])


def fence_scenario(pi):
    """Can an extension refuse a model send? Throwing, aborting, and a slow handler."""
    for marker in ("THROW_CONTEXT", "THROW_BPR", "ABORT_CONTEXT", "ABORT_BPR"):
        mark = pi.rpc.mark()
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": marker + " FENCE_BYTES"})
        errors = [e for _, e in pi.rpc.events[mark:] if e.get("type") == "extension_error"]
        ends = [e for _, e in pi.rpc.events[mark:] if e.get("type") == "agent_settled"]
        messages = pi.rpc.send({"type": "get_messages"})["data"]["messages"]
        last = messages[-1] if messages else {}
        say("FENCE_" + marker, {"requests_reaching_provider": len(reqs), "settled": settled,
                                "extension_errors": [{k: e.get(k) for k in ("event", "error")} for e in errors],
                                "agent_settled": ends[-1] if ends else None,
                                "last_message": {"role": last.get("role"), "stopReason": last.get("stopReason"),
                                                 "errorMessage": last.get("errorMessage")},
                                "events": types})
        if marker == "ABORT_CONTEXT":
            check("ABORT_IN_CONTEXT_BLOCKS_PROVIDER_REQUEST", len(reqs) == 0 and settled)
        elif marker == "ABORT_BPR":
            check("ABORT_IN_BEFORE_PROVIDER_REQUEST_BLOCKS_SEND", len(reqs) == 0 and settled)
        else:
            # Hosts fail open: a throwing handler is reported and the request still goes out.
            check(marker + "_FAILS_OPEN", len(reqs) == 1 and len(errors) == 1)
    started = time.monotonic()
    mark = pi.rpc.mark()
    before = requests_count()
    pi.rpc.send({"type": "prompt", "message": "SLOW_CONTEXT FENCE_BYTES"})
    while requests_count() == before and time.monotonic() - started < 15:
        time.sleep(0.02)
    waited = round(time.monotonic() - started, 2)
    pi.rpc.wait_settled(mark, 20)
    say("SLOW_CONTEXT_REQUEST_AFTER_SECONDS", waited)
    check("CONTEXT_HANDLER_IS_AWAITED_WITHOUT_SHORT_DEADLINE", waited >= 2.4)


def gate_scenario(pi):
    response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "TOOL_TURN GATE_DENY"})
    tool_events = [e for _, e in pi.rpc.events if e.get("type") == "tool_execution_end"]
    say("GATE_TOOL_END", tool_events[-1] if tool_events else None)
    tail = wire_tail(request_at(reqs[-1]), 3) if len(reqs) > 1 else []
    say("GATE_WIRE", tail)
    check("TOOL_CALL_BLOCK_REFUSES_EXECUTION", bool(tool_events) and tool_events[-1].get("isError") is True
          and any(r == "tool" and "PROBE_GATE_DENIED" in t for r, t in tail)
          and not any("PROBE_GATE" == t for r, t in tail))


def interrupt_scenario(pi):
    mark, before, response, arrived = hold_turn(pi, "HOLD_ABORT_BYTES")
    sent = time.monotonic()
    aborted = pi.rpc.send({"type": "abort"})
    abort_ms = round((time.monotonic() - sent) * 1000, 2)
    Mock.release.set()
    pi.rpc.wait_settled(mark, 10)
    settled = [e for _, e in pi.rpc.events[mark:] if e.get("type") == "agent_settled"]
    state = pi.rpc.send({"type": "get_state"})["data"]
    messages = pi.rpc.send({"type": "get_messages"})["data"]["messages"]
    say("INTERRUPT", {"abort_response": {k: aborted.get(k) for k in ("success", "error")}, "abort_ms": abort_ms,
                      "events": pi.rpc.types_since(mark), "agent_settled": settled[-1] if settled else None,
                      "isStreaming": state["isStreaming"], "last_stop": messages[-1].get("stopReason")})
    check("ABORT_SETTLES_ABORTED", bool(settled) and settled[-1].get("aborted") is True and not state["isStreaming"])

    # A follow-up queued before abort: the docs say queued messages continue unless cleared.
    mark, before, response, arrived = hold_turn(pi, "HOLD_ABORT_FOLLOW_BYTES")
    pi.rpc.send({"type": "follow_up", "message": "AFTER_ABORT_FOLLOW_BYTES"})
    pi.rpc.send({"type": "abort"})
    Mock.release.set()
    time.sleep(2.0)
    texts = [" ".join(t for _, t in wire_tail(request_at(r), 50)) for r in range(before, requests_count())]
    state = pi.rpc.send({"type": "get_state"})["data"]
    say("INTERRUPT_WITH_FOLLOW_UP", {"requests": len(texts), "follow_up_sent": any("AFTER_ABORT_FOLLOW" in t for t in texts),
                                     "pending": state["pendingMessageCount"], "events": pi.rpc.types_since(mark)})
    cleared = pi.rpc.send({"type": "clear_queue"})
    say("CLEAR_QUEUE_AFTER", cleared.get("data"))


def failure_and_compaction_scenario(pi):
    response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "FAIL_BYTES"})
    messages = pi.rpc.send({"type": "get_messages"})["data"]["messages"]
    say("PROVIDER_FAILURE", {"events": types, "requests": len(reqs), "last_stop": messages[-1].get("stopReason"),
                             "error": (messages[-1].get("errorMessage") or "")[:80]})
    check("PROVIDER_FAILURE_SETTLES_WITH_ERROR", settled and messages[-1].get("stopReason") == "error")
    mark = pi.rpc.mark()
    response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "OVERFLOW_BYTES"})
    compact_logged = [e for e in pi.scratch.ext_entries() if e["kind"] == "session_before_compact"]
    say("OVERFLOW_WITH_COMPACTION_OFF", {"events": types, "requests": len(reqs),
                                         "session_before_compact_calls": len(compact_logged)})
    check("NO_AUTO_COMPACTION_WHEN_DISABLED", "compaction_start" not in types and not compact_logged)
    manual = pi.rpc.send({"type": "compact"}, timeout=20)
    compact_logged = [e for e in pi.scratch.ext_entries() if e["kind"] == "session_before_compact"]
    say("MANUAL_COMPACT_WITH_VETO", {"response": {k: manual.get(k) for k in ("success", "error")},
                                     "session_before_compact_calls": len(compact_logged),
                                     "requests_after": requests_count() - reqs[-1] - 1 if reqs else None})
    check("MANUAL_COMPACT_VETOED_BY_EXTENSION", manual.get("success") is False and len(compact_logged) == 1)


# ---------------------------------------------------------------------------------------------
# Phase 2: restart with the same session id.


def phase_restart(scratch, sid, before_entries):
    pi = Pi(scratch, "p2", sid)
    try:
        ready, state = pi.ready()
        data = state["data"]
        entries = pi.rpc.send({"type": "get_entries"})["data"]["entries"]
        old_ids = [e["id"] for e in before_entries["entries"]]
        new_ids = [e["id"] for e in entries]
        say("RESTART", {"ready_seconds": ready, "sessionId": data["sessionId"], "sessionFile": data["sessionFile"],
                        "messageCount": data["messageCount"], "pending": data["pendingMessageCount"],
                        "entries_before_close": len(old_ids), "entries_after_restart": len(new_ids)})
        check("RESTART_KEEPS_SESSION_ID", data["sessionId"] == sid)
        check("RESTART_KEEPS_ENTRY_IDS", new_ids[:len(old_ids)] == old_ids, "prefix of %d ids" % len(old_ids))
        starts = [e for e in scratch.ext_entries() if e["kind"] == "session_start"]
        say("RESTART_SESSION_START_REASONS", [e["reason"] for e in starts])
        stranded = any("STRANDED_BYTES" in json.dumps(e) for e in entries)
        check("QUEUED_STEER_DOES_NOT_SURVIVE_RESTART", not stranded and data["pendingMessageCount"] == 0)
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "AFTER_RESTART_BYTES"})
        say("AFTER_RESTART_WIRE", wire_tail(request_at(reqs[0]), 4))
        check("RESUMED_HISTORY_SENT_AFTER_RESTART", any("NORMAL_BYTES" == t for _, t in wire_tail(request_at(reqs[0]), 200)))
        code, elapsed = pi.close_stdin()
        say("RESTART_CLOSE", {"code": code, "ms": elapsed})
    finally:
        pi.cleanup()


# ---------------------------------------------------------------------------------------------
# Phase 3: stopping Pi while a tool child runs. Pi spawns bash tools detached (own group).


def phase_process(scratch):
    results = {}
    for how in ("SIGTERM", "STDIN_CLOSE", "SIGKILL"):
        sid = "thalamus-probe-proc-" + how.lower().replace("_", "-")
        pi = Pi(scratch, "proc-" + how.lower(), sid)
        survivors = []
        try:
            pi.ready()
            mark = pi.rpc.mark()
            pi.rpc.send({"type": "prompt", "message": "TOOL_TURN LONG_TOOL"})
            pi.rpc.wait_event(lambda e: e.get("type") == "tool_execution_start", mark, 15)
            time.sleep(0.5)
            children = long_tool_processes()
            pi_pgid = os.getpgid(pi.process.pid)
            if how == "SIGTERM":
                code, elapsed = pi.terminate(signal.SIGTERM)
            elif how == "SIGKILL":
                code, elapsed = pi.terminate(signal.SIGKILL)
            else:
                code, elapsed = pi.close_stdin(timeout=15)
            time.sleep(0.5)
            survivors = long_tool_processes()
            results[how] = {"exit": code, "ms": elapsed, "pi_pgid": pi_pgid, "tool_children": children,
                            "tool_child_in_pi_group": any(c[1] == pi_pgid for c in children),
                            "survivors_after_stop": survivors}
            say("STOP_" + how, results[how])
        finally:
            pi.cleanup()
            for pid, _, _ in survivors:
                # Only the exact probe command found above; never a pattern kill.
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    check("TOOL_CHILD_IN_OWN_PROCESS_GROUP", all(not r["tool_child_in_pi_group"] and r["tool_children"]
                                                 for r in results.values()))
    check("SIGTERM_REAPS_TOOL_CHILD", results["SIGTERM"]["survivors_after_stop"] == [])
    check("SIGKILL_LEAVES_TOOL_CHILD", results["SIGKILL"]["survivors_after_stop"] != [])
    return results


# A stand-in for the module: it owns Pi's stdin pipe, starts a long tool, then is SIGKILLed.
PARENT = r"""
import json, os, subprocess, sys, time
spec = json.loads(os.environ.pop("PROBE_PARENT_SPEC"))
child = subprocess.Popen(spec["argv"], cwd=spec["cwd"], env=spec["env"], stdin=subprocess.PIPE,
                         stdout=open(spec["out"], "wb"), stderr=subprocess.DEVNULL, start_new_session=True)
print(child.pid, flush=True)
time.sleep(2.0)
child.stdin.write(b'{"type":"prompt","message":"TOOL_TURN LONG_TOOL"}\n')
child.stdin.flush()
time.sleep(3600)
"""


def phase_parent_death(scratch):
    """What a module crash leaves behind: Pi reads EOF on stdin when its owner dies."""
    spec = {"argv": scratch.args("thalamus-probe-parent-death"), "cwd": str(scratch.work), "env": scratch.env(),
            "out": str(scratch.root / "parent-death.stdout")}
    parent = subprocess.Popen([sys.executable, "-c", PARENT], stdout=subprocess.PIPE, text=True,
                              env={"PROBE_PARENT_SPEC": json.dumps(spec), "PATH": "/usr/bin:/bin"},
                              start_new_session=True)
    pi_pid = int(parent.stdout.readline())
    children = []
    deadline = time.monotonic() + 20
    while not children and time.monotonic() < deadline:
        time.sleep(0.2)
        children = long_tool_processes()
    os.killpg(parent.pid, signal.SIGKILL)
    parent.wait()
    killed_at = time.monotonic()
    pi_alive = True
    while time.monotonic() - killed_at < 10:
        try:
            os.kill(pi_pid, 0)
        except ProcessLookupError:
            pi_alive = False
            break
        time.sleep(0.02)
    exited_ms = round((time.monotonic() - killed_at) * 1000, 1)
    time.sleep(0.5)
    survivors = long_tool_processes()
    say("PARENT_DEATH", {"pi_pid": pi_pid, "tool_children": children, "pi_exited": not pi_alive,
                         "pi_exit_after_ms": exited_ms, "survivors": survivors})
    check("PI_EXITS_WHEN_OWNER_DIES", bool(children) and not pi_alive)
    check("OWNER_DEATH_REAPS_TOOL_CHILD", bool(children) and survivors == [])
    for pid, _, _ in survivors:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    if pi_alive:
        try:
            os.killpg(pi_pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


# ---------------------------------------------------------------------------------------------
# Phase 4: native tool replacement and the order of several extensions.

ORDER_EXTENSION = """
import { appendFileSync } from "node:fs";
export default function (pi) {
  pi.on("context", async (event) => {
    const last = [...event.messages].reverse().find((m) => m.role === "user");
    const seen = last ? JSON.stringify(last.content) : "";
    appendFileSync(process.env.PROBE_EXT_LOG, JSON.stringify({ ext: "%(name)s", kind: "order_context",
      at: Date.now(), saw_a: seen.includes("ORDER_A") }) + "\\n");
    if (!last || !seen.includes("ORDER_PROBE")) return;
    const copy = structuredClone(last);
    if (typeof copy.content === "string") copy.content += " %(tag)s";
    else copy.content.push({ type: "text", text: " %(tag)s" });
    return { messages: event.messages.map((m) => (m === last ? copy : m)) };
  });
}
"""


def phase_tools_and_order(scratch):
    paths = []
    for name, tag in (("order-a", "ORDER_A"), ("order-b", "ORDER_B")):
        path = scratch.root / (name + ".mjs")
        path.write_text(ORDER_EXTENSION % {"name": name, "tag": tag})
        paths.append(path)
    pi = Pi(scratch, "p4", "thalamus-probe-tools", extensions=[scratch.extension] + paths,
            env={"PROBE_OVERRIDE_BASH": "1"})
    try:
        pi.ready()
        log_mark = len(scratch.ext_entries())
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "TOOL_TURN ORDER_PROBE"})
        first = request_at(reqs[0])["body"]
        tools = [(t["function"]["name"], t["function"].get("description", "")[:40]) for t in first.get("tools", [])]
        say("WIRE_TOOLS_WITH_OVERRIDE", tools)
        names = [n for n, _ in tools]
        check("OVERRIDE_TAKES_BUILTIN_NAME_ONCE", names.count("bash") == 1
              and dict(tools)["bash"].startswith("PROBE_OVERRIDE_BASH_DESC"))
        executed = [e for e in scratch.ext_entries()[log_mark:] if e["kind"] == "override_bash_execute"]
        tail = wire_tail(request_at(reqs[-1]), 3)
        say("OVERRIDE_EXECUTION", {"executed": executed, "wire": tail})
        check("OVERRIDE_EXECUTES_EXTENSION_TOOL", bool(executed) and any(t == "PROBE_OVERRIDE_RESULT" for _, t in tail))
        order = [(e["ext"], e.get("saw_a")) for e in scratch.ext_entries()[log_mark:]
                 if e["kind"] in ("context", "order_context")][:3]
        newest = [t for r, t in wire_tail(request_at(reqs[0]), 50) if r == "user"][-1]
        say("EXTENSION_ORDER", {"first_step_handlers": order, "wire_newest_user": newest})
        check("EXTENSIONS_RUN_IN_LOAD_ORDER_AND_CHAIN", [o[0] for o in order] == ["main", "order-a", "order-b"]
              and order[2][1] is True and newest.endswith("ORDER_A ORDER_B"))
    finally:
        pi.close_stdin()
        pi.cleanup()
    # Without the override, which built-in tools does the model see?
    pi = Pi(scratch, "p4b", "thalamus-probe-default-tools")
    try:
        pi.ready()
        response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "DEFAULT_TOOLS_BYTES"})
        say("WIRE_TOOLS_DEFAULT", [t["function"]["name"] for t in request_at(reqs[0])["body"].get("tools", [])])
    finally:
        pi.close_stdin()
        pi.cleanup()


def phase_token_exposure(scratch):
    """Does a model-run shell inherit the bridge credential from Pi's environment?"""
    for scrub in ("0", "1"):
        pi = Pi(scratch, "p-token-" + scrub, "thalamus-probe-token-" + scrub, env={"PROBE_SCRUB_TOKEN": scrub})
        try:
            pi.ready()
            response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "TOOL_TURN ENV_TOOL"})
            tail = wire_tail(request_at(reqs[-1]), 2)
            leaked = any(Bridge.token in t for _, t in tail)
            say("TOKEN_IN_TOOL_SHELL_SCRUB_" + scrub, {"tool_output": [t.replace(Bridge.token, "<token>") for _, t in tail],
                                                       "leaked": leaked})
            check("TOKEN_INHERITED_BY_TOOL_SHELL" if scrub == "0" else "SCRUBBED_TOKEN_NOT_INHERITED",
                  leaked if scrub == "0" else not leaked)
            if scrub == "1":
                check("SCRUBBED_EXTENSION_STILL_AUTHENTICATES",
                      any(c["authorized"] and c["body"].get("session_id") == "thalamus-probe-token-1" for c in Bridge.calls))
        finally:
            pi.close_stdin()
            pi.cleanup()


# ---------------------------------------------------------------------------------------------
# Phase 5: a missing or broken bridge extension. Does Pi refuse to start, or run without it?


def phase_missing_bridge(scratch):
    broken = scratch.root / "broken.mjs"
    broken.write_text("export default function (pi) { throw new Error('PROBE_LOAD_FAILURE'); }\n")
    for label, path in (("MISSING", scratch.root / "does-not-exist.mjs"), ("THROWS_AT_LOAD", broken)):
        pi = Pi(scratch, "p5-" + label.lower(), "thalamus-probe-" + label.lower(), extensions=[path])
        try:
            try:
                ready, state = pi.ready()
                before = requests_count()
                response, types, reqs, settled = run_turn(pi, {"type": "prompt", "message": "UNFENCED_BYTES"})
                outcome = {"started": True, "ready_seconds": ready, "requests_reaching_provider": len(reqs)}
            except (TimeoutError, BrokenPipeError, EOFError) as error:
                pi.process.wait(timeout=10)
                outcome = {"started": False, "error": type(error).__name__, "exit": pi.process.poll()}
            outcome["stderr_tail"] = pi.stderr_text()[-300:]
            say("BRIDGE_" + label, outcome)
            check("HOST_REFUSES_TO_START_WHEN_BRIDGE_" + label, outcome.get("started") is False
                  and outcome.get("exit") == 1)
        finally:
            if pi.process.poll() is None:
                pi.close_stdin()
            pi.cleanup()


# ---------------------------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pi", help="Pi executable (default: the managed release in ~/.pi/agent/install)")
    parser.add_argument("--only", choices=["sessions", "process", "tools", "bridge"], help="run one phase")
    args = parser.parse_args()
    pi_binary = resolve_pi(args.pi)
    operator_before = operator_fingerprint()
    provider = mock_provider.serve()
    Bridge.token = secrets.token_hex(16)
    bridge = ThreadingHTTPServer(("127.0.0.1", 0), Bridge)
    threading.Thread(target=bridge.serve_forever, daemon=True).start()
    scratch = Scratch(pi_binary, provider.server_port, bridge.server_port, Bridge.token)
    try:
        version = subprocess.run([str(pi_binary), "--version"], env=scratch.env(), cwd=scratch.work,
                                 capture_output=True, text=True, timeout=30)
        say("PI_BINARY", str(pi_binary))
        say("VERSION", version.stdout.strip(), "exit", str(version.returncode))
        say("NODE", subprocess.run([shutil.which("node"), "--version"], capture_output=True, text=True).stdout.strip())
        check("VERSION_IS_PINNED", version.stdout.strip() == "1.1.0")
        if args.only in (None, "sessions"):
            sid = "thalamus-probe-" + secrets.token_hex(4)
            entries = phase_sessions(scratch, sid)
            phase_restart(scratch, sid, entries)
        if args.only in (None, "process"):
            phase_process(scratch)
            phase_parent_death(scratch)
        if args.only in (None, "tools"):
            phase_tools_and_order(scratch)
        if args.only in (None, "bridge"):
            phase_missing_bridge(scratch)
            phase_token_exposure(scratch)
        say("MODEL_REQUESTS_TOTAL", requests_count())
    finally:
        provider.shutdown()
        provider.server_close()
        bridge.shutdown()
        bridge.server_close()
        say("EXTENSION_LOG_KINDS", sorted({e["kind"] for e in scratch.ext_entries()}))
        say("PRIVATE_AGENT_DIR_FILES", sorted(str(p.relative_to(scratch.agent)) for p in scratch.agent.rglob("*")))
        say("PRIVATE_HOME_FILES", sorted(str(p.relative_to(scratch.home)) for p in scratch.home.rglob("*"))[:20])
        shutil.rmtree(scratch.root, ignore_errors=True)
        say("SCRATCH_REMOVED", str(not scratch.root.exists()))
        operator_after = operator_fingerprint()
        say("OPERATOR_CONFIG_UNCHANGED", str(operator_before == operator_after))
    check("OPERATOR_CONFIG_UNCHANGED", operator_before == operator_after)
    if FAILED:
        print("FAILED_CHECKS", FAILED, flush=True)
        sys.exit(1)
    print("ALL_CHECKS_PASSED", flush=True)


if __name__ == "__main__":
    main()
