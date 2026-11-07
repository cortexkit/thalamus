#!/usr/bin/env python3
"""Stand-in for the Anthropic Messages API, for probing Claude Code offline.

Claude Code is pointed at this server with ANTHROPIC_BASE_URL. The server:

* records every HTTP request it receives (method, path, headers with the API
  key masked, and the exact body bytes) to `requests.jsonl` in the output
  directory, numbered in arrival order;
* at the moment each request arrives, copies every session file
  (`<CLAUDE_CONFIG_DIR>/projects/**/*.jsonl`) into the same record, so a
  later analysis can compare a request with the session file as it stood when
  the request was made;
* answers `/v1/messages` with scripted replies, streamed as server-sent events
  when the request asks for `stream: true`.

Scripting. A user prompt that contains `[[script:NAME]]` selects the plan
NAME from PLANS below. A plan is a list of steps; step k is the reply to the
k-th model request after the prompt that named the plan (k counts the
assistant messages already in the request after that prompt). A step is a
dict with any of:

  text       reply text (default "step k of NAME")
  tools      list of {"name", "input"} tool calls to emit, in one reply
  thinking   thinking text, emitted first when the request enables thinking
  usage      overrides for the usage numbers reported (e.g. input_tokens)
  hold       seconds to wait before answering (to let a test steer or
             interrupt a running turn); `hold_file` waits until that file
             exists instead, for at most `hold` seconds

`[[script:usage-N]]` is a one-step plan whose reply reports N input tokens.

When the plan is used up the server answers "done: NAME". A request whose
messages name no plan gets a short neutral reply; a request that asks for a
conversation summary (compaction) gets "<summary>stand-in summary</summary>".

Only the Python standard library is used. Nothing here talks to the network
beyond the loopback listener.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MARKER = re.compile(r"\[\[script:([a-z0-9_-]+)\]\]")

# Plans used by probe.py. Tool names are Claude Code's built-in names unless
# the scenario offers its tools over MCP (then `mcp__<server>__<tool>`).
PLANS: dict[str, list[dict]] = {
    # One tool call, then a final answer.
    "one-tool": [
        {"text": "Listing.", "thinking": "I should list the directory.",
         "tools": [{"name": "Bash", "input": {"command": "echo one-tool-ran", "description": "echo"}}]},
        {"text": "The command printed one-tool-ran."},
    ],
    # Two parallel calls in one reply, then a second round with one call.
    "two-rounds": [
        {"text": "Reading two files.", "thinking": "Two reads in parallel.",
         "tools": [{"name": "Read", "input": {"file_path": "{cwd}/a.txt"}},
                   {"name": "Read", "input": {"file_path": "{cwd}/b.txt"}}]},
        {"thinking": "Now write.", "tools": [
            {"name": "Write", "input": {"file_path": "{cwd}/c.txt", "content": "written by the stand-in\n"}}]},
        {"text": "Read a and b, wrote c."},
    ],
    # A tool call whose output is large (about 120 kB), to see where Claude
    # Code keeps big tool results and what it sends in their place.
    "big-output": [
        {"tools": [{"name": "Bash", "input": {"command": "python3 -c \"print('x' * 120000)\"",
                                              "description": "print a lot"}}]},
        {"text": "That was a lot of output."},
    ],
    # A plain answer with no tools.
    "plain": [{"text": "Plain answer."}],
    # A reply that asks the mod to compact the conversation from turn.complete.
    "compact-me": [{"text": "COMPACT-ME now, please."}],
    # A final answer (no tool call) that is held, to steer a turn's last step.
    "slowfinal": [{"text": "Final, slowly.", "hold": 30, "hold_file": "{out}/release"}],
    # A long-running first step, so a test can steer or interrupt it.
    "slow": [
        {"text": "Working slowly.", "hold": 30, "hold_file": "{out}/release",
         "tools": [{"name": "Bash", "input": {"command": "echo slow-ran", "description": "echo"}}]},
        {"text": "Slow step finished.", "hold": 30, "hold_file": "{out}/release2"},
    ],
    # "usage-N" (any number N) is generated in plan_for(): one plain reply that
    # reports N input tokens, to find where auto-compaction starts.
    # Calls one MCP tool offered by mcp_stub.py.
    "mcp-echo": [
        {"tools": [{"name": "mcp__plan__echo", "input": {"text": "hello over mcp"}}]},
        {"text": "MCP tool answered."},
    ],
    # For mcp_dynamic.py, whose list is (echo, retired) and, after a change,
    # (echo, fresh). Each calls one tool, then answers.
    "mcp-retired": [
        {"tools": [{"name": "mcp__plan__retired", "input": {}}]},
        {"text": "The retired tool answered."},
    ],
    "mcp-fresh": [
        {"tools": [{"name": "mcp__plan__fresh", "input": {}}]},
        {"text": "The fresh tool answered."},
    ],
    # The list changes inside the first call (the server notifies before that
    # call's result); the second model request of the same turn calls `fresh`.
    "mcp-switch": [
        {"tools": [{"name": "mcp__plan__echo", "input": {"text": "switch-now"}}]},
        {"tools": [{"name": "mcp__plan__fresh", "input": {}}]},
        {"text": "Switched inside the turn."},
    ],
    # The first request is held until {out}/release-held exists, so the driver
    # can change the list while that request is in flight; its reply calls
    # `fresh`.
    "mcp-held-fresh": [
        {"hold": 30, "hold_file": "{out}/release-held",
         "tools": [{"name": "mcp__plan__fresh", "input": {}}]},
        {"text": "Held, then called fresh."},
    ],
}


def plan_for(name: str) -> list[dict]:
    m = re.fullmatch(r"usage-(\d+)", name)
    if m:
        n = int(m.group(1))
        return [{"text": f"Reported {n} input tokens.", "usage": {"input_tokens": n}}]
    return PLANS.get(name, [])


def _text_of(content) -> str:
    if isinstance(content, str):
        return content
    parts = []
    for block in content or []:
        if isinstance(block, dict):
            if block.get("type") == "text":
                parts.append(block.get("text", ""))
            elif block.get("type") == "tool_result":
                parts.append(_text_of(block.get("content")))
    return "\n".join(parts)


def _human_text(content) -> str:
    """Text a person typed: text blocks only, not tool results."""
    if isinstance(content, str):
        return content
    return "\n".join(b.get("text", "") for b in content or []
                     if isinstance(b, dict) and b.get("type") == "text")


def classify(body: dict) -> str:
    """Label a request: a summary request, a main-loop request (it offers
    tools), or a side request. The label picks the kind of reply."""
    msgs = body.get("messages") or []
    if body.get("max_tokens") == 1:
        return "quota-probe"
    # Claude Code's summary request repeats the conversation and appends its
    # instructions to the last user message (a role "system" turn may follow).
    for m in reversed(msgs[-3:]):
        if m.get("role") == "user":
            if "create a detailed summary of the conversation" in _text_of(m.get("content")):
                return "compaction-summary"
            break
    if body.get("tools"):
        return "main"
    return "side"


class Recorder:
    def __init__(self, out: Path, config_dir: Path | None):
        self.out = out
        self.config_dir = config_dir
        self.lock = threading.Lock()
        self.seq = 0
        self.cond = threading.Condition(self.lock)
        self.entries: list[dict] = []  # light copies (no snapshots) for wait_for()
        self.file = open(out / "requests.jsonl", "a", encoding="utf-8")

    def snapshot_sessions(self) -> dict[str, str]:
        snap: dict[str, str] = {}
        if not self.config_dir:
            return snap
        root = self.config_dir / "projects"
        if not root.is_dir():
            return snap
        for p in sorted(root.rglob("*.jsonl")):
            try:
                snap[str(p.relative_to(self.config_dir))] = p.read_text(encoding="utf-8")
            except OSError:
                pass
        return snap

    def record(self, entry: dict) -> int:
        with self.lock:
            self.seq += 1
            entry["seq"] = self.seq
            entry["t"] = time.time()
            # Snapshot under the lock so numbering and file state agree.
            entry["sessions"] = self.snapshot_sessions()
            self.file.write(json.dumps(entry) + "\n")
            self.file.flush()
            self.entries.append({k: v for k, v in entry.items() if k != "sessions"})
            self.cond.notify_all()
            return self.seq

    def wait_for(self, pred, timeout: float = 60.0) -> dict | None:
        """Block until a recorded request satisfies pred(entry); return it."""
        deadline = time.time() + timeout
        with self.cond:
            while True:
                for e in self.entries:
                    if pred(e):
                        return e
                left = deadline - time.time()
                if left <= 0:
                    return None
                self.cond.wait(left)


def sse(event: str, data: dict) -> bytes:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n".encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "standin/1"

    def log_message(self, fmt, *args):  # quiet; everything is in requests.jsonl
        pass

    @property
    def st(self):
        return self.server.state  # type: ignore[attr-defined]

    def _headers(self) -> dict:
        h = {}
        for k, v in self.headers.items():
            lk = k.lower()
            if lk in ("x-api-key", "authorization"):
                v = "<masked>"
            h[lk] = v
        return h

    def _send_json(self, code: int, obj: dict):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.send_header("request-id", f"req_standin_{int(time.time()*1000)}")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.st.recorder.record({"method": "GET", "path": self.path, "headers": self._headers(), "body": ""})
        self._send_json(404, {"type": "error", "error": {"type": "not_found_error", "message": "stand-in"}})

    def do_HEAD(self):
        self.send_response(200)
        self.send_header("content-length", "0")
        self.end_headers()

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n) if n else b""
        text = raw.decode("utf-8", "replace")
        path = self.path.split("?")[0]
        try:
            body = json.loads(text) if text else {}
        except json.JSONDecodeError:
            body = {}
        kind = classify(body) if path.endswith("/v1/messages") else "other"
        seq = self.st.recorder.record({"method": "POST", "path": self.path, "headers": self._headers(),
                                       "body": text, "kind": kind})
        if path.endswith("/count_tokens"):
            return self._send_json(200, {"input_tokens": max(1, len(text) // 4)})
        if not path.endswith("/v1/messages"):
            return self._send_json(404, {"type": "error", "error": {"type": "not_found_error", "message": "stand-in"}})
        step, plan_name = self.pick_step(body, kind)
        self.hold(step)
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

    def pick_step(self, body: dict, kind: str) -> tuple[dict, str | None]:
        msgs = body.get("messages") or []
        if kind == "compaction-summary":
            n = self.st.next_summary()
            return {"text": f"<summary>stand-in summary {n}</summary>"}, None
        if kind != "main":
            return {"text": "stand-in side reply"}, None
        for i in range(len(msgs) - 1, -1, -1):
            m = msgs[i]
            if m.get("role") != "user":
                continue
            found = MARKER.findall(_human_text(m.get("content")))
            if found:
                name = found[-1]
                k = sum(1 for x in msgs[i + 1:] if x.get("role") == "assistant")
                plan = plan_for(name)
                if k < len(plan):
                    return plan[k], name
                return {"text": f"done: {name}"}, name
        return {"text": "stand-in reply (no plan named)"}, None

    def hold(self, step: dict):
        secs = step.get("hold")
        if not secs:
            return
        f = step.get("hold_file")
        deadline = time.time() + secs
        if f:
            f = Path(f.replace("{out}", str(self.st.out)))
            while time.time() < deadline and not f.exists():
                time.sleep(0.05)
        else:
            time.sleep(secs)

    def blocks_for(self, step: dict, body: dict, seq: int) -> list[dict]:
        blocks: list[dict] = []
        thinking_on = (body.get("thinking") or {}).get("type") in ("enabled", "adaptive")
        if step.get("thinking") and thinking_on:
            blocks.append({"type": "thinking", "thinking": step["thinking"],
                           "signature": f"standin-signature-{seq:04d}"})
        if step.get("text") or not step.get("tools"):
            blocks.append({"type": "text", "text": step.get("text", "ok")})
        for i, t in enumerate(step.get("tools") or []):
            inp = json.loads(json.dumps(t["input"]).replace("{cwd}", str(self.st.cwd)))
            blocks.append({"type": "tool_use", "id": f"toolu_standin_{seq:04d}_{i}", "name": t["name"],
                           "input": inp})
        return blocks

    def stream(self, msg_id, model, blocks, stop, usage):
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        self.send_header("request-id", f"req_{msg_id}")
        self.send_header("connection", "close")
        self.end_headers()
        start_usage = dict(usage, output_tokens=1)
        out = [sse("message_start", {"type": "message_start", "message": {
            "id": msg_id, "type": "message", "role": "assistant", "model": model, "content": [],
            "stop_reason": None, "stop_sequence": None, "usage": start_usage}})]
        for i, b in enumerate(blocks):
            if b["type"] == "text":
                out.append(sse("content_block_start", {"type": "content_block_start", "index": i,
                                                       "content_block": {"type": "text", "text": ""}}))
                out.append(sse("content_block_delta", {"type": "content_block_delta", "index": i,
                                                       "delta": {"type": "text_delta", "text": b["text"]}}))
            elif b["type"] == "thinking":
                out.append(sse("content_block_start", {"type": "content_block_start", "index": i,
                                                       "content_block": {"type": "thinking", "thinking": "",
                                                                         "signature": ""}}))
                out.append(sse("content_block_delta", {"type": "content_block_delta", "index": i,
                                                       "delta": {"type": "thinking_delta",
                                                                 "thinking": b["thinking"]}}))
                out.append(sse("content_block_delta", {"type": "content_block_delta", "index": i,
                                                       "delta": {"type": "signature_delta",
                                                                 "signature": b["signature"]}}))
            elif b["type"] == "tool_use":
                out.append(sse("content_block_start", {"type": "content_block_start", "index": i,
                                                       "content_block": {"type": "tool_use", "id": b["id"],
                                                                         "name": b["name"], "input": {}}}))
                out.append(sse("content_block_delta", {"type": "content_block_delta", "index": i,
                                                       "delta": {"type": "input_json_delta",
                                                                 "partial_json": json.dumps(b["input"])}}))
            out.append(sse("content_block_stop", {"type": "content_block_stop", "index": i}))
        out.append(sse("message_delta", {"type": "message_delta",
                                         "delta": {"stop_reason": stop, "stop_sequence": None},
                                         "usage": {"output_tokens": usage["output_tokens"]}}))
        out.append(sse("message_stop", {"type": "message_stop"}))
        try:
            for chunk in out:
                self.wfile.write(chunk)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        self.close_connection = True


class State:
    def __init__(self, out: Path, config_dir: Path | None, cwd: Path | None):
        self.out = out
        self.cwd = cwd or Path.cwd()
        self.recorder = Recorder(out, config_dir)
        self._summaries = 0
        self._lock = threading.Lock()

    def next_summary(self) -> int:
        with self._lock:
            self._summaries += 1
            return self._summaries


def start(out: Path, config_dir: Path | None = None, cwd: Path | None = None) -> tuple[ThreadingHTTPServer, int]:
    out.mkdir(parents=True, exist_ok=True)
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    srv.daemon_threads = True
    srv.state = State(out, config_dir, cwd)  # type: ignore[attr-defined]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, srv.server_address[1]


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--config-dir", type=Path)
    ap.add_argument("--cwd", type=Path)
    ap.add_argument("--port-file", type=Path)
    a = ap.parse_args()
    srv, port = start(a.out, a.config_dir, a.cwd)
    if a.port_file:
        a.port_file.write_text(str(port))
    print(f"stand-in listening on 127.0.0.1:{port}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        srv.shutdown()


if __name__ == "__main__":
    main()
