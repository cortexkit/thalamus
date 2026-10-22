#!/usr/bin/env python3
"""The scripted loopback model for the OpenCode scaling benchmark.

It speaks OpenAI-compatible streaming chat completions on 127.0.0.1 and prints its
port on the first line of stdout. Its script:

- A request whose last user message carries `SCALING_TURN <label>` is one step of a
  benchmark turn. The first K-1 such requests for a label answer with a call to a
  tool no session offers (`scaling_probe`); the K-th answers with final text. OpenCode
  answers an unknown tool through its internal `invalid` tool with an error result and
  runs the next step (packages/opencode/src/session/llm.ts:296-311 in 1.18.35), so a
  turn is exactly K model steps with K-1 tool calls, in a stock session and in a
  runner session alike: the runner switches every built-in tool off, so no other tool
  could be called in both.
- Any other request (a warm-up prompt, a title request) answers with short text.

Steps are counted per label on this side, not from the tool results in the request,
so the script does not depend on how the runner's view lays the history out.

For every request it records when the request arrived and when its answer was fully
written (wall-clock nanoseconds, comparable with the driver's and the plugin's
clocks on the same machine), how large the body was, and, when a driver has named
processes through `POST /control`, their resident memory at arrival, sampled with
`ps` while OpenCode is waiting for this answer. `GET /log` returns the records.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TITLE_PREFIX = "You are a title generator"
MARKER = "SCALING_TURN "


def text_of(content) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(part.get("text", "") for part in content if isinstance(part, dict))
    return ""


def classify(body: dict) -> tuple[str, str | None]:
    """(`title` | `turn` | `other`, the turn label for `turn`)."""
    messages = body.get("messages") or []
    system = next((text_of(m.get("content")) for m in messages if m.get("role") == "system"), "")
    if system.startswith(TITLE_PREFIX):
        return "title", None
    users = [m for m in messages if m.get("role") == "user"]
    last = text_of(users[-1].get("content")) if users else ""
    at = last.find(MARKER)
    if at < 0:
        return "other", None
    label = last[at + len(MARKER):].split()[0] if last[at + len(MARKER):].split() else ""
    return "turn", label


def rss_kb(pids: dict) -> dict:
    """Resident memory in KiB of each named process, or None when it cannot be read."""
    if not pids:
        return {}
    numbers = ",".join(str(pid) for pid in pids.values())
    try:
        out = subprocess.run(["ps", "-o", "pid=,rss=", "-p", numbers], capture_output=True,
                             text=True, timeout=10).stdout
    except (OSError, subprocess.TimeoutExpired):
        return {name: None for name in pids}
    by_pid = {}
    for line in out.splitlines():
        fields = line.split()
        if len(fields) == 2 and fields[0].isdigit() and fields[1].isdigit():
            by_pid[int(fields[0])] = int(fields[1])
    return {name: by_pid.get(pid) for name, pid in pids.items()}


class State:
    steps = 8
    lock = threading.Lock()
    seen: dict[str, int] = {}
    log: list[dict] = []
    pids: dict[str, int] = {}


def answer(kind: str, label: str | None, index: int) -> tuple[dict, str]:
    """The streamed assistant delta and finish reason for one request."""
    if kind == "turn" and index < State.steps - 1:
        call = {"index": 0, "id": f"call_scaling_{label}_{index}", "type": "function",
                "function": {"name": "scaling_probe", "arguments": json.dumps({"step": index})}}
        return {"role": "assistant", "content": None, "tool_calls": [call]}, "tool_calls"
    if kind == "turn":
        return {"role": "assistant", "content": f"SCALING_DONE {label}"}, "stop"
    if kind == "title":
        return {"role": "assistant", "content": "Scaling benchmark"}, "stop"
    return {"role": "assistant", "content": "SCALING_READY"}, "stop"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def reply_json(self, status: int, value) -> None:
        payload = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path.startswith("/log"):
            with State.lock:
                self.reply_json(200, {"steps": State.steps, "requests": list(State.log)})
        else:
            self.reply_json(404, {"error": "not_found"})

    def do_POST(self):
        arrive = time.time_ns()
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.path.startswith("/control"):
            control = json.loads(raw or b"{}")
            with State.lock:
                if "pids" in control:
                    State.pids = {k: int(v) for k, v in control["pids"].items() if v}
                if "steps" in control:
                    State.steps = int(control["steps"])
            self.reply_json(200, {"ok": True})
            return
        body = json.loads(raw)
        kind, label = classify(body)
        with State.lock:
            index = State.seen.get(label, 0) if kind == "turn" else 0
            if kind == "turn":
                State.seen[label] = index + 1
            pids = dict(State.pids)
        # Sampled after the arrival time is taken, so the sampling is not part of any
        # measured step: OpenCode is idle, waiting for this answer, while `ps` runs.
        memory = rss_kb(pids)
        delta, finish = answer(kind, label, index)
        chunk = {"id": "chatcmpl-scaling", "object": "chat.completion.chunk", "created": 1,
                 "model": "probe", "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
        end = {"id": "chatcmpl-scaling", "object": "chat.completion.chunk", "created": 1,
               "model": "probe", "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
               "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}}
        if body.get("stream"):
            payload = ("data: " + json.dumps(chunk) + "\n\ndata: " + json.dumps(end)
                       + "\n\ndata: [DONE]\n\n").encode()
            content_type = "text/event-stream"
        else:
            message = dict(delta)
            payload = json.dumps({"id": "chatcmpl-scaling", "object": "chat.completion",
                                  "created": 1, "model": "probe",
                                  "choices": [{"index": 0, "message": message, "finish_reason": finish}],
                                  "usage": end["usage"]}).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        done = time.time_ns()
        with State.lock:
            State.log.append({"seq": len(State.log), "kind": kind, "label": label, "index": index,
                              "answer": finish, "arrive_ns": arrive, "done_ns": done,
                              "body_bytes": len(raw), "messages": len(body.get("messages") or []),
                              "rss_kb": memory})


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="scripted loopback model for the scaling benchmark")
    parser.add_argument("--steps", type=int, default=8, help="model steps per benchmark turn")
    args = parser.parse_args(argv)
    if args.steps < 1:
        parser.error("--steps must be at least 1")
    State.steps = args.steps
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    if server.server_port == 9999:
        print("refusing the operator's port 9999", file=sys.stderr)
        return 2
    print(server.server_port, flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
