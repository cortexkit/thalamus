#!/usr/bin/env python3
"""Timestamped loopback model and MCP server for the structured-output host probe.

The Rust probe drives the production Claude Code host and reader. This server only takes
Claude Code's place on the other side of those two loopback protocols. It never contacts a
real account or tool provider. Full request and SSE/MCP payloads stay in the test's private
scratch directory and are copied into its explicitly requested evidence report.
"""
from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "claude-code-spike"))
standin: Any = importlib.import_module("standin")


class Events:
    def __init__(self, out: Path):
        self.out = out
        self.lock = threading.Lock()
        self.seq = 0
        self.file = open(out / "probe-events.jsonl", "a", encoding="utf-8")

    def add(self, kind: str, **fields: Any) -> None:
        with self.lock:
            self.seq += 1
            entry = {"seq": self.seq, "t": time.time(), "kind": kind, **fields}
            self.file.write(json.dumps(entry) + "\n")
            self.file.flush()


class Shared:
    def __init__(self, out: Path, read_only: bool):
        self.events = Events(out)
        self.read_only = read_only
        self.active = 0
        self.max_active = 0
        self.active_lock = threading.Lock()


def wait_for(out: Path, name: str) -> None:
    deadline = time.monotonic() + 90
    while not (out / name).exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(name)
        time.sleep(0.02)


class ModelServer(ThreadingHTTPServer):
    state: Any
    shared: Shared


class RecordingWriter:
    """Timestamp every SSE write, and leave time for early tool dispatch between writes."""

    def __init__(self, writer: Any, shared: Shared):
        self.writer = writer
        self.shared = shared

    def write(self, data: bytes) -> int:
        written = self.writer.write(data)
        self.writer.flush()
        text = data.decode("utf-8", "replace")
        event = next(
            (line.removeprefix("event: ") for line in text.splitlines()
             if line.startswith("event: ")),
            "unknown",
        )
        self.shared.events.add("model_stream", event=event, raw=text)
        # Claude Code can dispatch a tool as soon as its block stops. Pacing here makes the
        # ordering observable even when all SSE chunks otherwise fit in one socket read.
        if event == "content_block_stop":
            time.sleep(0.12)
        return written

    def flush(self) -> None:
        self.writer.flush()


class Model(standin.Handler):
    def _recorded_json(self, code: int, body: dict) -> None:
        cast(ModelServer, self.server).shared.events.add(
            "model_nonstream_response", status=code, body=body
        )
        try:
            self._send_json(code, body)
        except (BrokenPipeError, ConnectionResetError):
            pass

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
        seq = self.st.recorder.record({
            "method": "POST", "path": self.path, "headers": self._headers(),
            "body": text, "kind": kind,
        })
        if path.endswith("/count_tokens"):
            return self._recorded_json(200, {"input_tokens": max(1, len(text) // 4)})
        if not path.endswith("/v1/messages"):
            return self._recorded_json(404, {
                "type": "error", "error": {"type": "not_found_error", "message": "stand-in"}
            })
        step, _plan_name = self.pick_step(body, kind)
        action = step.get("action")
        shared = cast(ModelServer, self.server).shared
        if action == "http400":
            shared.events.add("model_action", action=action, request_seq=seq)
            return self._recorded_json(400, {
                "type": "error",
                "error": {"type": "invalid_request_error",
                          "message": "THALAMUS_SUBMIT_DONE_HTTP_400"},
            })
        if action == "hold":
            shared.events.add("model_action", action=action, request_seq=seq)
            (self.st.out / "request-held").touch()
            wait_for(self.st.out, "release-held-request")
            shared.events.add("model_hold_released", request_seq=seq)
            return self._recorded_json(400, {
                "type": "error",
                "error": {"type": "invalid_request_error", "message": "held request released"},
            })
        self.hold(step)
        blocks = [] if action == "empty" else self.blocks_for(step, body, seq)
        stop = "tool_use" if any(b["type"] == "tool_use" for b in blocks) else "end_turn"
        usage = {"input_tokens": 1000, "output_tokens": 50,
                 "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0}
        usage.update(step.get("usage", {}))
        msg_id = f"msg_standin_{seq:04d}"
        model = body.get("model", "standin")
        if action:
            shared.events.add("model_action", action=action, request_seq=seq)
        if body.get("stream"):
            self.stream(msg_id, model, blocks, stop, usage)
        else:
            self._recorded_json(200, {
                "id": msg_id, "type": "message", "role": "assistant", "model": model,
                "content": blocks, "stop_reason": stop, "stop_sequence": None, "usage": usage,
            })

    def stream(self, msg_id: str, model: str, blocks: list[dict], stop: str, usage: dict):
        writer = self.wfile
        self.wfile = RecordingWriter(writer, cast(ModelServer, self.server).shared)
        try:
            super().stream(msg_id, model, blocks, stop, usage)
        finally:
            self.wfile = writer


class ToolServer(ThreadingHTTPServer):
    shared: Shared


class Tool(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("content-length") or 0))
        body = json.loads(raw)
        method = body.get("method")
        shared = cast(ToolServer, self.server).shared
        shared.events.add("mcp_request", raw=raw.decode("utf-8", "replace"), body=body)
        if "id" not in body:
            self.send_response(202)
            self.end_headers()
            return
        if method == "initialize":
            result = {"protocolVersion": body["params"]["protocolVersion"],
                      "capabilities": {"tools": {}},
                      "serverInfo": {"name": "structured-output-probe", "version": "1"}}
        elif method == "tools/list":
            tools = []
            for name in ("tool_a", "submit_result", "tool_b"):
                tool = {"name": name, "description": f"Probe tool {name}",
                        "inputSchema": {"type": "object", "properties": {}}}
                if shared.read_only:
                    tool["annotations"] = {"readOnlyHint": True}
                tools.append(tool)
            result = {"tools": tools}
        elif method == "tools/call":
            with shared.active_lock:
                shared.active += 1
                shared.max_active = max(shared.max_active, shared.active)
                active = shared.active
                maximum = shared.max_active
            shared.events.add("mcp_call_started", name=body["params"]["name"],
                              id=body["id"], active=active, max_active=maximum)
            time.sleep(0.35)
            with shared.active_lock:
                shared.active -= 1
                active = shared.active
            shared.events.add("mcp_call_finished", name=body["params"]["name"],
                              id=body["id"], active=active)
            result = {"content": [{"type": "text",
                                   "text": f"TOOL_RESULT_{body['params']['name']}"}]}
        else:
            result = {}
        response = {"jsonrpc": "2.0", "id": body["id"], "result": result}
        shared.events.add("mcp_response", body=response)
        data = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--read-only", action="store_true")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    shared = Shared(args.out, args.read_only)
    names = [{"name": f"mcp__thalamus__{name}", "input": {"probe": name}}
             for name in ("tool_a", "submit_result", "tool_b")]
    standin.PLANS.update({
        "probe-dispatch": [{"tools": names}, {"text": "DISPATCH_DONE"}],
        "probe-http400": [{"tools": [names[1]]}, {"action": "http400"}],
        "probe-empty": [{"tools": [names[1]]}, {"action": "empty"}],
        "probe-interrupt": [{"tools": [names[1]]}, {"action": "hold"}],
        "probe-follow": [{"text": "FOLLOW_SAME_DONE"}],
        "probe-resume": [{"text": "FOLLOW_RESUME_DONE"}],
    })
    mcp = ToolServer(("127.0.0.1", 0), Tool)
    mcp.daemon_threads = True
    mcp.shared = shared
    threading.Thread(target=mcp.serve_forever, daemon=True).start()
    model = ModelServer(("127.0.0.1", 0), cast(Any, Model))
    model.daemon_threads = True
    model.state = standin.State(args.out, None, args.out)
    model.shared = shared
    print(json.dumps({"model": model.server_address[1], "mcp": mcp.server_address[1]}), flush=True)
    model.serve_forever()


if __name__ == "__main__":
    main()
