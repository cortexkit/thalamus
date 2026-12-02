"""Loopback Anthropic Messages stand-in; records request arrival before decoding."""

import hashlib
import json
import sys
import threading
import time
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path

SPIKE = Path(__file__).resolve().parent.parent / "claude-code-spike"
sys.path.insert(0, str(SPIKE))
from standin import Handler as SpikeHandler, _text_of  # pyright: ignore[reportMissingImports]

TOOL = "mcp__thalamus__echo"
SEED_TOOL = "SEED-ECHO"
SUMMARY = "SCALE-SUMMARY: the synthetic earlier history was compacted."
RESUME = "SCALE-NEXT: answer the next measurement turn."
PRE = "SCALE-PRE-"
TAIL = "SCALE-TAIL-"


class Handler(SpikeHandler):
    def do_GET(self):
        return self._send_json(404, {"type": "error", "error": {"message": "stand-in endpoint"}})

    def do_POST(self):
        arrived = time.monotonic_ns()
        path = self.path.split("?")[0]
        size = int(self.headers.get("content-length", "0"))
        if path.endswith("/count_tokens"):
            self.rfile.read(size)
            return self._send_json(200, {"input_tokens": max(1, size // 4)})
        if not path.endswith("/v1/messages"):
            return self._send_json(404, {"type": "error", "error": {"message": "stand-in endpoint"}})

        request = {"headers_ns": arrived, "bytes": size,
                   "headers": {"anthropic-beta": self.headers.get("anthropic-beta")}}
        self.server.requests.append(request)
        # A faulty resume could send the entire input. Bound stand-in memory in that case.
        if size > 32 * 1024 * 1024:
            request["error"] = "request exceeded stand-in's 32 MiB capture limit"
            return self._send_json(413, {"type": "error", "error": {"message": request["error"]}})
        raw = self.rfile.read(size)
        request["body_ns"] = time.monotonic_ns()
        request["sha256"] = hashlib.sha256(raw).hexdigest()
        body = json.loads(raw)
        messages = body.get("messages", [])
        request["messages"] = messages
        request["body"] = body
        request["bytes"] = len(raw)
        last = _text_of(next((item.get("content") for item in reversed(messages)
                              if item.get("role") == "user"), None))
        blocks = [{"type": "text", "text": "SCALE-ANSWER"}]
        stop = "end_turn"
        if self.server.seed:
            if "create a detailed summary of the conversation" in last.lower():
                blocks = [{"type": "text", "text": f"<summary>\n{SUMMARY}\n</summary>"}]
            elif any(line == SEED_TOOL for line in last.splitlines()):
                blocks = [
                    {"type": "thinking", "thinking": "Synthetic tool reasoning.", "signature": "test-signature"},
                    {"type": "tool_use", "id": "toolu_seed_echo", "name": TOOL, "input": {"text": "seed echo"}},
                ]
                stop = "tool_use"
            elif "SEED-" in last:
                blocks = [
                    {"type": "thinking", "thinking": "Synthetic reasoning.", "signature": "test-signature"},
                    {"type": "text", "text": "SEED-ANSWER"},
                ]
        message = {"id": f"msg_scale_{arrived}", "type": "message", "role": "assistant",
                   "model": body.get("model", "standin"), "content": blocks, "stop_reason": stop,
                   "stop_sequence": None, "usage": {"input_tokens": 100, "output_tokens": 20}}
        if body.get("stream"):
            return self.stream(message["id"], message["model"], blocks, stop, message["usage"])
        return self._send_json(200, message)


class Server(ThreadingHTTPServer):
    def __init__(self, seed):
        self.seed = seed
        self.requests = []
        super().__init__(("127.0.0.1", 0), Handler)  # pyright: ignore[reportArgumentType]


@contextmanager
def serve(seed=False):
    with Server(seed) as server:
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            yield server
        finally:
            server.shutdown()
            worker.join()
