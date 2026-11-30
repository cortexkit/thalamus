#!/usr/bin/env python3
"""Loopback model and file-gated MCP tool for the ignored queue-control probes.

The existing recorder keeps full requests in the test's private scratch directory.
Only the Rust tests' allowlisted summaries are printed as portable evidence.
"""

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


def wait_for(out, name):
    deadline = time.monotonic() + 90
    while not (out / name).exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(name)
        time.sleep(0.02)


class ToolServer(ThreadingHTTPServer):
    out: Path


class Tool(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        method = body.get("method")
        if "id" not in body:
            self.send_response(202)
            self.end_headers()
            return
        if method == "initialize":
            result = {"protocolVersion": body["params"]["protocolVersion"],
                      "capabilities": {"tools": {}},
                      "serverInfo": {"name": "queue-probe", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": [{"name": "wait", "description": "Wait for the test gate.",
                                 "inputSchema": {"type": "object", "properties": {}}}]}
        elif method == "tools/call":
            out = cast(ToolServer, self.server).out
            (out / "tool-started").touch()
            wait_for(out, "release-tool")
            result = {"content": [{"type": "text", "text": "QUEUE_TOOL_FINISHED"}]}
        else:
            result = {}
        data = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


class GatedWriter:
    def __init__(self, writer, out, *, hold_tool_stream=False):
        self.writer = writer
        self.out = out
        self.held = False
        self.hold_tool_stream = hold_tool_stream

    def write(self, data):
        if self.hold_tool_stream and data.startswith(b"event: message_delta\n"):
            # Claude Code has the tool-use block but not the model reply's ending.
            (self.out / "tool-stream-held").touch()
            wait_for(self.out, "release-tool-stream")
        result = self.writer.write(data)
        self.writer.flush()
        if not self.hold_tool_stream and not self.held and b"content_block_delta" in data:
            self.held = True
            (self.out / "stream-started").touch()
            wait_for(self.out, "release-stream")
        return result

    def flush(self):
        self.writer.flush()


class Model(standin.Handler):
    def stream(self, msg_id, model, blocks, stop, usage):
        writer = self.wfile
        if any(block.get("text") == "QUEUE_STREAM" for block in blocks):
            self.wfile = GatedWriter(writer, self.st.out)
        elif (self.st.out / "hold-tool-stream").exists() and any(
            block.get("text") == "QUEUE_TOOL" for block in blocks
        ):
            self.wfile = GatedWriter(writer, self.st.out, hold_tool_stream=True)
        try:
            super().stream(msg_id, model, blocks, stop, usage)
        finally:
            self.wfile = writer


class ModelServer(ThreadingHTTPServer):
    state: Any


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    tool = {"name": "mcp__queue-probe__wait", "input": {}}
    standin.PLANS.update({
        "queue-tool": [{"text": "QUEUE_TOOL", "tools": [tool]},
                       {"text": "QUEUE_DONE", "hold": 90,
                        "hold_file": "{out}/release-end"}],
        "queue-stream": [{"text": "QUEUE_STREAM", "tools": [tool]},
                         {"text": "QUEUE_DONE"}],
    })
    mcp = ToolServer(("127.0.0.1", 0), Tool)
    mcp.daemon_threads = True
    mcp.out = args.out
    threading.Thread(target=mcp.serve_forever, daemon=True).start()
    model = ModelServer(("127.0.0.1", 0), cast(Any, Model))
    model.daemon_threads = True
    model.state = standin.State(args.out, None, args.out)
    print(json.dumps({"model": model.server_address[1], "mcp": mcp.server_address[1]}), flush=True)
    model.serve_forever()


if __name__ == "__main__":
    main()
