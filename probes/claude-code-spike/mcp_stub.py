#!/usr/bin/env python3
"""Minimal MCP server over stdio offering one tool, `echo`.

Stands in for "the plan's tools" when checking whether Claude Code can be
limited to tools offered over MCP. Every JSON-RPC message it receives is
appended to the log file named by the first argument.
"""
import json
import sys
from pathlib import Path

log = Path(sys.argv[1]) if len(sys.argv) > 1 else None
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    request = json.loads(line)
    if log:
        with log.open("a") as f:
            f.write(json.dumps(request) + "\n")
    if "id" not in request:
        continue
    method = request.get("method")
    if method == "initialize":
        result = {"protocolVersion": request["params"]["protocolVersion"],
                  "capabilities": {"tools": {}}, "serverInfo": {"name": "plan", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": [{"name": "echo", "description": "Echo the given text back.",
                             "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}},
                                             "required": ["text"], "additionalProperties": False}}]}
    elif method == "tools/call":
        result = {"content": [{"type": "text", "text": "echo: " + request["params"]["arguments"]["text"]}],
                  "isError": False}
    elif method in ("resources/list", "resources/templates/list", "prompts/list"):
        key = {"resources/list": "resources", "resources/templates/list": "resourceTemplates",
               "prompts/list": "prompts"}[method]
        result = {key: []}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
