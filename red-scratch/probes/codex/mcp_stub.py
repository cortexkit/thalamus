#!/usr/bin/env python3
"""Synthetic stdio MCP tool front; records only probe JSON and echoes arguments."""
import json
from pathlib import Path
import sys

log = Path(sys.argv[1])
for line in sys.stdin:
    request = json.loads(line)
    with log.open("a") as f:
        f.write(json.dumps(request) + "\n")
    if "id" not in request:
        continue
    method = request["method"]
    if method == "initialize":
        result = {"protocolVersion": request["params"]["protocolVersion"],
                  "capabilities": {"tools": {}}, "serverInfo": {"name": "probe-front", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": [{"name": "echo", "description": "Echo a synthetic probe string",
                  "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}},
                                  "required": ["text"], "additionalProperties": False}}]}
    elif method == "tools/call":
        result = {"content": [{"type": "text", "text": "MCP_ECHO:" + request["params"]["arguments"]["text"]}],
                  "isError": False}
    elif method in ("resources/list", "resources/templates/list"):
        result = {"resources" if method == "resources/list" else "resourceTemplates": []}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
