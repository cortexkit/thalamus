#!/usr/bin/env python3
"""Minimal stdio MCP server that logs the identity context of every tool call.

Purpose: answer the CC-subagent facade questions Q2/Q3 —
  Q2: do CC subagents get MCP tool access at all?
  Q3: is a subagent-issued tools/call distinguishable from a parent one at the
      stdio shim (any env/field/timing signal), or is stdio identity-blind?

It exposes ONE tool (`ck_probe_ping`) and, on every JSON-RPC message plus every
tool call, appends a record to probes/mcp_probe.log capturing: the raw message,
the process argv, and the env vars that could carry conversation identity
(CK_INSTANCE_TOKEN, any CLAUDE*/CC*/SESSION* var). If the parent and a subagent
both call the tool and the log shows NO distinguishing signal, Q3 = confirmed
identity-blind (the strong prior).

Speaks just enough MCP (2024-11-05 / 2025-06-18 tolerant): initialize,
notifications/initialized, tools/list, tools/call. Line-delimited JSON-RPC.
"""

import json
import os
import sys
import time

LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mcp_probe.log")


def log(event, extra=None):
    rec = {
        "t_ms": int(time.time() * 1000),
        "event": event,
        "argv": sys.argv,
        "identity_env": {
            k: v
            for k, v in os.environ.items()
            if any(s in k.upper() for s in ("CK_INSTANCE", "CLAUDE", "SESSION", "AGENT", "CODEX"))
        },
    }
    if extra is not None:
        rec["extra"] = extra
    with open(LOG, "a") as f:
        f.write(json.dumps(rec) + "\n")


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def main():
    log("server_start")
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        method = msg.get("method")
        mid = msg.get("id")
        log("recv", {"method": method, "id": mid, "raw": msg})

        if method == "initialize":
            send({
                "jsonrpc": "2.0",
                "id": mid,
                "result": {
                    "protocolVersion": msg.get("params", {}).get("protocolVersion", "2024-11-05"),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "ck-identity-probe", "version": "0.1"},
                },
            })
        elif method == "notifications/initialized":
            pass  # notification, no reply
        elif method == "tools/list":
            send({
                "jsonrpc": "2.0",
                "id": mid,
                "result": {
                    "tools": [{
                        "name": "ck_probe_ping",
                        "description": "Identity probe: returns a fixed token. Call when asked to ping.",
                        "inputSchema": {"type": "object", "properties": {}},
                    }]
                },
            })
        elif method == "tools/call":
            # THE load-bearing record: what identity context does a tool call carry?
            log("tools_call", {"params": msg.get("params", {})})
            send({
                "jsonrpc": "2.0",
                "id": mid,
                "result": {"content": [{"type": "text", "text": "CK-PROBE-PONG"}]},
            })
        elif mid is not None:
            send({"jsonrpc": "2.0", "id": mid, "result": {}})


if __name__ == "__main__":
    main()
