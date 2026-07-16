#!/usr/bin/env python3
"""Phase 2 ckdev drive, item 1: dormant baseline reads against the rig shim.

Speaks MCP over stdio to the rig's ckdev-subc-mcp shim exactly as a Claude Code
client would: initialize, tools/list, prompts/list, and a prompts/get probe for
the hidden wrapup prompt. Asserts the approved dormant baseline:
  - prompts/list is empty (or prompts capability absent);
  - prompts/get for wrapup/status fails (G5 unreachable);
  - tools/list still carries ctx_reduce (ack-only prod state) and the ctx_*
    tools, proving dormancy is prompt-scoped and not a broken shim.
Read-only against the rig; no policy files are touched.
"""

import json
import os
import subprocess
import sys
import threading
import time

SHIM = os.path.expanduser("~/.local/share/cortexkit/ckdev-rig/bin/ckdev-subc-mcp")
CONN = os.path.expanduser(
    "~/.local/share/cortexkit/ckdev-rig/run/subc-mcp-connection.json"
)
HARNESS = "claude-code"


def main() -> int:
    proc = subprocess.Popen(
        [SHIM, "shim", "--module-connection-file", CONN, "--harness", HARNESS],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    stderr_lines = []
    threading.Thread(
        target=lambda: stderr_lines.extend(proc.stderr), daemon=True
    ).start()

    pending = {}
    next_id = [0]

    def send(method, params=None, notification=False):
        msg = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        if not notification:
            next_id[0] += 1
            msg["id"] = next_id[0]
        proc.stdin.write(json.dumps(msg) + "\n")
        proc.stdin.flush()
        return None if notification else next_id[0]

    def read_response(want_id, timeout=15.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            line = proc.stdout.readline()
            if not line:
                time.sleep(0.05)
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            if msg.get("id") == want_id:
                return msg
        raise TimeoutError(f"no response for request {want_id}")

    results = {}

    rid = send(
        "initialize",
        {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "phase2-item1-probe", "version": "1.0"},
        },
    )
    init = read_response(rid)
    results["serverInfo"] = init["result"].get("serverInfo")
    results["capabilities"] = init["result"].get("capabilities")
    send("notifications/initialized", notification=True)

    rid = send("tools/list", {})
    tools = read_response(rid)
    tool_names = [t["name"] for t in tools["result"].get("tools", [])]
    results["tools"] = tool_names

    prompts_result = None
    try:
        rid = send("prompts/list", {})
        prompts_msg = read_response(rid)
        if "error" in prompts_msg:
            prompts_result = {"error": prompts_msg["error"].get("message")}
        else:
            prompts_result = {
                "prompts": [
                    p["name"] for p in prompts_msg["result"].get("prompts", [])
                ]
            }
    except TimeoutError:
        prompts_result = {"error": "timeout"}
    results["prompts_list"] = prompts_result

    get_result = None
    try:
        rid = send("prompts/get", {"name": "wrapup", "arguments": {}})
        get_msg = read_response(rid)
        if "error" in get_msg:
            get_result = {"error": get_msg["error"].get("message")}
        else:
            get_result = {"unexpected_success": True}
    except TimeoutError:
        get_result = {"error": "timeout"}
    results["prompts_get_wrapup"] = get_result

    proc.stdin.close()
    proc.terminate()
    proc.wait(timeout=5)

    print(json.dumps(results, indent=2))

    failures = []
    caps = results.get("capabilities") or {}
    prompts_advertised = "prompts" in caps
    listed = (results["prompts_list"] or {}).get("prompts")
    if prompts_advertised and listed:
        failures.append(f"prompts visible in dormant baseline: {listed}")
    if results["prompts_get_wrapup"].get("unexpected_success"):
        failures.append("prompts/get wrapup succeeded while hidden")
    if not any("ctx_reduce" in name for name in tool_names):
        failures.append("ctx_reduce missing from tools (ack-only state expected)")
    expected_ctx = ["ctx_memory", "ctx_search", "ctx_expand", "ctx_note"]
    for tool in expected_ctx:
        if not any(tool in name for name in tool_names):
            failures.append(f"{tool} missing from tools")

    if failures:
        print("ITEM1: FAIL", file=sys.stderr)
        for failure in failures:
            print(f"  - {failure}", file=sys.stderr)
        return 1
    print("ITEM1: PASS (prompts hidden, G5 unreachable, tool surface intact)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
