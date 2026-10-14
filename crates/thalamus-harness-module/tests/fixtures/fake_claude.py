#!/usr/bin/python3
"""Scripted stream-json host with the runner fixture's lifecycle and result frames."""
import json
import os
import pathlib
import sys
import urllib.request

os.umask(0o077)
if sys.argv[1:] == ["--version"]:
    print("2.1.291 (Claude Code)")
    sys.exit(0)
args = sys.argv[1:]
native = args[args.index("--session-id") + 1]
model = args[args.index("--model") + 1]
config = pathlib.Path(os.environ["CLAUDE_CONFIG_DIR"])
slug = "".join(c if c.isascii() and c.isalnum() else "-" for c in str(pathlib.Path.cwd()))
folder = config / "projects" / slug
folder.mkdir(parents=True, mode=0o700)
transcript = folder / (native + ".jsonl")
home = pathlib.Path(os.environ["HOME"])
(home / "launch-env.json").write_text(json.dumps(dict(os.environ)))
(home / "launch-args.json").write_text(json.dumps(args))
initialized = False
pending = []

def emit(value):
    print(json.dumps(value), flush=True)

def lifecycle(uuid, state):
    emit({"type": "command_lifecycle", "command_uuid": uuid, "state": state})

def finish(interrupted=False):
    emit({"type": "result", "subtype": "error_during_execution" if interrupted else "success",
          "terminal_reason": "aborted_streaming" if interrupted else "completed",
          "is_error": interrupted, "user_message_uuids": pending[:]})
    for uuid in pending:
        lifecycle(uuid, "cancelled" if interrupted else "completed")
    pending.clear()

for line in sys.stdin:
    value = json.loads(line)
    with (home / "received.jsonl").open("a") as log:
        log.write(json.dumps(value) + "\n")
    if value["type"] == "control_request":
        sub = value["request"]["subtype"]
        emit({"type": "control_response", "response": {"subtype": "success", "request_id": value["request_id"], "response": {"still_queued": []}}})
        if sub == "interrupt" and pending:
            finish(True)
        continue
    if value["type"] != "user":
        continue
    if not initialized:
        plugins = [{"name": "thalamus", "source": "thalamus@inline"}]
        if pathlib.Path("bad-init").exists():
            plugins.append({"name": "foreign", "source": "foreign@user"})
        emit({"type": "system", "subtype": "init", "model": model, "plugins": plugins,
              "mcp_servers": [{"name": "thalamus", "status": "connected"}], "setting_sources": []})
        initialized = True
    uuid = value["uuid"]
    text = value["message"]["content"]
    if isinstance(text, list):
        text = "".join(b.get("text", "") for b in text)
    lifecycle(uuid, "queued")
    lifecycle(uuid, "started")
    with transcript.open("a") as out:
        out.write(json.dumps({"uuid": uuid, "type": "user", "message": {"role": "user", "content": text}}) + "\n")
    pending.append(uuid)
    if text == "MCP":
        tool_id = "module-tool-use"
        emit({"type": "assistant", "message": {"role": "assistant", "content": [{"type": "tool_use", "id": tool_id, "name": "mcp__thalamus__read", "input": {}}]}, "parent_tool_use_id": None})
        mcp = json.loads(pathlib.Path(args[args.index("--mcp-config") + 1]).read_text())["mcpServers"]["thalamus"]
        body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "read", "arguments": {"filePath": "example"}, "_meta": {"claudecode/toolUseId": tool_id}}}
        request = urllib.request.Request(mcp["url"], data=json.dumps(body).encode(), headers={**mcp["headers"], "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=30) as reply:
            (home / "mcp-result.json").write_bytes(reply.read())
    if text != "HOLD":
        finish()
