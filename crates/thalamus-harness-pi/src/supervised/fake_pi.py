import json
import os
import pathlib
import sys

base = pathlib.Path(__file__).parent
options = json.loads((base / "options.json").read_text())
root = pathlib.Path(os.environ["HOME"]).parent.parent
binding = json.loads((root / "binding.json").read_text())
with (base / "actions.jsonl").open("a") as output:
    output.write(json.dumps({"argv": sys.argv[1:], "binding": binding}) + "\n")
if sys.argv[1:] == ["--node-version"]:
    print(options.get("node_version", "v24.21.0"))
    sys.exit(0)
if sys.argv[1:] == ["--version"]:
    print(options.get("pi_version", "1.3.0"))
    sys.exit(0)

args = sys.argv[1:]
sessions = pathlib.Path(args[args.index("--session-dir") + 1])
session_id = binding["native_session_id"]
session_file = pathlib.Path(args[args.index("--session") + 1]) if "--session" in args else sessions / "pi-selected.jsonl"
with (base / "launch.json").open("w") as output:
    json.dump({"argv": args, "env": dict(os.environ)}, output)
fd = int(os.environ["THALAMUS_BRIDGE_TOKEN_FD"])
token = os.read(fd, 4096)
os.close(fd)
for key in list(os.environ):
    if key.startswith(("THALAMUS_BRIDGE_", "THALAMUS_PI_")):
        del os.environ[key]
with (base / "scrubbed.json").open("w") as output:
    json.dump({"env": dict(os.environ), "token_read": bool(token)}, output)

if options.get("write_session") and not session_file.exists():
    header = json.loads((base / "session.json").read_text())
    header.update(id=session_id, cwd=os.getcwd())
    session_file.write_text(json.dumps(header) + "\n")

settings = json.loads((pathlib.Path(os.environ["PI_CODING_AGENT_DIR"]) / "settings.json").read_text())
hello = {"type": "thalamus_lifecycle", "protocol": "thalamus-pi-lifecycle/v1", "version": "1",
         "pi_version": "1.3.0", "generation": str(binding["generation"]), "session_id": session_id,
         "capabilities": {"settings_assertion": True, "no_turns": True, "token_fd_closed": True},
         "effective_settings": settings, "global_settings": settings, "project_trusted": False}
hello.update(options.get("hello", {}))
if not options.get("missing_extension"):
    print(json.dumps({"type": "extension_ui_request", "id": "fixture-notify", "method": "notify", "message": json.dumps(hello)}), flush=True)

for line in sys.stdin:
    command = json.loads(line)
    with (base / "commands.jsonl").open("a") as output:
        output.write(json.dumps(command) + "\n")
    name = command["type"]
    data = None
    if name == "get_state":
        data = json.loads((base / "state.json").read_text())
        data.update(sessionFile=str(session_file), sessionId=session_id)
        data.update(options.get("state", {}))
    elif name == "clear_queue":
        data = {"steering": [], "followUp": []}
    elif name != "abort":
        raise RuntimeError("unexpected command: " + name)
    print(json.dumps({"type": "response", "id": command["id"], "command": name,
                      "success": name != options.get("refuse"), "data": data}), flush=True)
(base / "eof").write_text("clean EOF")
