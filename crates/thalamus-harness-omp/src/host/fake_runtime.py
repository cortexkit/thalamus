#!/usr/bin/python3
"""Private fake Bun/OMP used only by the Rust host boundary tests."""
import json
import os
import socket
import sys
import signal
import time

if sys.argv[1:] == ["--version"]:
    print("1.4.2")
    raise SystemExit(0)

with open(sys.argv[1], encoding="utf-8") as source:
    mode = source.read().strip()
if sys.argv[-1] == "--version":
    print("omp/18.10.4" if mode == "wrong-version" else "omp/18.11.1")
    raise SystemExit(1 if mode == "version-exit-failure" else 0)

if mode == "owner-death":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.alarm(8)

root = os.path.dirname(os.environ["PI_CODING_AGENT_DIR"])
with open(os.path.join(root, "fake-launched"), "w", encoding="utf-8") as out:
    json.dump({"env": dict(os.environ), "argv": sys.argv}, out)
if mode == "load-failure":
    raise SystemExit(1)
if mode == "no-handshake":
    raise SystemExit(0)
token_fd = int(os.environ["THALAMUS_OMP_TOKEN_FD"])
with os.fdopen(token_fd) as pipe:
    token = pipe.read()
with socket.socket(socket.AF_UNIX) as bridge:
    bridge.connect(os.environ["THALAMUS_OMP_BRIDGE"])
    bridge.sendall((json.dumps({"token": "bad" if mode == "bad-auth" else token,
                               "omp": "omp/18.11.1", "tools": [], "pid": os.getpid()}) + "\n").encode())
    if not bridge.recv(512):
        raise SystemExit(1)
session_id = "native-generated-id"
session_file = os.path.join(root, "sessions", "native.jsonl")
with open(session_file, "w", encoding="utf-8") as out:
    out.write(json.dumps({"type": "session", "id": session_id}) + "\n")

def emit(value):
    print(json.dumps(value), flush=True)

emit({"type": "ready", "protocolVersion": 1, "supportedProtocolVersions": [1, 2],
      "maxFrameBytes": 1048576, "maxReassembledFrameBytes": 67108864})
for line in sys.stdin:
    request = json.loads(line)
    reply = {"id": request["id"], "type": "response", "command": request["type"], "success": True}
    if request["type"] == "get_state":
        reply["data"] = {"model": {"api": "openai-completions", "provider": "thalamus", "id": "fixture",
                                  "baseUrl": os.environ["THALAMUS_OMP_MODEL_BASE_URL"]},
                         "sessionId": session_id, "sessionFile": session_file,
                         "autoCompactionEnabled": False, "isStreaming": False,
                         "isCompacting": False, "isSettled": True,
                         "queuedMessageCount": 0, "hasPendingAsyncWork": False}
    if request["type"] == "abort_and_restore_queue":
        reply["data"] = {"steering": [], "followUp": [{"text": "RESTORE_FOLLOW"}]}
    if mode == "wrong-correlation" and request["type"] == "prompt":
        reply["id"] = "not-the-request"
    emit(reply)
    if request["type"] == "prompt":
        with open(os.path.join(root, "fake-prompt"), "w", encoding="utf-8") as out:
            out.write(request["message"])
        emit({"type": "prompt_result", "id": request["id"], "agentInvoked": True,
              "status": "completed", "sessionSettled": True})
        emit({"type": "session_settled"})

if mode == "owner-death":
    time.sleep(8)
