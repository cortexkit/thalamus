#!/usr/bin/env python3
"""Test stand-in for Pi 1.3.0 in RPC mode, driven by options.json beside it.

- `--version` prints `version` (default 1.3.0) and exits with `version_exit` (default 0),
  noting its PID in version-pid.txt so the test can find that call's environment.
- Otherwise it records its argv, working directory and what the bridge token descriptor
  holds in captured-<pid>.json, answers `get_state` on stdin, and exits 0 on stdin end
  unless `ignore_eof`. SIGTERM exits 143 unless `ignore_term`. Both events are appended to
  events-<pid>.txt, so a test can see which stop steps the child actually observed.
"""
import json
import os
import select
import signal
import stat
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, "options.json")) as handle:
    OPTIONS = json.load(handle)
PID = os.getpid()


def note(event):
    with open(os.path.join(HERE, "events-%d.txt" % PID), "a") as handle:
        handle.write(event + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def read_token():
    """What the inherited descriptor carries, read until end of file or 3 seconds."""
    named = os.environ.get("THALAMUS_BRIDGE_TOKEN_FD")
    if named is None:
        return None
    fd = int(named)
    try:
        mode = os.fstat(fd).st_mode
    except OSError:
        return {"open": False}
    data = b""
    eof = False
    deadline = time.monotonic() + 3
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        ready, _, _ = select.select([fd], [], [], remaining)
        if not ready:
            break
        chunk = os.read(fd, 4096)
        if not chunk:
            eof = True
            break
        data += chunk
    os.close(fd)
    return {"open": True, "fifo": stat.S_ISFIFO(mode), "eof": eof, "token": data.decode()}


if sys.argv[1:] == ["--version"]:
    with open(os.path.join(HERE, "version-pid.txt"), "w") as handle:
        handle.write(str(PID))
    sys.stdout.write(OPTIONS.get("version", "1.3.0") + "\n")
    sys.exit(OPTIONS.get("version_exit", 0))


def on_term(signum, frame):
    note("term")
    if not OPTIONS.get("ignore_term"):
        os._exit(143)


signal.signal(signal.SIGTERM, on_term)
captured = {"argv": sys.argv[1:], "cwd": os.getcwd(), "token_fd": read_token()}
pending = os.path.join(HERE, "captured-%d.pending" % PID)
with open(pending, "w") as handle:
    json.dump(captured, handle)
os.rename(pending, os.path.join(HERE, "captured-%d.json" % PID))
if OPTIONS.get("stderr_env"):
    # Place the secret across the launcher's first pipe-read boundary.
    os.write(2, b"x" * 8188 + os.environ[OPTIONS["stderr_env"]].encode() + b": after\n")

argv = sys.argv[1:]
session_id = argv[argv.index("--session-id") + 1] if "--session-id" in argv else None
stdin = sys.stdin.buffer
while True:
    line = stdin.readline()
    if not line:
        break
    command = json.loads(line)
    response = {"type": "response", "id": command.get("id"), "command": command.get("type"),
                "success": True, "data": {"sessionId": session_id}}
    sys.stdout.write(json.dumps(response) + "\n")
    sys.stdout.flush()
note("eof")
if OPTIONS.get("ignore_eof"):
    while True:
        time.sleep(3600)
sys.exit(0)
