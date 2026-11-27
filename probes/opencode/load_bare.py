#!/usr/bin/env python3
"""What many worker-shaped sessions at once cost a bare OpenCode 2 server: no plugin and
no runner, only OpenCode and the stand-in model. Each session runs one turn of six
`bash` steps and an answer (`LOAD_TURN` in the stand-in model), every session in its own
project folder. Prints the server's CPU per model step at each session count in
THALAMUS_LOAD_SESSIONS (default 8), for comparison with the runner's real-host
measurement (`load::opencode2_server_cost_by_concurrent_capped_sessions`). Linux only
(reads /proc); OpenCode 2 in THALAMUS_OPENCODE2_BIN.
"""
import json
import os
import secrets
import shutil
import sys
import threading
import time
import uuid
from http.server import ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import probe  # noqa: E402
from probe import Mock, free_port, request  # noqa: E402
from process_guard import ProcessGroupManager  # noqa: E402

STEPS = 7  # six tool steps and the answer


def cpu_ms(pid: int) -> int:
    stat = Path(f"/proc/{pid}/stat").read_text()
    fields = stat[stat.rindex(")") + 2:].split(" ")
    # The process's user-time and system-time counters (utime, stime), in clock ticks of
    # 10 ms on the Linux build server.
    return (int(fields[11]) + int(fields[12])) * 10


def message_id() -> str:
    """A message id in OpenCode 2's form: six bytes of time as hex, fourteen base-62."""
    now = int(time.time() * 1000) * 0x1000 + secrets.randbelow(0x1000)
    chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    return "msg_%012x%s" % (now & 0xFFFFFFFFFFFF, "".join(secrets.choice(chars) for _ in range(14)))


def requests_for(session: str) -> int:
    return sum(
        1
        for capture in list(Mock.requests)
        if capture["headers"].get("x-opencode-session-id", capture["headers"].get("x-session-id")) == session
    )


def run(binary: str, n: int) -> None:
    manager = ProcessGroupManager("opencode-load-bare")
    root = manager.new_runtime_dir(prefix="thalamus-opencode-load-")
    mock = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
    threading.Thread(target=mock.serve_forever, daemon=True).start()
    process = None
    try:
        home = root / "home"
        home.mkdir()
        config = {
            "$schema": "https://opencode.ai/config.json", "model": "probe/probe", "permission": "allow",
            "enabled_providers": ["probe"],
            "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback probe",
                                    "options": {"baseURL": "http://127.0.0.1:%s/v1" % mock.server_port,
                                                "apiKey": "fake"},
                                    "models": {"probe": {"name": "Probe",
                                                         "limit": {"context": 32768, "output": 1024}}}}},
        }
        config_path = root / "opencode.json"
        config_path.write_text(json.dumps(config))
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("OPENCODE_") and key not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        probe.DEFAULT_PASSWORD = secrets.token_hex(16)
        env.update({"HOME": str(home), "XDG_CONFIG_HOME": str(root / "config"),
                    "XDG_DATA_HOME": str(root / "data"), "XDG_STATE_HOME": str(root / "state"),
                    "XDG_CACHE_HOME": str(root / "cache"), "OPENCODE_CONFIG": str(config_path),
                    "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true",
                    "OPENCODE_SERVER_PASSWORD": probe.DEFAULT_PASSWORD})
        port = free_port()
        log = (root / "server.log").open("w+")
        work = root / "work"
        work.mkdir()
        # The process guard proves a host is its own by its executable's path, which must
        # lie inside the private folder, and OpenCode 2's `serve` takes no folder flag:
        # start a copy of the executable placed there.
        copy = root / "opencode"
        shutil.copy2(binary, copy)
        process = manager.start([str(copy), "serve", "--hostname", "127.0.0.1", "--port", str(port)],
                                runtime_dir=root, env=env, cwd=work, stdout=log, stderr=log)
        base = "http://127.0.0.1:%s" % port
        deadline = time.monotonic() + 180
        while True:
            try:
                if request(base, "GET", "/global/health")[0] == 200:
                    break
            except OSError:
                pass  # not listening yet
            if time.monotonic() > deadline or process.poll() is not None:
                log.flush()
                raise RuntimeError("the server never answered its health check (exit %s):\n%s" % (
                    process.poll(), (root / "server.log").read_text()[-4000:]))
            time.sleep(0.1)

        def session(i: int) -> str:
            folder = root / ("project-%d" % i)
            folder.mkdir()
            sid = "ses_" + uuid.uuid4().hex
            status, body = request(base, "POST", "/api/session", {
                "id": sid, "location": {"directory": str(folder)},
                "model": {"providerID": "probe", "id": "probe"}})
            if status >= 300:
                raise RuntimeError("session create refused: %s %s" % (status, body))
            return sid

        def prompt(sid: str, text: str) -> None:
            status, body = request(base, "POST", "/api/session/%s/prompt" % sid,
                                   {"id": message_id(), "text": text, "delivery": "queue"})
            if status >= 300:
                raise RuntimeError("prompt refused: %s %s" % (status, body))

        def finish(sessions, limit_s: float) -> None:
            deadline = time.monotonic() + limit_s
            while any(requests_for(sid) < STEPS for sid in sessions):
                if time.monotonic() > deadline:
                    raise RuntimeError("turns did not finish: %s" % [requests_for(s) for s in sessions])
                time.sleep(0.05)

        # One turn first, so the server and its first folder are up.
        warm = session(-1)
        prompt(warm, "LOAD_TURN warm")
        finish([warm], 300)
        time.sleep(1)
        sessions = [session(i) for i in range(n)]
        before = cpu_ms(process.pid)
        started = time.monotonic()
        for i, sid in enumerate(sessions):
            prompt(sid, "LOAD_TURN %d" % i)
        finish(sessions, 900)
        wall_ms = int((time.monotonic() - started) * 1000)
        server_ms = cpu_ms(process.pid) - before
        steps = n * STEPS
        print("LOAD_BARE sessions=%d steps=%d wall_ms=%d server_cpu_ms=%d server_cpu_share=%.2f "
              "server_cpu_per_step_ms=%d" % (n, steps, wall_ms, server_ms, server_ms / wall_ms,
                                             server_ms // steps), flush=True)
    finally:
        try:
            if process:
                manager.stop(process)
        finally:
            manager.cleanup()
            mock.shutdown()
            mock.server_close()
            Mock.requests.clear()
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    binary = os.environ["THALAMUS_OPENCODE2_BIN"]
    for count in os.environ.get("THALAMUS_LOAD_SESSIONS", "8").split(","):
        run(binary, int(count))
