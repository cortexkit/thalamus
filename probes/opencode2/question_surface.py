#!/usr/bin/env python3
"""Measure OpenCode 2 question/UI surfaces against a dummy loopback provider.

Run with an explicit private executable; never resolve the operator's OpenCode
from PATH. Each case retains its own home, server, traffic, and history so that
an absent notice can be checked against a real, nonempty conversation.
"""
import argparse
import base64
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast

HERE = Path(__file__).resolve().parent
RUNTIME = HERE / ".question-surface-runtime"
sys.path.insert(0, str(HERE.parent / "opencode"))
from process_guard import ProcessGroupManager, ensure_private_port  # type: ignore[reportMissingImports]  # noqa: E402


def listener():
    result = subprocess.run(["/usr/sbin/lsof", "-nP", "-iTCP:9999", "-sTCP:LISTEN"],
                            capture_output=True, text=True)
    if result.returncode not in (0, 1):
        raise RuntimeError(result.stderr)
    return result.stdout


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    ensure_private_port(port)
    return port


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


class ProviderServer(ThreadingHTTPServer):
    root: Path


class Provider(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        with (cast(ProviderServer, self.server).root / "requests.jsonl").open("a") as out:
            out.write(json.dumps({"time": time.time(), "path": self.path, "body": body}) + "\n")
        messages = body.get("messages", [])
        # Only the latest user turn controls the response; old tool results must
        # not suppress a new question in a reused interactive session.
        start = max((i for i, m in enumerate(messages) if m.get("role") == "user"), default=0)
        recent = messages[start:]
        text = json.dumps(recent)
        message = {"role": "assistant", "content": "PROBE_AFTER_TOOL"}
        finish = "stop"
        if not any(m.get("role") == "tool" for m in recent):
            marker = next((m for m in ("PLUGIN_PERMISSION_WAIT", "PLUGIN_PERMISSION", "PLUGIN_QUESTION", "PLUGIN_FORM", "TOOL_REFUSE", "NOTICE") if m in text), "PROBE_HISTORY_CONTROL")
            name, args = "probe_echo", {"text": marker}
            if "NATIVE_QUESTION" in text:
                name, args = "question", {"questions": [{
                    "header": "Fixture", "question": "What should the fixture record?",
                    "options": [{"label": "Alpha", "description": "First fixture choice"},
                                {"label": "Beta", "description": "Second fixture choice"}]}]}
            message = {"role": "assistant", "content": None, "tool_calls": [{
                "index": 0, "id": "call_fixture_" + str(time.time_ns()), "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)}}]}
            finish = "tool_calls"
        usage = {"prompt_tokens": 20, "completion_tokens": 5, "total_tokens": 25}
        try:
            self.send_response(200)
            if body.get("stream"):
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                common = {"id": "chatcmpl-fixture", "object": "chat.completion.chunk", "created": 1, "model": "probe"}
                chunks = [dict(common, choices=[{"index": 0, "delta": message, "finish_reason": None}]),
                          dict(common, choices=[{"index": 0, "delta": {}, "finish_reason": finish}], usage=usage)]
                self.wfile.write(("".join("data: " + json.dumps(c) + "\n\n" for c in chunks) + "data: [DONE]\n\n").encode())
            else:
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"id": "chatcmpl-fixture", "object": "chat.completion", "created": 1,
                                            "model": "probe", "usage": usage, "choices": [{
                                                "index": 0, "message": message, "finish_reason": finish}]}).encode())
        except (BrokenPipeError, ConnectionResetError):
            pass


def request(root, method, path, body=None):
    launch = json.loads((root / "launch.json").read_text())
    if launch["port"] == 9999 or not path.startswith("/api/"):
        raise ValueError("Only private /api/ routes are permitted")
    data = None if body is None else json.dumps(body).encode()
    headers = {"Authorization": "Basic " + base64.b64encode(b"opencode:question-surface-dummy").decode(),
               "Content-Type": "application/json"}
    req = urllib.request.Request("http://127.0.0.1:%d%s" % (launch["port"], path), data, headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            raw = response.read().decode()
            value = json.loads(raw) if raw else None
            return response.status, value
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def collect_events(root):
    launch = json.loads((root / "launch.json").read_text())
    auth = base64.b64encode(b"opencode:question-surface-dummy").decode()
    req = urllib.request.Request("http://127.0.0.1:%d/api/event" % launch["port"],
                                 headers={"Authorization": "Basic " + auth})
    try:
        with urllib.request.urlopen(req, timeout=3600) as stream, (root / "events.jsonl").open("w") as out:
            for line in stream:
                if line.startswith(b"data:"):
                    event = json.loads(line[5:])
                    out.write(json.dumps(event) + "\n")
                    out.flush()
    except (OSError, ValueError) as error:
        (root / "events-exit.txt").write_text(str(error))


def snapshot(root):
    entries = [json.loads(line) for line in (root / "plugin.jsonl").read_text().splitlines()]
    sessions = {e["value"]["sessionID"] for e in entries if e["kind"] == "context"}
    for sid in sorted(sessions):
        for suffix in ("message?limit=200&order=asc", "context", "permission"):
            status, body = request(root, "GET", "/api/session/%s/%s" % (sid, suffix))
            save(root / (sid + "-" + suffix.split("?")[0] + ".json"), {"status": status, "body": body})
    print("SNAPSHOT", len(sessions), "sessions", flush=True)


def evidence(root):
    """Count real message contents, not the fixture source containing markers."""
    launch = json.loads((root / "launch.json").read_text())
    requests = [json.loads(line) for line in (root / "requests.jsonl").read_text().splitlines()]
    plugin = [json.loads(line) for line in (root / "plugin.jsonl").read_text().splitlines()]
    sources = {"provider_messages": json.dumps([r["body"]["messages"] for r in requests])}
    for kind in ("message", "context"):
        files = sorted(root.glob("ses_*-" + kind + ".json"))
        if not files:
            raise ValueError("Missing saved " + kind + "; run --snapshot while the server is live")
        values = [json.loads(path.read_text()) for path in files]
        if any(value["status"] != 200 for value in values):
            raise ValueError("A saved " + kind + " request failed")
        sources[kind] = json.dumps([value["body"] for value in values])
    sentinels = ("PROBE_EPHEMERAL_TOAST", "PROBE_HISTORY_CONTROL:NOTICE", "PROBE_TOOL_REFUSAL_REASON",
                 "PROBE_NATIVE_FREE_TEXT", "PROBE_MODULE_FREE_TEXT", "CONTEXT_REFUSE")
    print(json.dumps({"version": launch["version"], "port": launch["port"],
                      "provider_requests": len(requests),
                      "counts": {kind: {text: value.count(text) for text in sentinels}
                                 for kind, value in sources.items()},
                      "executed_inputs": [e["value"]["input"] for e in plugin if e["kind"] == "executed"],
                      "exit": json.loads((root / "exit.json").read_text())}, indent=2))


def run(args, manager=None):
    manager = manager or ProcessGroupManager("opencode2-question-surface", private_dir=RUNTIME,
                                              ledger_name="python-host-process-ledger.json")
    root = RUNTIME / args.case
    root.mkdir(parents=True, mode=0o700)
    before = listener()
    (root / "listener-before.txt").write_text(before)
    for name in ("home", "config", "data", "state", "cache", "tmp", "work", "plugin"):
        (root / name).mkdir(mode=0o700)
    (root / "config" / "opencode").mkdir(mode=0o700)
    # The serve --service command reads its credential from this file, so save
    # the dummy password here as well as setting OPENCODE_PASSWORD.
    save(root / "config" / "opencode" / "service.json", {"password": "question-surface-dummy"})
    env = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "HOME": str(root / "home"),
           "XDG_CONFIG_HOME": str(root / "config"), "XDG_DATA_HOME": str(root / "data"),
           "XDG_STATE_HOME": str(root / "state"), "XDG_CACHE_HOME": str(root / "cache"),
           "TMPDIR": str(root / "tmp"), "TERM": "xterm-256color", "SHELL": "/bin/sh", "LANG": "en_US.UTF-8",
           "OPENCODE_CONFIG": str(root / "opencode.json"), "OPENCODE_PASSWORD": "question-surface-dummy",
           "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_MODELS_FETCH": "true",
           "OPENCODE_DISABLE_PROJECT_CONFIG": "true", "PROBE_PLUGIN_LOG": str(root / "plugin.jsonl")}
    binary = str(Path(args.binary).resolve())
    version = subprocess.check_output([binary, "--version"], env=env, cwd=root / "work", text=True).strip()
    if version != "opencode v2.0.26":
        raise ValueError("Expected opencode v2.0.26; got " + version)
    shutil.copyfile(HERE / "question_surface_plugin.mjs", root / "plugin" / "server.mjs")
    shutil.copyfile(HERE / "question_surface_tui.mjs", root / "plugin" / "tui.mjs")
    sdk = Path(args.sdk).resolve()
    if json.loads((sdk / "package.json").read_text()).get("version") != "2.0.26":
        raise ValueError("Expected the published @opencode/client 2.0.26 package")
    shutil.copytree(sdk, root / "plugin" / "node_modules" / "@opencode" / "client")
    provider = ProviderServer(("127.0.0.1", 0), Provider)
    provider.root = root
    threading.Thread(target=provider.serve_forever, daemon=True).start()
    config = {"model": "probe/probe", "enabled_providers": ["probe"],
              "permission": {"*": "allow", "fixture_permission": "ask"}, "compaction": {"auto": False},
              "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback fixture",
                                     "options": {"baseURL": "http://127.0.0.1:%d/v1" % provider.server_port, "apiKey": "dummy"},
                                     "models": {"probe": {"name": "Probe", "limit": {"context": 100000, "output": 1024}}}}},
              "plugin": [(root / "plugin").as_uri()]}
    save(root / "opencode.json", config)
    port = free_port()
    # The plugin's Service.discover reads the registration written by --service.
    # Keep that registration inside private XDG roots, without service start or
    # any other command that manages the person's installed service.
    ensure_private_port(port)
    command = [binary, "serve", "--service", "--hostname", "127.0.0.1", "--port", str(port),
               "--dir", str(root / "work"), "--print-logs"]
    launch = {"version": version, "command": command, "env": env, "cwd": str(root / "work"),
              "port": port, "provider_port": provider.server_port}
    save(root / "launch.json", launch)
    with (root / "server.log").open("w") as log:
        server = manager.start(command, runtime_dir=root, cwd=root / "work", env=env, stdout=log, stderr=log)
        save(root / "pids.json", {"server": server.pid, "driver": os.getpid()})
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("Private server exited; see server.log")
                try:
                    status, info = request(root, "GET", "/api/info")
                    if status == 200:
                        save(root / "info.json", info)
                        break
                except OSError:
                    pass
                time.sleep(0.1)
            else:
                raise RuntimeError("Private server did not become ready")
            threading.Thread(target=collect_events, args=(root,), daemon=True).start()
            print("READY", str(root), version, "server", port, "provider", provider.server_port, flush=True)
            tui = [binary, "--server", "http://127.0.0.1:%d" % port, str(root / "work")]
            launch["tui_command"] = tui
            save(root / "launch.json", launch)
            result = subprocess.run(tui, cwd=root / "work", env=env, check=False)
            save(root / "tui-exit.json", {"returncode": result.returncode})
        finally:
            try:
                if (root / "plugin.jsonl").exists() and server.poll() is None:
                    snapshot(root)
            finally:
                # Evidence collection must not leave a private server running if
                # a snapshot fails or the TUI is interrupted.
                try:
                    manager.stop(server)
                finally:
                    try:
                        manager.cleanup()
                    finally:
                        provider.shutdown()
                after = listener()
                (root / "listener-after.txt").write_text(after)
                save(root / "exit.json", {"server_returncode": server.returncode, "listener_unchanged": before == after})
                if before != after:
                    raise RuntimeError("Port 9999 listener changed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case")
    parser.add_argument("--binary", default=os.environ.get("THALAMUS_OPENCODE2_BIN"))
    parser.add_argument("--sdk", default=str(RUNTIME / "sdk" / "package"))
    parser.add_argument("--request", nargs=2, metavar=("METHOD", "PATH"))
    parser.add_argument("--body")
    parser.add_argument("--snapshot", action="store_true")
    parser.add_argument("--evidence", action="store_true")
    args = parser.parse_args()
    manager = ProcessGroupManager("opencode2-question-surface", private_dir=RUNTIME,
                                  ledger_name="python-host-process-ledger.json",
                                  allow_busy=bool(args.evidence or args.snapshot or args.request))
    try:
        if not args.case.replace("-", "").replace("_", "").isalnum():
            parser.error("case must be a simple fresh directory name")
        if args.evidence:
            evidence(RUNTIME / args.case)
        elif args.snapshot:
            snapshot(RUNTIME / args.case)
        elif args.request:
            method, path = args.request
            status, value = request(RUNTIME / args.case, method, path, json.loads(args.body) if args.body else None)
            print(json.dumps({"status": status, "body": value}, indent=2))
        elif not args.binary:
            parser.error("--binary or THALAMUS_OPENCODE2_BIN is required")
        else:
            run(args, manager)
    finally:
        manager.cleanup()


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode2-question-surface")
    main()
