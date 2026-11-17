#!/usr/bin/env python3
"""Rehearse reloads on isolated, pinned Linux hosts; never uses an installed login."""
import argparse
import base64
import concurrent.futures
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
TOKEN = "a" * 64  # Public stand-in credential, valid only on the probe's loopback server.


def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def wait_for(predicate, description, seconds=30):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise TimeoutError(description)


def request(base, method, path, body=None, timeout=45) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json", "Authorization": "Basic " + base64.b64encode(b"opencode:swap-public-password").decode()})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            text = response.read().decode()
            return response.status, json.loads(text) if text else None
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def rows(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


class Capture:
    def __init__(self, root):
        self.root = root
        self.lock = threading.Lock()
        self.held = threading.Event()
        self.release = threading.Event()
        self.hold = False
        self.records = []
        self.api = ""
        self.plain_answer = False

    def log(self, kind, **fields):
        value = {"at_ms": time.time_ns() // 1_000_000, "kind": kind, **fields}
        with self.lock:
            self.records.append(value)
            with (self.root / "driver.jsonl").open("a") as stream:
                stream.write(json.dumps(value) + "\n")
        visible = {key: item for key, item in value.items() if key != "body"}
        print(json.dumps(visible), flush=True)
        return value

    def start(self):
        capture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path.startswith("/oc2/"):
                    ok = self.headers.get("authorization") == "Bearer " + TOKEN
                    capture.log("bridge", path=self.path, authorized=ok, body=body)
                    if not ok:
                        return self.reply({"error": "not_admitted"}, 401)
                    if self.path == "/oc2/surface":
                        surface = {"managed": True, "generation": 1,
                            "system_text": "Isolated plugin swap stand-in. Call probe_tick three times, then finish.",
                            "tools": [{"name": "probe_tick", "description": "Record a probe tick",
                                       "input_schema": {"type": "object", "properties": {}}}],
                            "asks": {"act": True, "set_up": True}, "run_start": {"asks": None}}
                        if body.get("step"):
                            surface["plan"] = capture.plan(body["session_id"], body.get("newest"))
                            surface["view_version"] = 1
                        return self.reply(surface)
                    if self.path == "/oc2/pre_user":
                        return self.reply({"blocks": body["blocks"]})
                    if self.path == "/oc2/outbox":
                        return self.reply({"acks": [{"acked": True} for _ in body["entries"]]})
                    if self.path == "/oc2/tools/execute":
                        return self.reply({"accepted": True, "result": {"outcome": "completed", "result": "TICK"}})
                    return self.reply({"accepted": True})
                messages = body.get("messages", [])
                last_user = max((i for i, m in enumerate(messages) if m.get("role") == "user"), default=-1)
                tools = sum(m.get("role") == "tool" for m in messages[last_user + 1:])
                capture.log("model", tools=tools, body=body)
                if capture.hold and tools == 1:
                    capture.hold = False
                    capture.log("model_hold")
                    capture.held.set()
                    if not capture.release.wait(20):
                        capture.log("hold_deadline")
                    capture.release.clear()
                    capture.held.clear()
                delta = {"role": "assistant", "content": "SWAP_DONE"}
                finish = "stop"
                if tools < 3 and not capture.plain_answer:
                    delta = {"role": "assistant", "content": None, "tool_calls": [{
                        "index": 0, "id": f"call_swap_{tools}", "type": "function",
                        "function": {"name": "probe_tick", "arguments": "{}"}}]}
                    finish = "tool_calls"
                chunk = {"id": "chatcmpl-swap", "object": "chat.completion.chunk", "created": 1,
                         "model": "probe", "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
                end = {**chunk, "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
                       "usage": {"prompt_tokens": 20, "completion_tokens": 2, "total_tokens": 22}}
                wire = "data: " + json.dumps(chunk) + "\n\ndata: " + json.dumps(end) + "\n\ndata: [DONE]\n\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(wire.encode())))
                self.end_headers()
                try:
                    self.wfile.write(wire.encode())
                except (BrokenPipeError, ConnectionResetError):
                    capture.log("model_disconnected")

            def reply(self, body, status=200):
                wire = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(wire)))
                self.end_headers()
                self.wfile.write(wire)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        return self

    def plan(self, session, newest):
        status, reply = request(self.api, "GET", f"/api/session/{session}/message?limit=200&order=asc")
        assert status == 200, (status, reply)
        items = []
        tag = 0
        for row in reply["data"]:
            ids = []
            if row["type"] == "user" and row.get("text"):
                ids = ["text"]
            elif row["type"] == "assistant":
                ids = [str(i) for i, part in enumerate(row.get("content", []))
                       if part["type"] == "tool" or part.get("text")]
            parts = []
            for part in ids:
                tag += 1
                parts.append({"id": part, "tag": tag, "prefix": True})
            if ids:
                items.append({"item": "entry", "mid": row["id"], "parts": parts})
            if row["id"] == newest:
                break
        return {"items": items, "drop": {}, "through": newest, "last_tag": tag}

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()


def environment(root):
    env = {"PATH": os.environ["PATH"], "LANG": "C.UTF-8", "SHELL": "/bin/sh"}
    for name in ("home", "config", "data", "state", "cache", "tmp", "work"):
        (root / name).mkdir(parents=True, exist_ok=True)
    env.update({"HOME": str(root / "home"), "TMPDIR": str(root / "tmp"),
                **{f"XDG_{name.upper()}_HOME": str(root / name) for name in ("config", "data", "state", "cache")}})
    return env


class Host:
    def __init__(self, argv, env, root, token=False):
        self.log = (root / "host.log").open("wb")
        fds = ()
        if token:
            read, write = os.pipe()
            os.write(write, (TOKEN + "\n").encode())
            os.close(write)
            env["THALAMUS_BRIDGE_TOKEN_FD"] = str(read)
            fds = (read,)
        try:
            self.process = subprocess.Popen(argv, cwd=root / "work", env=env, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=self.log, pass_fds=fds, start_new_session=True)
        finally:
            for fd in fds:
                os.close(fd)
        self.events = []
        self.responses = {}
        self.next_id = 0
        self.output = root / "stdout.jsonl"
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        assert self.process.stdout is not None
        with self.output.open("w") as stream:
            for line in iter(self.process.stdout.readline, b""):
                text = line.decode(errors="replace")
                stream.write(text)
                stream.flush()
                try:
                    event = json.loads(text)
                except json.JSONDecodeError:
                    continue
                self.events.append(event)
                if event.get("type") == "response":
                    self.responses[event.get("id")] = event

    def rpc(self, kind, **fields):
        assert self.process.stdin is not None
        self.next_id += 1
        rid = str(self.next_id)
        self.process.stdin.write((json.dumps({"id": rid, "type": kind, **fields}) + "\n").encode())
        self.process.stdin.flush()
        return wait_for(lambda: self.responses.get(rid), f"RPC {kind}")

    def close(self):
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGTERM)
            try:
                self.process.wait(5)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait()
        self.log.close()


# Only copied plugins are instrumented; no repository plugin source is changed.
OC_LOG = '''import { appendFileSync as swapAppend } from "node:fs";
const swapVersion = VERSION;
function swapLog(kind, fields = {}) {
  swapAppend(process.env.SWAP_LOG, JSON.stringify({at_ms: Date.now(), host: "opencode", pid: process.pid, version: swapVersion, kind, ...fields}) + "\\n");
}
swapLog("evaluate");
'''


def replace_required(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"instrumentation expected one occurrence of {old!r}")
    return text.replace(old, new)


def oc_plugin(destination, version, broken=False):
    shutil.copytree(ROOT / "opencode2-plugin/thalamus", destination,
                    ignore=shutil.ignore_patterns("node_modules", "test"))
    path = destination / "index.ts"
    text = path.read_text()
    text = OC_LOG.replace("VERSION", json.dumps(version)) + text
    text = replace_required(text,"export function readToken(fd: number) {", 'export function readToken(fd: number) { swapLog("read_token");')
    text = replace_required(text,"if (shared_) return shared_;", 'if (shared_) { swapLog("shared_link"); return shared_; }')
    text = replace_required(text,"async function context(ctx: HostContext, event: SessionContext) {",
                        'async function context(ctx: HostContext, event: SessionContext) { swapLog("context", {session: event.sessionID});')
    text = replace_required(text,"async setup(ctx: Context) {", 'async setup(ctx: Context) { swapLog("setup", {keys: Object.keys(ctx)}); CLEANUP')
    text = replace_required(text,"CLEANUP", "")
    text = replace_required(text,"await Promise.all(setupWith(ctx, () => createClient(linkFromEnv(process.env), fetch, { outboxDir: outboxDirOf(process.env) })));",
                        'await Promise.all(setupWith(ctx, () => createClient(linkFromEnv(process.env), fetch, { outboxDir: outboxDirOf(process.env) }))); return () => swapLog("cleanup");')
    if broken:
        text += '\nthrow new Error("SWAP_LOAD_FAILURE");\n'
    path.write_text(text)


def auth_plugin(destination, version, broken=False):
    destination.mkdir()
    dump(destination / "package.json", {"name": "swap-auth", "type": "module", "main": "index.mjs"})
    text = OC_LOG.replace("VERSION", json.dumps(version)) + '''
export default { id: "swap-auth", async setup(ctx) {
  swapLog("auth_setup", {keys: Object.keys(ctx)});
  await ctx.integration.transform((editor) => editor.method.update({integrationID: "probe", method: {type: "key", label: swapVersion}}));
  await ctx.integration.reload();
  await ctx.session.hook("context", (event) => swapLog("auth_context", {session: event.sessionID}));
  return () => swapLog("auth_cleanup");
}};
'''
    if broken:
        text += '\nthrow new Error("SWAP_AUTH_LOAD_FAILURE");\n'
    (destination / "index.mjs").write_text(text)


def replace_folder(source, destination):
    # RENAME_EXCHANGE atomically exchanges two nonempty directories, with no missing-path gap.
    libc = ctypes.CDLL(None, use_errno=True)
    result = libc.renameat2(-100, os.fsencode(source), -100, os.fsencode(destination), 2)
    if result != 0:
        raise OSError(ctypes.get_errno(), "renameat2(RENAME_EXCHANGE)")


def opencode(binary, output, startup_bad=False):
    root = output / "opencode"
    root.mkdir()
    capture = Capture(root).start()
    env = environment(root)
    a, b, bad = (root / name for name in ("A", "B", "bad"))
    for path, version, broken in ((a, "A1", False), (b, "B1", False), (bad, "BAD", True)):
        oc_plugin(path, version, broken)
    auth_a, auth_b, auth_bad = (root / name for name in ("auth-A", "auth-B", "auth-bad"))
    for path, version, broken in ((auth_a, "AUTH_A", False), (auth_b, "AUTH_B", False), (auth_bad, "AUTH_BAD", True)):
        auth_plugin(path, version, broken)
    config = {"$schema": "https://opencode.ai/config.json", "model": "probe/probe",
              "enabled_providers": ["probe"], "permission": "allow", "compaction": {"auto": False},
              "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback",
                "options": {"baseURL": capture.url + "/v1", "apiKey": "fake"},
                "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}}}
    config_path = root / "opencode.json"

    def configure(plugin, auth):
        config["plugin"] = [auth.as_uri(), plugin.as_uri()]
        dump(config_path, config)
        capture.log("config_write", plugin=plugin.name, auth=auth.name)

    if startup_bad:
        # These are the shipping module's BUILTINS (opencode2.rs), encoded by host.rs.
        disabled = ("edit", "glob", "grep", "image-generate", "patch", "question", "read",
                    "schedule", "shell", "skill", "subagent", "todo", "webfetch", "websearch", "write")
        config["plugins"] = ["-opencode.tool." + name for name in disabled]
        capture.plain_answer = True
    configure(bad if startup_bad else a, auth_a)
    env.update({"OPENCODE_CONFIG": str(config_path), "OPENCODE_DISABLE_AUTOUPDATE": "true",
                "OPENCODE_DISABLE_PROJECT_CONFIG": "true", "OPENCODE_DISABLE_EXTERNAL_SKILLS": "true",
                "OPENCODE_DISABLE_MODELS_FETCH": "true", "THALAMUS_BRIDGE_URL": capture.url,
                "SWAP_LOG": str(root / "plugin.jsonl"), "OPENCODE_SERVER_PASSWORD": "swap-public-password"})
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    capture.api = base
    argv = [str(binary), "serve", "--hostname", "127.0.0.1", "--port", str(port), "--print-logs"]
    host = Host(argv, env, root, token=True)
    capture.log("launch", argv=argv, pid=host.process.pid)
    pool = concurrent.futures.ThreadPoolExecutor(1)
    try:
        def healthy():
            try:
                return request(base, "GET", "/api/info", timeout=1)[0] == 200
            except OSError:
                return False
        wait_for(healthy, "OpenCode health", 60)
        sid = "ses_swap_probe"
        if startup_bad:
            def failed_plugin():
                status, listing = request(base, "GET", "/api/plugin")
                if status != 200:
                    return None
                failures = [p for p in listing["data"] if p.get("state", {}).get("status") != "active"
                            and str(p.get("source", {}).get("path", "")).endswith("/bad")]
                return listing if failures else None
            listing = wait_for(failed_plugin, "throwing plugin startup listing")
            capture.log("startup_plugin_listing", value=listing)
            capture.log("shipping_readiness_observation", result="would_refuse_before_prompt",
                        check="host.rs held_ready -> bridge_listed", config_plugins=config["plugins"])
        status, session = request(base, "POST", "/api/session", {"id": sid,
            "location": {"directory": str(root / "work")}, "model": {"providerID": "probe", "id": "probe"}})
        assert status == 200, (status, session)
        capture.log("session", value=session)

        def messages():
            status, reply = request(base, "GET", f"/api/session/{sid}/message?limit=200&order=desc")
            assert status == 200, (status, reply)
            return list(reversed(reply["data"]))

        def turn(label, mutation=None):
            capture.log("turn_start", label=label)
            capture.hold = mutation is not None
            before = sum(r["type"] == "idle" for r in messages())
            body = {"id": "msg_" + str(time.time_ns()), "text": label}
            if startup_bad:
                body.update({"delivery": "queue", "metadata": {"cortexkit_delivery": {
                    "mode": "idle_start", "delivery_id": "plugin-swap-probe-delivery"}}})
                capture.log("direct_prompt_bypassing_module_readiness", body=body)
            future = pool.submit(request, base, "POST", f"/api/session/{sid}/prompt", body)
            if mutation:
                wait_for(capture.held.is_set, "second model request before " + label)
                capture.log("mutation", label=label)
                mutation()
                time.sleep(1)
                capture.release.set()
            status, value = future.result(50)
            terminal = wait_for(lambda: [r for r in messages() if r["type"] == "idle"][before:] or None,
                                "OpenCode turn idle " + label)
            capture.log("turn_end", label=label, status=status, value=value, terminal=terminal, pid=host.process.pid,
                        alive=host.process.poll() is None, server_info=request(base, "GET", "/api/info")[1])

        if startup_bad:
            turn("startup-bad-direct-http-bypass")
            dump(root / "session-messages.json", messages())
            return root
        turn("baseline")
        turn("config-A-to-B", lambda: configure(b, auth_a))
        configure(a, auth_a)
        time.sleep(1)
        turn("return-A")
        def edit():
            path = a / "index.ts"
            path.write_text(path.read_text().replace('swapVersion = "A1"', 'swapVersion = "A2"'))
        turn("edit-A-in-place", edit)
        def swap():
            stage = root / "A-stage"
            oc_plugin(stage, "A3")
            replace_folder(stage, a)
        original = (a / "index.ts").read_text()
        turn("broken-same-path", lambda: (a / "index.ts").write_text(original + '\nthrow new Error("SWAP_SAME_PATH_LOAD_FAILURE");\n'))
        turn("after-broken-same-path")
        (a / "index.ts").write_text(original)
        time.sleep(1)
        turn("restore-same-path")
        turn("rename-A-folder", swap)
        def edit_exchanged():
            path = a / "index.ts"
            path.write_text(path.read_text().replace('swapVersion = "A3"', 'swapVersion = "A4"'))
        turn("edit-after-folder-exchange", edit_exchanged)
        turn("broken-config", lambda: configure(bad, auth_a))
        turn("after-broken-config")
        configure(a, auth_a)
        time.sleep(1)
        turn("restore-before-auth")
        turn("auth-path-change", lambda: configure(a, auth_b))
        turn("auth-path-broken", lambda: configure(a, auth_bad))
        turn("after-broken-auth")
        dump(root / "session-messages.json", messages())
    finally:
        capture.release.set()
        host.close()
        pool.shutdown(wait=True)
        capture.close()
    return root


PI_EXTENSION = '''import { appendFileSync } from "node:fs";
const version = VERSION;
const log = (kind, fields = {}) => appendFileSync(process.env.SWAP_LOG,
  JSON.stringify({at_ms: Date.now(), host: "pi", pid: process.pid, version, kind, ...fields}) + "\\n");
log("evaluate");
export default function(pi) {
  log("setup");
  for (const name of ["session_start", "session_shutdown", "resources_discover", "agent_start", "agent_end", "agent_settled", "context"]) {
    pi.on(name, (event, ctx) => { log(name, {reason: event.reason, idle: ctx.isIdle(),
      session_file: ctx.sessionManager.getSessionFile()}); });
  }
  pi.registerTool({name: "probe_tick", label: "Probe tick", description: "Record a probe tick",
    parameters: {type: "object", properties: {}},
    async execute() { log("tool"); return {content: [{type: "text", text: "TICK"}], details: {version}}; }});
  pi.registerCommand("probe-marker", {description: "Log current generation", async handler() { log("command_marker"); }});
  pi.registerCommand("probe-reload", {description: "Reload runtime", async handler(_args, ctx) {
    log("reload_before", {idle: ctx.isIdle()});
    await ctx.reload();
    log("reload_returned_old_frame");
  }});
}
'''


def pi_extension(path, version):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(PI_EXTENSION.replace("VERSION", json.dumps(version)))


def pi(binary, output, suffix=".ts"):
    root = output / "pi"
    root.mkdir()
    capture = Capture(root).start()
    env = environment(root)
    agent = root / "agent"
    agent.mkdir()
    p = root / ("P/index" + suffix)
    q = root / ("Q/index" + suffix)
    pi_extension(p, "P1")
    pi_extension(q, "Q1")
    dump(agent / "models.json", {"providers": {"probe": {"baseUrl": capture.url + "/v1",
        "api": "openai-completions", "apiKey": "fake", "models": [{"id": "probe", "name": "Probe",
        "contextWindow": 32768, "maxTokens": 1024, "input": ["text"], "reasoning": False}]}}})
    settings = {"defaultProvider": "probe", "defaultModel": "probe", "compaction": {"enabled": False},
                "retry": {"enabled": False}}
    dump(agent / "settings.json", settings)
    env.update({"PI_CODING_AGENT_DIR": str(agent), "PI_OFFLINE": "1", "PI_SKIP_VERSION_CHECK": "1",
                "PI_TELEMETRY": "0", "SWAP_LOG": str(root / "plugin.jsonl")})
    argv = [str(binary), "--mode", "rpc", "--session-dir", str(root / "sessions"),
            "--no-extensions", "--extension", str(p), "--no-skills", "--no-prompt-templates",
            "--no-context-files", "--no-mcp", "--no-approve", "--offline", "--provider", "probe", "--model", "probe"]
    host = Host(argv, env, root)
    capture.log("launch", argv=argv, pid=host.process.pid)
    try:
        state = host.rpc("get_state")
        capture.log("state", value=state)
        assert state["success"], state
        wait_for(lambda: any(e.get("kind") == "session_start" for e in rows(root / "plugin.jsonl")), "Pi extension start")

        def journal():
            state = host.rpc("get_state")["data"]
            path = state.get("sessionFile")
            data = Path(path).read_bytes() if path and Path(path).exists() else b""
            return {"file": path, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}

        def command(message):
            reply = host.rpc("prompt", message=message)
            capture.log("command_reply", message=message, value=reply)
            return reply

        def reload(label, mutation, midturn=False):
            capture.log("case_start", label=label, midturn=midturn)
            mark = len(host.events)
            if midturn:
                capture.hold = True
                command(label)
                wait_for(capture.held.is_set, "Pi second model request")
            before = journal()
            mutation()
            capture.log("mutation", label=label)
            command("/probe-reload")
            time.sleep(0.3)
            after = journal()
            capture.log("journal_reload", label=label, before=before, after=after)
            if midturn:
                capture.release.set()
                wait_for(lambda: any(e.get("type") == "agent_settled" for e in host.events[mark:]), "Pi turn settlement")
            command("/probe-marker")
            capture.log("case_end", label=label, pid=host.process.pid, alive=host.process.poll() is None,
                        errors=[e for e in host.events[mark:] if e.get("type") == "extension_error"])

        reload("idle-file-edit", lambda: pi_extension(p, "P2"))
        reload("midturn-file-edit", lambda: pi_extension(p, "P3"), midturn=True)
        def swap(version):
            stage = root / (version + "-stage")
            pi_extension(stage / p.name, version)
            replace_folder(stage, p.parent)
        reload("idle-folder-swap", lambda: swap("P4"))
        reload("midturn-folder-swap", lambda: swap("P5"), midturn=True)
        def configure_q():
            settings["extensions"] = [str(q)]
            dump(agent / "settings.json", settings)
        reload("settings-new-path", configure_q)
        def redirect():
            p.parent.rename(root / "P-before-symlink")
            p.parent.symlink_to(q.parent, target_is_directory=True)
        reload("symlink-new-path", redirect)
        mark = len(host.events)
        command("after-all-reloads")
        wait_for(lambda: any(e.get("type") == "agent_settled" for e in host.events[mark:]), "Pi final turn")
        capture.log("final_state", value=host.rpc("get_state"))
        state = host.rpc("get_state")["data"]
        if state.get("sessionFile") and Path(state["sessionFile"]).exists():
            shutil.copyfile(state["sessionFile"], root / "journal.jsonl")
    finally:
        capture.release.set()
        host.close()
        capture.close()
    return root


def summarize(output):
    summary = {}
    for name in ("opencode", "pi"):
        root = output / name
        if not root.exists():
            continue
        driver = rows(root / "driver.jsonl")
        summary[name] = {
            "markers": rows(root / "plugin.jsonl"),
            "driver": [r for r in driver if r["kind"] not in ("model", "bridge")],
            "model_requests": [{"at_ms": r["at_ms"], "tools": r["tools"], "body": r["body"],
                                "roles": [m["role"] for m in r["body"].get("messages", [])]}
                               for r in driver if r["kind"] == "model"],
            "bridge": [r for r in driver if r["kind"] == "bridge"],
        }
    dump(output / "summary.json", summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--opencode", type=Path)
    parser.add_argument("--opencode-startup-bad", action="store_true",
                        help="observe a fresh throwing plugin with shipping tool removals and a raw prompt")
    parser.add_argument("--pi", type=Path)
    parser.add_argument("--pi-extension-suffix", choices=(".ts", ".mjs"), default=".ts")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if platform.system() != "Linux":
        parser.error("run only on the Linux build server")
    if not (args.opencode or args.pi):
        parser.error("select at least one pinned host")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    try:
        for name, binary, run, expected in (("opencode", args.opencode, lambda binary, output: opencode(binary, output, args.opencode_startup_bad), "opencode v2.2.3"),
                                             ("pi", args.pi, lambda binary, output: pi(binary, output, args.pi_extension_suffix), "1.5.0")):
            if binary is None:
                continue
            binary = binary.resolve()
            version = subprocess.check_output([str(binary), "--version"], text=True).strip()
            if version != expected:
                raise RuntimeError(f"{name}: expected {expected}, got {version}")
            print(f"VERSION {name} {version}", flush=True)
            run(binary, output)
    finally:
        summarize(output)
    print("PROBE_COMPLETED " + str(output), flush=True)


if __name__ == "__main__":
    main()
