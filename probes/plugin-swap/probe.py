#!/usr/bin/env python3
"""Rehearse plugin reloads and fixed loaders on isolated, pinned hosts."""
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
from typing import Any, Callable, Optional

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
        self.plain_when_no_tools = False
        self.bridge_reply: Optional[Callable[[str, dict], Optional[tuple[dict, int]]]] = None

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
                    if capture.bridge_reply is not None:
                        answer = capture.bridge_reply(self.path, body)
                        if answer is not None:
                            return self.reply(*answer)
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
                if tools < 3 and not capture.plain_answer and not (capture.plain_when_no_tools and not body.get("tools")):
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


def oc_plugin(destination, version, broken=False, load_delay_ms=0):
    shutil.copytree(ROOT / "opencode2-plugin/thalamus", destination,
                    ignore=shutil.ignore_patterns("node_modules", "test"))
    path = destination / "index.ts"
    text = path.read_text()
    text = OC_LOG.replace("VERSION", json.dumps(version)) + text
    if load_delay_ms:
        text = replace_required(text, 'swapLog("evaluate");',
                                f'swapLog("evaluate"); await new Promise(resolve => setTimeout(resolve, {load_delay_ms}));')
    text = replace_required(text,"export function readToken(fd: number) {", 'export function readToken(fd: number) { swapLog("read_token");')
    text = replace_required(text,"if (shared_) return shared_;", 'if (shared_) { swapLog("shared_link"); return shared_; }')
    text = replace_required(text,"async function context(ctx: HostContext, event: SessionContext) {",
                        'async function context(ctx: HostContext, event: SessionContext) { swapLog("context", {session: event.sessionID});')
    text = replace_required(text,"async setup(ctx: Context) {", 'async setup(ctx: Context) { swapLog("setup", {keys: Object.keys(ctx), location: ctx.location}); CLEANUP')
    text = replace_required(text,"CLEANUP", "")
    text = replace_required(text,"await Promise.all(setupWith(ctx, () => createClient(linkFromEnv(process.env), fetch, { outboxDir: outboxDirOf(process.env) })));",
                         'await Promise.all(setupWith(ctx, () => createClient(linkFromEnv(process.env), fetch, { outboxDir: outboxDirOf(process.env) }))); swapLog("setup_done", {location: ctx.location}); return () => swapLog("cleanup", {location: ctx.location});')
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


def replace_link(link, target):
    # Replacing a sibling symlink never leaves the configured path absent.
    stage = link.with_name(link.name + ".next")
    stage.symlink_to(target, target_is_directory=True)
    os.replace(stage, link)


def opencode_link_cases(root, capture, base, host, pool, plugin_path, auth_path, controls_only=False, location_control=False, safety_control=False):
    stop = threading.Event()
    poll_errors = []
    initial_config = (root / "opencode.json").read_bytes()

    def poll_plugins():
        previous = None
        sequence = 0
        try:
            with (root / "plugin-polls.jsonl").open("w") as samples, (root / "plugin-listings.jsonl").open("w") as listings:
                while not stop.is_set():
                    started = time.time_ns() // 1_000_000
                    status, value = request(base, "GET", "/api/plugin", timeout=5)
                    finished = time.time_ns() // 1_000_000
                    if status != 200:
                        raise RuntimeError((status, value))
                    local = [p for p in value["data"] if str(p.get("source", {}).get("path", "")).startswith(str(root))]
                    sample = {"at_ms": started, "finished_ms": finished, "sequence": sequence, "plugins": local}
                    samples.write(json.dumps(sample) + "\n")
                    samples.flush()
                    signature = json.dumps(value, sort_keys=True)
                    if signature != previous:
                        listings.write(json.dumps({**sample, "value": value}) + "\n")
                        listings.flush()
                        capture.log("plugin_listing_changed", sequence=sequence,
                                    plugins=[{"id": p.get("id"), "source": p.get("source"), "state": p.get("state")} for p in local])
                        previous = signature
                    sequence += 1
                    stop.wait(0.025)
        except Exception as error:
            poll_errors.append(repr(error))

    poller = threading.Thread(target=poll_plugins)
    poller.start()
    sessions = ["ses_swap_links_" + str(i) for i in range(1, 4)]

    def messages(sid):
        status, reply = request(base, "GET", f"/api/session/{sid}/message?limit=200&order=asc")
        assert status == 200, (status, reply)
        return reply["data"]

    def swap(label, link, target):
        before = os.readlink(link)
        capture.log("link_swap_begin", label=label, link=str(link), before=before, target=str(target))
        replace_link(link, target)
        capture.log("link_swap_done", label=label, link=str(link), target=os.readlink(link))

    def turn(sid, label, mutation=None):
        before = sum(r["type"] == "idle" for r in messages(sid))
        capture.log("turn_start", label=label, session=sid)
        capture.hold = mutation is not None
        body = {"id": "msg_" + str(time.time_ns()), "text": label, "delivery": "queue",
                "metadata": {"cortexkit_delivery": {"mode": "idle_start", "delivery_id": label}}}
        future = pool.submit(request, base, "POST", f"/api/session/{sid}/prompt", body)
        if mutation:
            wait_for(capture.held.is_set, "held second model request: " + label, 15)
            mutation()
            time.sleep(2)
            capture.release.set()
        status, value = future.result(50)
        terminal = wait_for(lambda: [r for r in messages(sid) if r["type"] == "idle"][before:] or None,
                            "OpenCode turn idle " + label)
        capture.log("turn_end", label=label, session=sid, status=status, value=value, terminal=terminal,
                    alive=host.process.poll() is None, server_info=request(base, "GET", "/api/info")[1])
        return terminal

    def all_turns(label):
        for sid in sessions:
            turn(sid, label + "-" + sid)

    def idle_swap(label, link, target):
        swap(label, link, target)
        time.sleep(2)
        all_turns(label)

    def config_reload():
        path = root / "opencode.json"
        path.write_text(path.read_text() + "\n")
        capture.log("config_whitespace_write")

    def config_swap(label, target):
        swap(label, plugin_path, target)
        config_reload()

    def versioned_config(label, target):
        path = root / "opencode.json"
        config = json.loads(path.read_text())
        config["plugin"] = [auth_path.as_uri(), target.as_uri()]
        dump(path, config)
        capture.log("config_versioned_path", label=label, target=str(target))

    def controls():
        capture.plain_when_no_tools = True
        config_swap("control-config-idle-B", root / "B")
        time.sleep(2)
        all_turns("control-config-idle-B")
        turn(sessions[0], "control-config-midturn-C",
             lambda: config_swap("control-config-midturn-C", root / "C"))
        all_turns("control-config-after-C")
        turn(sessions[0], "control-config-midturn-bad",
             lambda: config_swap("control-config-midturn-bad", root / "bad"))
        all_turns("control-config-after-bad")
        time.sleep(3)
        config_swap("control-config-recover-A", root / "A")
        time.sleep(2)
        all_turns("control-config-recover-A")

        def edit_entry():
            path = root / "A/index.ts"
            text = replace_required(path.read_text(), 'swapVersion = "A1"', 'swapVersion = "A_FILE1"')
            path.write_text(text)
            capture.log("entry_write", path=str(path))
        turn(sessions[0], "control-entry-midturn", edit_entry)
        all_turns("control-after-entry")

        def edit_import():
            path = root / "A/number.ts"
            text = OC_LOG.replace("VERSION", json.dumps("A_IMPORT1")) + path.read_text()
            path.write_text(text)
            capture.log("import_write", path=str(path))
        turn(sessions[0], "control-import-midturn", edit_import)
        all_turns("control-after-import")
        turn(sessions[0], "control-versioned-midturn-B",
             lambda: versioned_config("control-versioned-midturn-B", root / "B"))
        all_turns("control-versioned-after-B")
        turn(sessions[0], "control-versioned-midturn-bad",
             lambda: versioned_config("control-versioned-midturn-bad", root / "bad"))
        all_turns("control-versioned-after-bad")
        time.sleep(3)
        versioned_config("control-versioned-recover-A", root / "A")
        time.sleep(2)
        all_turns("control-versioned-recover-A")
        versioned_config("control-versioned-slow", root / "slow")
        time.sleep(3)
        all_turns("control-versioned-slow")

    def location_cases():
        capture.plain_when_no_tools = True
        status, schema = request(base, "GET", "/openapi.json")
        assert status == 200, (status, schema)
        dump(root / "openapi.json", schema)

        def reload(label):
            capture.log("location_reload_begin", label=label)
            status, value = request(base, "POST", "/api/location/reload", timeout=15)
            capture.log("location_reload_end", label=label, status=status, value=value)
            assert status == 204, (status, value)

        config_swap("control-config-semantic-B", root / "B")
        path = root / "opencode.json"
        config = json.loads(path.read_text())
        config["permission"] = {"*": "allow"}
        dump(path, config)
        capture.log("config_semantic_write", permission=config["permission"])
        time.sleep(2)
        all_turns("control-config-semantic-B")

        forms = []

        def reload_with_forms():
            for sid in sessions:
                status, value = request(base, "POST", f"/api/session/{sid}/form", {
                    "title": "Isolated reload question", "fields": [{"key": "answer", "type": "string"}]})
                capture.log("form_create", session=sid, status=status, value=value)
                assert status == 200, (status, value)
                forms.append((sid, value["data"]["id"]))
                capture.log("forms_before_reload", session=sid,
                            value=request(base, "GET", f"/api/session/{sid}/form")[1])
            swap("location-midturn-C", plugin_path, root / "C")
            reload("location-midturn-C")

        turn(sessions[0], "location-midturn-C", reload_with_forms)
        for sid, fid in forms:
            capture.log("forms_after_reload", session=sid,
                        pending=request(base, "GET", f"/api/session/{sid}/form")[1],
                        detail=request(base, "GET", f"/api/session/{sid}/form/{fid}")[1])
        all_turns("location-after-C")

        entry = root / "C/index.ts"
        good = entry.read_text()

        def break_entry():
            entry.write_text(good + '\nthrow new Error("SWAP_SAME_PATH_LOAD_FAILURE");\n')
            capture.log("same_path_throw_write", path=str(entry))
        turn(sessions[0], "control-same-path-throw", break_entry)
        all_turns("control-after-same-path-throw")
        time.sleep(3)
        entry.write_text(good)
        capture.log("same_path_restore", path=str(entry))
        time.sleep(2)
        all_turns("control-after-same-path-restore")

        def auth_reload():
            swap("location-auth-only", auth_path, root / "auth-B")
            reload("location-auth-only")
        turn(sessions[0], "location-auth-only", auth_reload)
        all_turns("location-after-auth")
        turn(sessions[0], "location-bad-midturn", lambda: (
            swap("location-bad-midturn", plugin_path, root / "bad"), reload("location-bad-midturn")))
        all_turns("location-after-bad")
        time.sleep(3)
        swap("location-recover-A", plugin_path, root / "A")
        reload("location-recover-A")
        all_turns("location-recover-A")

        versioned_config("canonical-B", root / "B")
        time.sleep(2)
        all_turns("canonical-B")

        def canonical_entry():
            path = root / "B/index.ts"
            path.write_text(replace_required(path.read_text(), 'swapVersion = "B1"', 'swapVersion = "B_FILE1"'))
            capture.log("canonical_entry_write", path=str(path))
        turn(sessions[0], "canonical-entry-midturn", canonical_entry)
        all_turns("canonical-after-entry")

        def canonical_import():
            path = root / "B/number.ts"
            path.write_text(OC_LOG.replace("VERSION", json.dumps("B_IMPORT1")) + path.read_text())
            capture.log("canonical_import_write", path=str(path))
        turn(sessions[0], "canonical-import-midturn", canonical_import)
        all_turns("canonical-after-import")

    def safety_cases():
        capture.plain_when_no_tools = True
        entry = root / "A/index.ts"
        good = entry.read_text()

        def break_loaded_entry():
            entry.write_text(good + '\nthrow new Error("SWAP_SAME_PATH_LOAD_FAILURE");\n')
            capture.log("loaded_entry_throw", path=str(entry))
        turn(sessions[0], "safety-same-path-throw", break_loaded_entry)
        all_turns("safety-after-throw")
        time.sleep(3)
        entry.write_text(good)
        capture.log("loaded_entry_restore", path=str(entry))
        time.sleep(2)
        all_turns("safety-after-restore")

        def auth_config():
            path = root / "opencode.json"
            config = json.loads(path.read_text())
            config["plugin"] = [(root / "auth-B").as_uri(), plugin_path.as_uri()]
            dump(path, config)
            capture.log("auth_versioned_config")
        turn(sessions[0], "safety-auth-versioned", auth_config)
        all_turns("safety-after-auth-versioned")

        def reload(label):
            capture.log("location_reload_begin", label=label)
            status, value = request(base, "POST", "/api/location/reload", timeout=15)
            capture.log("location_reload_end", label=label, status=status, value=value)
            assert status == 204, (status, value)
        turn(sessions[0], "safety-unchanged-location-reload", lambda: reload("safety-unchanged-location-reload"))
        all_turns("safety-after-unchanged-reload")

        def edit_old_target():
            swap("safety-link-B-old-target-edit", plugin_path, root / "B")
            entry.write_text(replace_required(good, 'swapVersion = "A1"', 'swapVersion = "A_OLD_TARGET2"'))
            capture.log("old_target_write_after_link", path=str(entry))
        turn(sessions[0], "safety-link-B-old-target-edit", edit_old_target)
        all_turns("safety-after-old-target-edit")
        turn(sessions[0], "safety-retargeted-location-reload", lambda: reload("safety-retargeted-location-reload"))
        all_turns("safety-after-retargeted-reload")

    try:
        for index, sid in enumerate(sessions, 1):
            folder = root / ("work-" + str(index))
            folder.mkdir()
            status, value = request(base, "POST", "/api/session", {"id": sid,
                "location": {"directory": str(folder)}, "model": {"providerID": "probe", "id": "probe"}})
            assert status == 200, (status, value)
            capture.log("session", session=sid, directory=str(folder), value=value)
            terminal = turn(sid, "baseline-" + sid)
            assert all(r["outcome"] == "succeeded" for r in terminal), terminal
        if safety_control:
            safety_cases()
            return
        if location_control:
            location_cases()
            return
        if controls_only:
            controls()
            return
        for label, target in (("links-A-to-B", root / "B"), ("links-B-to-C", root / "C"), ("links-C-to-A", root / "A")):
            idle_swap(label, plugin_path, target)
        turn(sessions[0], "links-throw-midturn",
             lambda: swap("links-throw-midturn", plugin_path, root / "bad"))
        all_turns("links-after-throw")
        # The extra dwell bounds how long a failed listing remains visible before rollback.
        time.sleep(3)
        idle_swap("links-recover-A", plugin_path, root / "A")
        idle_swap("links-auth-only", auth_path, root / "auth-B")
        turn(sessions[0], "links-good-midturn",
             lambda: swap("links-good-midturn", plugin_path, root / "B"))
        all_turns("links-after-good-midturn")
        # Slow evaluation makes the transient API state observable without changing shipping code.
        idle_swap("links-slow-load", plugin_path, root / "slow")
        capture.log("link_cases_complete", config_unchanged=(root / "opencode.json").read_bytes() == initial_config,
                    config_sha256=hashlib.sha256((root / "opencode.json").read_bytes()).hexdigest())
    finally:
        capture.release.set()
        stop.set()
        poller.join(10)
        assert not poller.is_alive(), "plugin listing poller did not stop"
        for sid in sessions:
            status, value = request(base, "GET", f"/api/session/{sid}/message?limit=200&order=asc")
            dump(root / (sid + "-messages.json"), {"status": status, "value": value})
        dump(root / "poll-errors.json", poll_errors)
        assert not poll_errors, poll_errors


def opencode(binary, output, startup_bad=False, stable_links=False, controls_only=False, location_control=False, safety_control=False):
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
    plugin_path, auth_path = a, auth_a
    if stable_links:
        plugin_path = root / "plugins/opencode2/current"
        auth_path = root / "plugins/auth/sign-in"
        for link, target in ((plugin_path, a), (auth_path, auth_a)):
            link.parent.mkdir(parents=True, exist_ok=True)
            link.symlink_to(target, target_is_directory=True)
        oc_plugin(root / "C", "C1")
        oc_plugin(root / "slow", "SLOW", load_delay_ms=2000)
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

    if startup_bad or stable_links:
        # These are the shipping module's BUILTINS (opencode2.rs), encoded by host.rs.
        disabled = ("edit", "glob", "grep", "image-generate", "patch", "question", "read",
                    "schedule", "shell", "skill", "subagent", "todo", "webfetch", "websearch", "write")
        config["plugins"] = ["-opencode.tool." + name for name in disabled]
        capture.plain_answer = startup_bad
    configure(bad if startup_bad else plugin_path, auth_path)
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
    if stable_links:
        argv += ["--log-level", "debug"]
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
        if stable_links:
            opencode_link_cases(root, capture, base, host, pool, plugin_path, auth_path, controls_only, location_control, safety_control)
            return root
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
    parser.add_argument("--opencode-links", action="store_true",
                        help="rehearse stable symlink swaps in three folders with shipping tool removals")
    parser.add_argument("--opencode-link-controls", action="store_true",
                        help="measure config and source reload controls separately from link-only swaps")
    parser.add_argument("--opencode-location-control", action="store_true",
                        help="measure location reload, pending forms, same-path failure and canonical paths")
    parser.add_argument("--opencode-safety-control", action="store_true",
                        help="isolate loaded-entry failure, auth path changes and unchanged location reload")
    parser.add_argument("--pi", type=Path)
    parser.add_argument("--opencode-loader", action="store_true", help="fixed-loader cases 1 to 6")
    parser.add_argument("--pi-loader", action="store_true", help="fixed-loader cases 7 and 8 on Pi 1.6.1")
    parser.add_argument("--loader-controls", action="store_true", help="guarded repeated bad versions and allow-only permissions")
    parser.add_argument("--pi-extension-suffix", choices=(".ts", ".mjs"), default=".ts")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if platform.system() != "Linux" and not (platform.system() == "Darwin" and args.opencode_loader and not args.pi):
        parser.error("run only on the Linux build server")
    if not (args.opencode or args.pi):
        parser.error("select at least one pinned host")
    link_modes = (args.opencode_links, args.opencode_link_controls, args.opencode_location_control, args.opencode_safety_control)
    if args.opencode_loader and (not args.opencode or any(link_modes) or args.opencode_startup_bad):
        parser.error("--opencode-loader needs --opencode and cannot be combined with legacy reload modes")
    if args.pi_loader and not args.pi:
        parser.error("--pi-loader needs --pi")
    if args.loader_controls and not (args.opencode_loader or args.pi_loader):
        parser.error("--loader-controls needs a loader mode")
    if any(link_modes):
        if not args.opencode or args.opencode_startup_bad or sum(link_modes) != 1:
            parser.error("select one link mode with --opencode, without --opencode-startup-bad")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    from loader_probe import opencode_loader, pi_loader
    try:
        for name, binary, run, expected in (("opencode", args.opencode, (lambda binary, output: opencode_loader(binary, output, args.loader_controls)) if args.opencode_loader else lambda binary, output: opencode(binary, output, args.opencode_startup_bad, any(link_modes), args.opencode_link_controls, args.opencode_location_control, args.opencode_safety_control), "opencode v2.3.2"),
                                             ("pi", args.pi, (lambda binary, output: pi_loader(binary, output, args.loader_controls)) if args.pi_loader else lambda binary, output: pi(binary, output, args.pi_extension_suffix), "1.6.1" if args.pi_loader else "1.5.0")):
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
