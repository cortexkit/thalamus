#!/usr/bin/env python3
"""Offline Codex 0.144.0 protocol probes; only synthetic providers and private homes."""
import argparse
import json
import os
from pathlib import Path
import queue
import signal
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

ROOT = Path(__file__).resolve().parent


def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


class Provider:
    def __init__(self, out):
        self.out = out
        self.requests = []
        self.plans = queue.Queue()
        self.arrived = threading.Event()
        self.release = threading.Event()
        self.release.set()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object):
                pass

            def do_GET(self):
                owner.record(self, b"")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"data":[]}')

            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                owner.record(self, raw)
                if self.path.startswith("/gateway/"):
                    body = json.loads(raw)
                    last_user = next(item for item in reversed(body["input"]) if item.get("role") == "user")
                    body["input"] = [{"type": "message", "role": "developer", "content": [
                        {"type": "input_text", "text": "GATEWAY_REPLACED_HISTORY"}]}, last_user]
                    forwarded = json.dumps(body).encode()
                    request = urllib.request.Request(owner.url + "/upstream/responses", data=forwarded,
                        headers={"Content-Type": "application/json", "Authorization": "Bearer synthetic-upstream-key"})
                    with urllib.request.urlopen(request, timeout=25) as response:
                        payload = response.read()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                if self.path.endswith("/compact"):
                    body = {"output": [{"type": "compaction", "encrypted_content": "SYNTHETIC_COMPACT"}]}
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps(body).encode())
                    return
                plan: dict[str, Any] = owner.plans.get(timeout=30) if not owner.plans.empty() else {"text": "probe-ok"}
                owner.arrived.set()
                if plan.get("hold"):
                    owner.release.wait(20)
                if "status" in plan:
                    # An error answer instead of a stream, for observing how Codex reports it.
                    payload = json.dumps(plan.get("error_body", {})).encode()
                    self.send_response(plan["status"])
                    self.send_header("Content-Type", "application/json")
                    for name, value in plan.get("headers", {}).items():
                        self.send_header(name, value)
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                n = len(owner.requests)
                rid = f"resp_probe_{n}"
                items = []
                if plan.get("reasoning"):
                    items.append({"type": "reasoning", "id": f"rs_{n}", "summary": [],
                                  "encrypted_content": "SYNTHETIC_REASONING"})
                if plan.get("compaction"):
                    items.append({"type": "compaction", "id": f"cmp_{n}", "encrypted_content": "SYNTHETIC_COMPACT_V2"})
                elif "tool" in plan:
                    name, arguments = plan["tool"]
                    items.append({"type": "function_call", "id": f"fc_{n}", "call_id": f"call_{n}",
                                  "name": name, "arguments": json.dumps(arguments), **({"namespace": plan["namespace"]} if "namespace" in plan else {})})
                else:
                    items.append({"type": "message", "id": f"msg_{n}", "role": "assistant",
                                  "phase": "final_answer", "status": "completed",
                                  "content": [{"type": "output_text", "text": plan.get("text", "probe-ok")}]})
                events = [{"type": "response.created", "response": {"id": rid}}]
                for i, item in enumerate(items):
                    events.append({"type": "response.output_item.added", "output_index": i, "item": item})
                    if item["type"] == "message":
                        events.append({"type": "response.output_text.delta", "item_id": item["id"],
                                       "output_index": i, "content_index": 0, "delta": item["content"][0]["text"]})
                    events.append({"type": "response.output_item.done", "output_index": i, "item": item})
                events.append({"type": "response.completed", "response": {"id": rid, "status": "completed",
                              "output": items, "usage": {"input_tokens": plan.get("tokens", 40),
                              "output_tokens": 8, "total_tokens": plan.get("tokens", 40) + 8}}})
                payload = "".join("event: " + e["type"] + "\ndata: " + json.dumps(e) + "\n\n" for e in events).encode()
                with (owner.out / "sse.jsonl").open("a") as f:
                    f.write(json.dumps({"path": self.path, "bytes": payload.decode()}) + "\n")
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1"

    def record(self, handler, raw):
        entry = {"method": handler.command, "path": handler.path,
                 "headers": dict(handler.headers), "raw": raw.decode(),
                 "body": json.loads(raw) if raw else None}
        self.requests.append(entry)
        with (self.out / "http.jsonl").open("a") as f:
            f.write(json.dumps(entry) + "\n")

    def plan(self, **plan):
        self.arrived.clear()
        self.plans.put(plan)
        if plan.get("hold"):
            self.release.clear()

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class Processes:
    def __init__(self):
        self.children = []
        self.stopped = set()

    def spawn(self, args, env, cwd, stderr):
        proc = subprocess.Popen(args, env=env, cwd=cwd, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=stderr, text=True,
                                bufsize=1, start_new_session=True)
        self.children.append(proc)
        return proc

    def stop(self, proc):
        """Stop one probe child through the handle this object still holds.

        A Popen handle reserves its pid until the child is reaped, so signaling while it is
        unreaped cannot reach a recycled pid. After a reap there is no reservation left, so
        a child that outlived its timeout is reported instead of killed again by number.
        Nothing here signals a process group: its other members were never created here.
        """
        if proc.pid in self.stopped:
            return
        survived = False
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                # Still the same unreaped child, so escalating is still this child and only it.
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    survived = True
        self.stopped.add(proc.pid)
        if survived:
            print("codex probe child %d survived SIGKILL; reporting rather than signalling its "
                  "group, whose members this probe did not create" % proc.pid, file=sys.stderr)

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class Processes:
    def __init__(self):
        self.children = []
        self.stopped = set()

    def spawn(self, args, env, cwd, stderr):
        proc = subprocess.Popen(args, env=env, cwd=cwd, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=stderr, text=True,
                                bufsize=1, start_new_session=True)
        self.children.append(proc)
        return proc

    def stop(self, proc):
        """Stop one probe child through the handle this object still holds.

        A Popen handle reserves its pid until the child is reaped, so signaling while it is
        unreaped cannot reach a recycled pid. After a reap there is no reservation left, so
        a child that outlived its timeout is reported instead of killed again by number.
        Nothing here signals a process group: its other members were never created here.
        """
        if proc.pid in self.stopped:
            return
        survived = False
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                # Still the same unreaped child, so escalating is still this child and only it.
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    survived = True
        self.stopped.add(proc.pid)
        if survived:
            print("codex probe child %d survived SIGKILL; reporting rather than signalling its "
                  "group, whose members this probe did not create" % proc.pid, file=sys.stderr)

    def close(self):
        for proc in reversed(self.children):
            self.stop(proc)


class Rpc:
    def __init__(self, proc, out, label):
        self.proc = proc
        self.out = out / (label + ".jsonl")
        self.inbox = queue.Queue()
        self.pending = []
        self.seq = 0
        self.thread = threading.Thread(target=self.read, daemon=True)
        self.thread.start()

    def log(self, direction, obj):
        with self.out.open("a") as f:
            f.write(json.dumps({"direction": direction, "message": obj}) + "\n")

    def read(self):
        for line in self.proc.stdout:
            try:
                obj = json.loads(line)
            except ValueError:
                obj = {"nonJson": line}
            self.log("out", obj)
            self.inbox.put(obj)
        self.inbox.put({"eof": True})

    def send(self, obj):
        obj = {"jsonrpc": "2.0", **obj}
        self.log("in", obj)
        self.proc.stdin.write(json.dumps(obj) + "\n")
        self.proc.stdin.flush()

    def wait(self, predicate, timeout=25):
        end = time.monotonic() + timeout
        while True:
            for i, obj in enumerate(self.pending):
                if predicate(obj):
                    return self.pending.pop(i)
            obj = self.inbox.get(timeout=max(.01, end - time.monotonic()))
            if obj.get("eof"):
                raise RuntimeError("RPC EOF; inspect stderr")
            self.pending.append(obj)
            if time.monotonic() > end:
                raise TimeoutError("RPC wait; inspect capture")

    def call(self, method, params):
        self.seq += 1
        i = self.seq
        self.send({"id": i, "method": method, "params": params})
        return self.wait(lambda o: o.get("id") == i and "method" not in o)

    def notification(self, method):
        return self.wait(lambda o: o.get("method") == method)


def config_text(provider):
    return f'''model = "gpt-5.4"
model_provider = "probe"
approval_policy = "never"
sandbox_mode = "read-only"
project_doc_max_bytes = 0
model_auto_compact_token_limit = 1000000000
check_for_update_on_startup = false
cli_auth_credentials_store = "file"
web_search = "disabled"
[analytics]
enabled = false
[feedback]
enabled = false
[model_providers.probe]
name = "Synthetic local provider"
base_url = "{provider.url}"
wire_api = "responses"
env_key = "PROBE_API_KEY"
supports_websockets = false
requires_openai_auth = false
request_max_retries = 0
stream_max_retries = 0
'''


def initialize(rpc):
    result = rpc.call("initialize", {"clientInfo": {"name": "codex-measured-probe", "version": "1.0"},
                                     "capabilities": {"experimentalApi": True}})
    rpc.send({"method": "initialized"})
    return result


def start(rpc, cwd, **extra):
    result = rpc.call("thread/start", {"cwd": str(cwd), "model": "gpt-5.4", "modelProvider": "probe",
                                     "baseInstructions": "You are an offline protocol probe.",
                                     "approvalPolicy": "never", "sandbox": "read-only", **extra})
    if "error" in result:
        raise RuntimeError(result)
    return result["result"]["thread"]["id"]


def client_id(tid, text):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, tid + ":" + text))


def turn(rpc, tid, text):
    return rpc.call("turn/start", {"threadId": tid, "clientUserMessageId": client_id(tid, text),
                                  "input": [{"type": "text", "text": text}]})


def completed(rpc, tid):
    return rpc.wait(lambda o: o.get("method") == "turn/completed" and o["params"]["threadId"] == tid)


def run(args):
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        raise RuntimeError("Choose an empty output directory to keep captures unambiguous")
    private = out / "private"
    home = private / "home"
    codex_home = private / "codex-home"
    cwd = private / "workspace"
    for p in [home, codex_home, cwd, private / "xdg", private / "tmp"]:
        p.mkdir(parents=True)
    env = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin:/usr/local/bin", "HOME": str(home),
           "CODEX_HOME": str(codex_home), "XDG_CONFIG_HOME": str(private / "xdg"),
           "XDG_DATA_HOME": str(private / "xdg-data"), "TMPDIR": str(private / "tmp"),
           "PROBE_API_KEY": "dummy-probe-key-not-a-credential", "NO_PROXY": "127.0.0.1,localhost",
           "RUST_BACKTRACE": "0"}
    processes = Processes()
    provider = Provider(out)
    summary = {"python": sys.version, "codex": args.codex, "source_tag": "rust-v0.144.0",
               "checks": {}, "output": str(out)}
    files = []

    def app(label, overrides=(), app_env=None, app_cwd=None):
        err = (out / (label + ".stderr")).open("w")
        files.append(err)
        proc = processes.spawn([args.codex, "--strict-config", "app-server", *overrides,
                                "--listen", "stdio://"], app_env or env, app_cwd or cwd, err)
        rpc = Rpc(proc, out, label)
        summary["checks"][label + "_initialize"] = initialize(rpc)
        return proc, rpc

    try:
        (codex_home / "config.toml").write_text(config_text(provider))
        version = subprocess.run([args.codex, "--version"], env=env, cwd=cwd, capture_output=True,
                                 text=True, timeout=15, check=True)
        summary["version"] = version.stdout.strip()
        for cmd in [("exec", "--help"), ("app-server", "--help"), ("mcp-server", "--help")]:
            help_result = subprocess.run([args.codex, *cmd], env=env, cwd=cwd, capture_output=True,
                                         text=True, timeout=15, check=True)
            (out / (cmd[0] + "-help.txt")).write_text(help_result.stdout)
        if args.scenario in ["lifecycle", "all"]:
            proc, rpc = app("lifecycle")
            tid = start(rpc, cwd)
            summary["thread_id"] = tid
            provider.plan(text="first", reasoning=True)
            summary["checks"]["turn_start"] = turn(rpc, tid, "FIRST_SYNTHETIC_USER")
            summary["checks"]["turn_end"] = completed(rpc, tid)
            provider.plan(text="after-steer", hold=True)
            summary["checks"]["held_start"] = turn(rpc, tid, "HELD_SYNTHETIC_USER")
            active = summary["checks"]["held_start"]["result"]["turn"]["id"]
            assert provider.arrived.wait(10), "provider never received held request"
            summary["checks"]["stale_steer"] = rpc.call("turn/steer", {"threadId": tid,
                "expectedTurnId": "not-the-active-turn", "input": [{"type": "text", "text": "MUST_NOT_LAND"}]})
            summary["checks"]["steer"] = rpc.call("turn/steer", {"threadId": tid,
                "expectedTurnId": active, "clientUserMessageId": client_id(tid, "STEER_SYNTHETIC_USER"),
                "input": [{"type": "text", "text": "STEER_SYNTHETIC_USER"}]})
            provider.release.set()
            summary["checks"]["steered_end"] = completed(rpc, tid)
            provider.plan(hold=True)
            summary["checks"]["interrupt_start"] = turn(rpc, tid, "INTERRUPT_SYNTHETIC_USER")
            active = summary["checks"]["interrupt_start"]["result"]["turn"]["id"]
            assert provider.arrived.wait(10)
            summary["checks"]["interrupt"] = rpc.call("turn/interrupt", {"threadId": tid, "turnId": active})
            summary["checks"]["interrupted_end"] = completed(rpc, tid)
            provider.release.set()
            summary["checks"]["read"] = rpc.call("thread/read", {"threadId": tid, "includeTurns": True})
            processes.stop(proc)
            proc, rpc = app("resume")
            summary["checks"]["resume"] = rpc.call("thread/resume", {"threadId": tid})
            provider.plan(text="resumed")
            summary["checks"]["resumed_start"] = turn(rpc, tid, "RESUMED_SYNTHETIC_USER")
            summary["checks"]["resumed_end"] = completed(rpc, tid)
            summary["checks"]["compact_start"] = rpc.call("thread/compact/start", {"threadId": tid})
            summary["checks"]["compact_end"] = completed(rpc, tid)
            processes.stop(proc)
            migrated = private / "machine-b-codex-home"
            migrated.mkdir()
            (migrated / "config.toml").write_text(config_text(provider))
            original = Path(summary["checks"]["read"]["result"]["thread"]["path"])
            copy = migrated / "sessions" / original.name
            copy.parent.mkdir()
            shutil.copyfile(original, copy)
            moved_cwd = private / "machine-b-workspace"
            moved_cwd.mkdir()
            proc, rpc = app("migration", app_env={**env, "CODEX_HOME": str(migrated)}, app_cwd=moved_cwd)
            summary["checks"]["migration_resume"] = rpc.call("thread/resume", {"threadId": tid, "path": str(copy),
                                                                               "cwd": str(moved_cwd)})
            provider.plan(text="migrated")
            turn(rpc, tid, "MIGRATED_SYNTHETIC_USER")
            summary["checks"]["migration_end"] = completed(rpc, tid)
            processes.stop(proc)
        if args.scenario in ["tools", "all"]:
            mcp_log = out / "mcp-front.jsonl"
            with (codex_home / "config.toml").open("a") as f:
                f.write(f'\n[mcp_servers.thalamus]\ncommand = {json.dumps(sys.executable)}\n'
                        f'args = [{json.dumps(str(ROOT / "mcp_stub.py"))}, {json.dumps(str(mcp_log))}]\n'
                        'default_tools_approval_mode = "approve"\n')
            proc, rpc = app("tools", ["-c", "features.shell_tool=false", "-c", "features.tool_search=false",
                                      "-c", "skills.bundled.enabled=false", "-c", "skills.include_instructions=false"])
            tid = start(rpc, cwd)
            provider.plan(tool=("echo", {"text": "synthetic"}), namespace="mcp__thalamus")
            provider.plan(text="after-mcp")
            summary["checks"]["mcp_turn_start"] = turn(rpc, tid, "MCP_SYNTHETIC_USER")
            summary["checks"]["mcp_turn_end"] = completed(rpc, tid)
            provider.plan(tool=("exec_command", {"cmd": "printf SHOULD_NOT_EXECUTE"}))
            provider.plan(text="after-disabled-shell")
            summary["checks"]["disabled_shell_start"] = turn(rpc, tid, "DISABLED_SHELL_SYNTHETIC_USER")
            summary["checks"]["disabled_shell_end"] = completed(rpc, tid)
            processes.stop(proc)
            (codex_home / "config.toml").write_text(config_text(provider))
        if args.scenario in ["isolation", "all"]:
            subprocess.run(["/usr/bin/git", "init", "-q", str(cwd)], env=env, cwd=cwd, check=True)
            (codex_home / "AGENTS.md").write_text("CODEX_HOME_AGENTS_SENTINEL\n")
            (cwd / "AGENTS.md").write_text("PROJECT_AGENTS_SENTINEL\n")
            (home / ".codex").mkdir(exist_ok=True)
            (home / ".codex/config.toml").write_text('developer_instructions = "WRONG_HOME_CONFIG_SENTINEL"\n')
            (codex_home / "poison.config.toml").write_text('developer_instructions = "PROFILE_SENTINEL"\n')
            skill = cwd / ".agents/skills/probe/SKILL.md"
            skill.parent.mkdir(parents=True)
            skill.write_text("---\nname: sentinel-skill\ndescription: PROJECT_SKILL_SENTINEL\n---\nNo actions.\n")
            (cwd / ".codex").mkdir()
            (cwd / ".codex/config.toml").write_text(
                'developer_instructions = "PROJECT_CONFIG_SENTINEL"\n'
                f'[mcp_servers.ambient]\ncommand = {json.dumps(sys.executable)}\n'
                f'args = [{json.dumps(str(ROOT / "mcp_stub.py"))}, {json.dumps(str(out / "ambient-mcp.jsonl"))}]\n')
            with (codex_home / "config.toml").open("a") as f:
                f.write(f'\n[projects.{json.dumps(str(cwd))}]\ntrust_level = "trusted"\n')
            proc, rpc = app("ambient", ["-c", "project_doc_max_bytes=32768"])
            tid = start(rpc, cwd)
            summary["checks"]["config_layers"] = rpc.call("config/read", {"includeLayers": True, "cwd": str(cwd)})
            provider.plan(text="ambient")
            turn(rpc, tid, "AMBIENT_SYNTHETIC_USER")
            summary["checks"]["ambient_end"] = completed(rpc, tid)
            processes.stop(proc)
            overrides = ["-c", "project_doc_max_bytes=0", "-c", "skills.bundled.enabled=false",
                         "-c", "skills.include_instructions=false", "-c", "features.plugins=false",
                         "-c", "features.hooks=false", "-c", "features.plugin_hooks=false",
                         "-c", 'developer_instructions="PRIVATE_DEVELOPER_INSTRUCTIONS"',
                         "-c", "mcp_servers.ambient.enabled=false"]
            proc, rpc = app("isolated", overrides)
            tid = start(rpc, cwd)
            provider.plan(text="isolated")
            turn(rpc, tid, "ISOLATED_SYNTHETIC_USER")
            summary["checks"]["isolated_end"] = completed(rpc, tid)
            summary["checks"]["skills_list"] = rpc.call("skills/list", {"cwds": [str(cwd)], "forceReload": True})
            processes.stop(proc)
            (codex_home / "AGENTS.md").unlink()
            proc, rpc = app("sealed", [*overrides, "-c", 'skills.config=[{name="sentinel-skill",enabled=false}]'])
            tid = start(rpc, cwd)
            provider.plan(text="sealed")
            turn(rpc, tid, "SEALED_SYNTHETIC_USER")
            summary["checks"]["sealed_end"] = completed(rpc, tid)
            summary["checks"]["sealed_skills"] = rpc.call("skills/list", {"cwds": [str(cwd)], "forceReload": True})
            processes.stop(proc)
            (codex_home / "config.toml").write_text(config_text(provider))
        if args.scenario in ["auto-compact", "all"]:
            proc, rpc = app("auto-compact", ["-c", "model_auto_compact_token_limit=1000"])
            tid = start(rpc, cwd)
            provider.plan(text="high-usage", tokens=2000)
            turn(rpc, tid, "AUTO_COMPACT_FIRST")
            completed(rpc, tid)
            provider.plan(text="after-auto")
            turn(rpc, tid, "AUTO_COMPACT_SECOND")
            summary["checks"]["auto_compact_end"] = completed(rpc, tid)
            processes.stop(proc)
        if args.scenario in ["remote-compact", "all"]:
            proc, rpc = app("remote-compact", ["-c", 'model_providers.probe.name="OpenAI"'])
            tid = start(rpc, cwd)
            provider.plan(text="remote-before")
            turn(rpc, tid, "REMOTE_COMPACT_FIRST")
            completed(rpc, tid)
            summary["checks"]["remote_compact_start"] = rpc.call("thread/compact/start", {"threadId": tid})
            summary["checks"]["remote_bad_compact_end"] = completed(rpc, tid)
            provider.plan(compaction=True)
            summary["checks"]["remote_compact_retry"] = rpc.call("thread/compact/start", {"threadId": tid})
            summary["checks"]["remote_compact_end"] = completed(rpc, tid)
            provider.plan(text="remote-after")
            turn(rpc, tid, "REMOTE_COMPACT_SECOND")
            summary["checks"]["remote_after_end"] = completed(rpc, tid)
            processes.stop(proc)
            proc, rpc = app("remote-compact-v1", ["-c", 'model_providers.probe.name="OpenAI"',
                                                  "-c", "features.remote_compaction_v2=false"])
            tid = start(rpc, cwd)
            provider.plan(text="remote-v1-before")
            turn(rpc, tid, "REMOTE_V1_FIRST")
            completed(rpc, tid)
            summary["checks"]["remote_v1_compact_start"] = rpc.call("thread/compact/start", {"threadId": tid})
            summary["checks"]["remote_v1_compact_end"] = completed(rpc, tid)
            provider.plan(text="remote-v1-after")
            turn(rpc, tid, "REMOTE_V1_SECOND")
            summary["checks"]["remote_v1_after_end"] = completed(rpc, tid)
            processes.stop(proc)
        if args.scenario in ["approval", "all"]:
            proc, rpc = app("approval")
            tid = start(rpc, cwd, approvalPolicy="on-request")
            provider.plan(tool=("exec_command", {"cmd": "printf synthetic-approval", "sandbox_permissions": "require_escalated",
                                               "justification": "Synthetic approval probe; no writes."}))
            provider.plan(text="after-denial")
            turn(rpc, tid, "APPROVAL_SYNTHETIC_USER")
            request = rpc.wait(lambda o: o.get("method") == "item/commandExecution/requestApproval")
            summary["checks"]["approval_request"] = request
            rpc.send({"id": request["id"], "result": {"decision": "decline"}})
            summary["checks"]["approval_end"] = completed(rpc, tid)
            processes.stop(proc)
            provider.plan(tool=("exec_command", {"cmd": "printf synthetic-exec-approval",
                                               "sandbox_permissions": "require_escalated", "justification": "Probe"}))
            provider.plan(text="after-exec-approval")
            err = (out / "exec-approval.stderr").open("w")
            files.append(err)
            proc = processes.spawn([args.codex, "-a", "on-request", "exec", "--skip-git-repo-check", "--json",
                                    "EXEC_APPROVAL_SYNTHETIC_USER"], env, cwd, err)
            stdout, _ = proc.communicate(timeout=35)
            (out / "exec-approval.jsonl").write_text(stdout)
            summary["checks"]["exec_approval_exit"] = proc.returncode
            processes.stop(proc)
        if args.scenario in ["gateway", "all"]:
            proc, rpc = app("gateway", ["-c", f'model_providers.probe.base_url="{provider.url.replace("/v1", "/gateway/v1")}"'])
            tid = start(rpc, cwd)
            provider.plan(text="gateway-first", reasoning=True)
            turn(rpc, tid, "GATEWAY_FIRST_USER")
            completed(rpc, tid)
            provider.plan(text="gateway-second")
            turn(rpc, tid, "GATEWAY_SECOND_USER")
            summary["checks"]["gateway_end"] = completed(rpc, tid)
            processes.stop(proc)
        if args.scenario in ["exec", "all"]:
            err = (out / "exec.stderr").open("w")
            files.append(err)
            provider.plan(text="exec-ok")
            proc = processes.spawn([args.codex, "exec", "--skip-git-repo-check", "--json",
                                    "EXEC_SYNTHETIC_USER"], env, cwd, err)
            stdout, _ = proc.communicate(timeout=35)
            (out / "exec.jsonl").write_text(stdout)
            summary["checks"]["exec_exit"] = proc.returncode
            processes.stop(proc)
        if args.scenario in ["exec-isolation", "all"]:
            (codex_home / "config.toml").write_text('developer_instructions = "IGNORED_USER_CONFIG_SENTINEL"\n')
            fake = ('{name="Synthetic local provider",base_url=' + json.dumps(provider.url) +
                    ',wire_api="responses",env_key="PROBE_API_KEY",supports_websockets=false,'
                    'requires_openai_auth=false,request_max_retries=0,stream_max_retries=0}')
            overrides = ["-c", 'model_provider="probe"', "-c", 'model="gpt-5.4"',
                         "-c", "model_providers.probe=" + fake, "-c", 'cli_auth_credentials_store="file"',
                         "-c", "project_doc_max_bytes=0", "-c", 'developer_instructions="EXPLICIT_EXEC_CONFIG"',
                         "-c", "skills.include_instructions=false", "-c", "skills.bundled.enabled=false"]
            err = (out / "exec-isolation.stderr").open("w")
            files.append(err)
            provider.plan(text="exec-isolated")
            proc = processes.spawn([args.codex, "exec", "--ignore-user-config", "--ignore-rules",
                                    "--skip-git-repo-check", "--json", *overrides,
                                    "EXEC_ISOLATION_SYNTHETIC_USER"], env, cwd, err)
            stdout, _ = proc.communicate(timeout=35)
            (out / "exec-isolation.jsonl").write_text(stdout)
            summary["checks"]["exec_isolation_exit"] = proc.returncode
            processes.stop(proc)
            (codex_home / "config.toml").write_text(config_text(provider))
        if args.scenario in ["mcp-server", "all"]:
            err = (out / "mcp-server.stderr").open("w")
            files.append(err)
            proc = processes.spawn([args.codex, "mcp-server"], env, cwd, err)
            rpc = Rpc(proc, out, "mcp-server")
            summary["checks"]["mcp_initialize"] = rpc.call("initialize", {
                "protocolVersion": "2024-11-05", "capabilities": {},
                "clientInfo": {"name": "probe", "version": "1"}})
            rpc.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
            summary["checks"]["mcp_tools"] = rpc.call("tools/list", {})
            processes.stop(proc)
    finally:
        provider.release.set()
        processes.close()
        provider.close()
        for f in files:
            f.close()
        # Observation only. A child this object still holds, and has not reaped, can be asked
        # whether it is running; nothing is signalled here.
        leftovers = [proc.pid for proc in processes.children if proc.poll() is None]
        census: dict[str, Any] = {"available": False}
        try:
            ps = subprocess.run(["/bin/ps", "-axo", "pid=,ppid=,command="], capture_output=True,
                                text=True, timeout=10, check=True)
            census = {"available": True, "private_path_processes": [line for line in ps.stdout.splitlines()
                       if str(private) in line]}
        except (OSError, subprocess.SubprocessError) as error:
            census["error"] = str(error)
        summary["cleanup"] = {"child_pids": [p.pid for p in processes.children],
                              "all_children_reaped": all(p.poll() is not None for p in processes.children),
                              "remaining_process_groups": leftovers, "process_census": census}
        summary["http_request_count"] = len(provider.requests)
        dump(out / "summary.json", summary)
        print(json.dumps({"version": summary.get("version"), "checks": list(summary["checks"]),
                          "http_requests": len(provider.requests), "cleanup": summary["cleanup"]}, indent=2))
        if leftovers or census.get("private_path_processes"):
            raise RuntimeError("Processes still reference the private scratch directory or owned groups")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--codex", default=str(Path.home() / ".local/bin/codex"))
    parser.add_argument("--output", default=str(ROOT / "scratch" / time.strftime("run-%Y%m%d-%H%M%S")))
    parser.add_argument("--scenario", choices=["all", "lifecycle", "exec", "mcp-server", "tools", "isolation", "auto-compact", "remote-compact", "approval", "gateway", "exec-isolation"], default="all")
    args = parser.parse_args()
    args.codex = str(Path(args.codex).resolve())
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: sys.exit(130))
    run(args)


if __name__ == "__main__":
    main()
