#!/usr/bin/env python3
"""Live local test of the Thalamus Pi bridge extension in real Pi 1.3.0.

Requires THALAMUS_PI_BIN: the Pi 1.3.0 release executable (for example
`<prefix>/node_modules/.bin/pi` after `npm install --prefix <prefix>
@earendil-works/pi-coding-agent@1.3.0`), and `node` on PATH. The only model is
`probes/pi/mock_provider.py` on loopback, so no model quota is used; a small fake harness module
stands in for the module's bridge server. Every Pi gets a private HOME, agent directory, session
directory and working directory under one temporary root and an environment built from scratch:
the operator's ~/.pi is never read or written (its config files are compared by size and mtime
only). The bridge token reaches Pi on an inherited descriptor, as the Pi host passes it.

Each assertion prints one `CHECK <name> passed|FAILED` line; the run exits 1 after cleanup if any
check failed. Run from the repository root:

    THALAMUS_PI_BIN=/path/to/pi python3 pi-extension/thalamus/test/live.py
"""
import io
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
EXTENSION = HERE.parent
ROOT = HERE.parents[2]
# probes/opencode has its own mock_provider.py and probe.py; probes/pi must come first so those
# names resolve to the Pi ones. Only process_guard is taken from probes/opencode.
sys.path.insert(0, str(ROOT / "probes" / "opencode"))
sys.path.insert(0, str(ROOT / "probes" / "pi"))
from mock_provider import Mock  # noqa: E402
from probe import Rpc, operator_fingerprint, text_of  # noqa: E402
from process_guard import ProcessGroupManager, ensure_private_port  # type: ignore[reportMissingImports]  # noqa: E402

PI_VERSION = "1.3.0"
# A fixed, unusual descriptor number for the token, so the tool shell's view of it is unambiguous.
TOKEN_FD = 37
FAILED = []
PASSED = []


def check(name, condition, detail=""):
    print("CHECK", name, "passed" if condition else "FAILED", detail, flush=True)
    (PASSED if condition else FAILED).append(name)


# ---------------------------------------------------------------------------------------------
# Model stand-in: the probe's mock provider plus one marker. `ENV_DUMP` makes the model run a
# shell that prints its environment and tries to read the token descriptor.


class EnvMock(Mock):
    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw)
        messages = body.get("messages", [])
        users = [m for m in messages if m.get("role") == "user"]
        if users and "ENV_DUMP" in text_of(users[-1]) and messages[-1].get("role") == "user":
            with Mock.lock:
                Mock.requests.append({"path": self.path, "body": body})
            command = "env; (cat <&%d) 2>/dev/null || echo NO_TOKEN_FD" % TOKEN_FD
            delta = {"role": "assistant", "content": None, "tool_calls": [{
                "index": 0, "id": "call_env_%d" % len(Mock.requests), "type": "function",
                "function": {"name": "bash", "arguments": json.dumps({"command": command})}}]}
            chunk = {"id": "chatcmpl-env", "object": "chat.completion.chunk", "created": 1, "model": "probe",
                     "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
            end = {"id": "chatcmpl-env", "object": "chat.completion.chunk", "created": 1, "model": "probe",
                   "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]}
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(("data: %s\n\ndata: %s\n\ndata: [DONE]\n\n" % (json.dumps(chunk), json.dumps(end))).encode())
            return
        if users and "NO_USAGE" in text_of(users[-1]):
            # A provider that reports no usage: Pi keeps its all-zero default for the response.
            with Mock.lock:
                Mock.requests.append({"path": self.path, "body": body})
            chunk = {"id": "chatcmpl-nousage", "object": "chat.completion.chunk", "created": 1, "model": "probe",
                     "choices": [{"index": 0, "delta": {"role": "assistant", "content": "PROBE_DONE"}, "finish_reason": None}]}
            end = {"id": "chatcmpl-nousage", "object": "chat.completion.chunk", "created": 1, "model": "probe",
                   "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(("data: %s\n\ndata: %s\n\ndata: [DONE]\n\n" % (json.dumps(chunk), json.dumps(end))).encode())
            return
        self.rfile = io.BytesIO(raw)
        super().do_POST()


def provider_requests():
    with Mock.lock:
        return len(Mock.requests)


def provider_request(index):
    with Mock.lock:
        return Mock.requests[index]


# ---------------------------------------------------------------------------------------------
# Harness module stand-in: bridge protocol v2 over loopback HTTP with the session bearer.
# `modes` makes one hook (or path) fail in a named way; everything else is allowed.


class Module(BaseHTTPRequestHandler):
    token = ""
    calls = []
    modes = {}
    notices = {}
    lock = threading.Lock()

    def log_message(self, format, *args):
        pass

    def _send(self, status, raw):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        try:
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length") or "0"))
        body = json.loads(raw or b"{}")
        authorized = self.headers.get("Authorization") == "Bearer " + Module.token
        key = body.get("hook") if self.path == "/bridge/v2/hook" else self.path
        with Module.lock:
            Module.calls.append({"path": self.path, "key": key, "authorized": authorized, "body": body,
                                 "at": time.monotonic()})
            mode = Module.modes.get(key, "allow")
        if not authorized:
            return self._send(401, b'{"error":"unauthorized"}')
        envelope = {"protocol_version": 2, "request_id": body.get("request_id")}
        if mode == "drop":
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        if mode == "timeout":
            time.sleep(1.6)
        if mode == "deny":
            return self._send(200, json.dumps(dict(envelope, decision="deny", reason="live refusal")).encode())
        if mode == "malformed":
            return self._send(200, b"not JSON")
        if mode == "oversized":
            return self._send(200, json.dumps(dict(envelope, decision="allow", padding="x" * 1_048_577)).encode())
        if mode == "http_error":
            return self._send(500, json.dumps(dict(envelope, decision="allow")).encode())
        if self.path == "/bridge/v2/admit":
            reply = dict(envelope, decision="allow")
        elif self.path == "/bridge/v2/observe":
            reply = dict(envelope, accepted=True)
        elif self.path == "/bridge/v2/notice":
            content = Module.notices.get(body.get("delivery_id"))
            reply = dict(envelope, decision="allow", notice={"delivery_id": body.get("delivery_id"), "content": content}) \
                if content else dict(envelope, decision="deny")
        else:
            reply = dict(envelope, decision="allow")
        return self._send(200, json.dumps(reply).encode())


def module_calls(session=None, key=None, since=0.0):
    with Module.lock:
        return [c for c in Module.calls if (session is None or c["body"].get("session_id") == session)
                and (key is None or c["key"] == key) and c["at"] >= since]


class QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        # The bridge closes its side early on purpose (deadline, oversized reply); that is expected.
        if not isinstance(sys.exc_info()[1], (ConnectionResetError, BrokenPipeError)):
            super().handle_error(request, client_address)


def serve(handler):
    # HTTP/1.0 handlers close each connection, so shutting the server down really leaves nothing
    # answering: no kept-alive connection survives to serve the bridge's next call.
    server = QuietServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    ensure_private_port(port)
    return port


# ---------------------------------------------------------------------------------------------
# Private Pi launch.


class Scratch:
    def __init__(self, pi_binary, provider_port, guard):
        self.guard = guard
        self.root = guard.new_runtime_dir(prefix="thalamus-pi-live-")
        self.pi = pi_binary
        self.home = self.root / "home"
        self.agent = self.root / "agent"
        self.sessions = self.root / "sessions"
        self.work = self.root / "work"
        for path in (self.home, self.agent, self.sessions, self.work):
            path.mkdir()
        # The module stages the extension directory; copying it here does the same, without tests.
        self.extension = self.root / "extension"
        shutil.copytree(EXTENSION, self.extension, ignore=shutil.ignore_patterns("test"))
        # index.mjs imports its sibling ../mc-ui, which the module stages next to it.
        shutil.copytree(EXTENSION.parent / "mc-ui", self.root / "mc-ui", ignore=shutil.ignore_patterns("*.test.mjs"))
        self.sabotage = self.root / "sabotage.mjs"
        shutil.copyfile(HERE / "fixtures" / "sabotage.mjs", self.sabotage)
        (self.agent / "models.json").write_text(json.dumps({"providers": {"probe": {
            "baseUrl": "http://127.0.0.1:%d/v1" % provider_port, "api": "openai-completions",
            "apiKey": "probe-fake-key",
            "models": [{"id": "probe", "name": "Probe", "contextWindow": 32768, "maxTokens": 1024,
                        "input": ["text"], "reasoning": False}]}}}))
        # Keep automatic compaction off so scripted prompt sequences stay predictable; retries
        # are off so a refused step ends the run instead of being re-sent.
        (self.agent / "settings.json").write_text(json.dumps({
            "defaultProvider": "probe", "defaultModel": "probe", "steeringMode": "all",
            "compaction": {"enabled": False, "keepRecentTokens": 0}, "retry": {"enabled": False}}))

    def env(self, extra):
        env = {
            "PATH": str(Path(shutil.which("node")).parent) + ":/usr/bin:/bin",
            "HOME": str(self.home),
            "TMPDIR": str(self.root),
            "LANG": "en_US.UTF-8",
            "PI_CODING_AGENT_DIR": str(self.agent),
            "PI_OFFLINE": "1",
            "PI_SKIP_VERSION_CHECK": "1",
            "PI_TELEMETRY": "0",
        }
        env.update(extra)
        return env


class Pi:
    """One owned Pi process in its own process group, with the bridge token on TOKEN_FD."""

    def __init__(self, scratch, label, bridge_url, token, sabotage=False, extra_env=None, session_id=None):
        self.scratch = scratch
        self.session_id = session_id or "thalamus-live-%s-%s" % (label, secrets.token_hex(4))
        self.stderr_path = scratch.root / ("%s.stderr" % label)
        self.stderr = self.stderr_path.open("wb")
        argv = [str(scratch.pi), "--mode", "rpc", "--session-dir", str(scratch.sessions),
                "--session-id", self.session_id, "--no-extensions"]
        if sabotage:
            argv += ["--extension", str(scratch.sabotage)]
        argv += ["--extension", str(scratch.extension / "index.mjs"),
                 "--no-skills", "--no-prompt-templates", "--no-context-files", "--no-mcp", "--no-approve",
                 "--offline", "--provider", "probe", "--model", "probe"]
        read_end, write_end = os.pipe()
        os.write(write_end, (token + "\n").encode())
        os.close(write_end)
        os.dup2(read_end, TOKEN_FD, inheritable=True)
        os.close(read_end)
        env = scratch.env(dict({"THALAMUS_BRIDGE_URL": bridge_url, "THALAMUS_BRIDGE_TOKEN_FD": str(TOKEN_FD),
                                "THALAMUS_PI_VERSION": PI_VERSION}, **(extra_env or {})))
        try:
            self.process = scratch.guard.start(argv, runtime_dir=scratch.root, cwd=scratch.work, env=env,
                                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.stderr,
                                                pass_fds=(TOKEN_FD,))
        finally:
            os.close(TOKEN_FD)
        self.rpc = Rpc(self.process, label)
        self.started = time.monotonic()

    def ready(self):
        return self.rpc.send({"type": "get_state"}, timeout=30)

    def turn(self, message, settle=20.0):
        """Send one prompt and wait for agent_settled: (response, settled event, new request indexes, mark)."""
        before = provider_requests()
        mark = self.rpc.mark()
        response = self.rpc.send({"type": "prompt", "message": message})
        _, settled = self.rpc.wait_settled(mark, settle)
        # Let a request that escaped a fence reach the mock before counting.
        time.sleep(0.2)
        return response, settled[1] if settled else None, list(range(before, provider_requests())), mark

    def events_since(self, mark, kind):
        with self.rpc.cond:
            return [e for _, e in self.rpc.events[mark:] if e.get("type") == kind]

    def stop(self):
        if self.process.poll() is None:
            try:
                self.process.stdin.close()
                self.process.wait(timeout=10)
            except (BrokenPipeError, subprocess.TimeoutExpired):
                pass
        self.scratch.guard.stop(self.process)
        self.stderr.close()

    def stderr_text(self):
        return self.stderr_path.read_text(errors="replace")


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def our_errors(pi, mark):
    """extension_error events raised by the bridge's fences (a fence must abort, never throw)."""
    return [e for e in pi.events_since(mark, "extension_error")
            if e.get("event") in ("context", "before_provider_request", "tool_call")
            and "sabotage" not in str(e.get("extensionPath", ""))]


def refused_turn(pi, label, message):
    response, settled, reqs, mark = pi.turn(message)
    print("REFUSED_TURN", label, json.dumps({"requests": len(reqs), "settled": settled,
                                             "errors": our_errors(pi, mark)}), flush=True)
    check("ZERO_PROVIDER_REQUESTS_" + label, response.get("success") is True and settled is not None
          and len(reqs) == 0 and settled.get("aborted") is True and not our_errors(pi, mark))
    return mark


# ---------------------------------------------------------------------------------------------
# Phases.


def phase_module_absent(scratch, token):
    """Nothing listens at the bridge URL: admission fails and no step reaches the provider."""
    pi = Pi(scratch, "absent", "http://127.0.0.1:%d" % free_port(), token)
    try:
        pi.ready()
        refused_turn(pi, "MODULE_ABSENT", "LIVE_ABSENT_BYTES")
        stderr = pi.stderr_text()
        check("ABSENT_MODULE_REPORTED_WITHOUT_TOKEN", "THALAMUS_MODEL_SEND_REFUSED" in stderr and token not in stderr)
    finally:
        pi.stop()


def phase_main(scratch, url, token, module_server):
    pi = Pi(scratch, "main", url, token, sabotage=True)
    sid = pi.session_id
    try:
        state = pi.ready()
        check("PI_READY", state.get("success") is True)
        # Admission starts on session_start, before any prompt is sent.
        check("ADMITTED_BEFORE_FIRST_PROMPT", wait_for(lambda: module_calls(sid, "/bridge/v2/admit")))
        admit = module_calls(sid, "/bridge/v2/admit")[0]
        print("ADMISSION", json.dumps({k: admit["body"].get(k) for k in ("plugin_version", "pi_version", "capabilities")}), flush=True)
        check("ADMISSION_AUTHENTICATED_WITH_FD_TOKEN", admit["authorized"] and admit["body"].get("pi_version") == PI_VERSION
              and admit["body"]["capabilities"].get("dispatch_fence") is True)

        # Allowed: one step, gated by both fences with the same step id.
        _, settled, reqs, _ = pi.turn("LIVE_PLAIN_BYTES")
        context = module_calls(sid, "pi.context")
        dispatch = module_calls(sid, "pi.before_provider_request")
        check("ALLOWED_STEP_REACHES_PROVIDER_ONCE", settled is not None and settled.get("aborted") is False and len(reqs) == 1)
        check("BOTH_FENCES_ASKED_FOR_THE_SAME_STEP", len(context) == 1 and len(dispatch) == 1
              and context[0]["body"]["payload"]["step_id"] == dispatch[0]["body"]["payload"]["step_id"]
              and dispatch[0]["body"]["payload"].get("api") == "openai-completions")

        # Tool gate: allowed, then refused.
        _, settled, reqs, _ = pi.turn("TOOL_TURN LIVE_TOOL")
        tools = module_calls(sid, "pi.tool_call")
        tail = provider_request(reqs[-1])["body"]["messages"] if reqs else []
        check("ALLOWED_TOOL_RUNS", len(reqs) == 2 and bool(tools) and tools[-1]["body"]["payload"]["tool"] == "bash"
              and tools[-1]["body"]["payload"]["args"] == {"command": "printf PROBE_TOOL"}
              and any(m.get("role") == "tool" and text_of(m) == "PROBE_TOOL" for m in tail))
        Module.modes = {"pi.tool_call": "deny"}
        mark = pi.rpc.mark()
        _, settled, reqs, _ = pi.turn("TOOL_TURN GATE_DENY")
        Module.modes = {}
        ends = pi.events_since(mark, "tool_execution_end")
        tail = provider_request(reqs[-1])["body"]["messages"] if reqs else []
        tool_texts = [text_of(m) for m in tail if m.get("role") == "tool"]
        print("REFUSED_TOOL", json.dumps({"tool_results": tool_texts[-1:], "is_error": [e.get("isError") for e in ends]}), flush=True)
        check("REFUSED_TOOL_NEVER_RUNS", bool(ends) and ends[-1].get("isError") is True and bool(tool_texts)
              and "THALAMUS_TOOL_REFUSED" in tool_texts[-1] and "PROBE_GATE" != tool_texts[-1])

        # The model's shell inherits neither the bridge variables nor the token descriptor.
        _, settled, reqs, _ = pi.turn("ENV_DUMP")
        tail = provider_request(reqs[-1])["body"]["messages"] if reqs else []
        dump = "".join(text_of(m) for m in tail if m.get("role") == "tool")
        print("TOOL_SHELL_ENV_HAS_PI_DIR", "PI_CODING_AGENT_DIR" in dump, flush=True)
        check("TOOL_SHELL_SEES_NO_TOKEN", "PI_CODING_AGENT_DIR" in dump and token not in dump
              and "THALAMUS_BRIDGE_" not in dump and "NO_TOKEN_FD" in dump)

        # Every fence failure ends in an abort with no provider request.
        for hook, short in (("pi.context", "CONTEXT"), ("pi.before_provider_request", "DISPATCH")):
            for mode in ("deny", "timeout", "drop", "malformed", "oversized", "http_error"):
                Module.modes = {hook: mode}
                refused_turn(pi, "%s_%s" % (short, mode.upper()), "LIVE_FENCE %s %s" % (hook, mode))
        Module.modes = {}
        # Make the bridge's own code throw inside each fence (the sabotage extension arms that on the
        # SABOTAGE_* prompts): each turn must still send nothing, and the failing fence asks no module.
        since = time.monotonic()
        refused_turn(pi, "CONTEXT_EXTENSION_EXCEPTION", "SABOTAGE_CONTEXT")
        check("CONTEXT_EXCEPTION_SENT_NO_HOOK", not module_calls(sid, "pi.context", since=since))
        since = time.monotonic()
        refused_turn(pi, "DISPATCH_EXTENSION_EXCEPTION", "SABOTAGE_DISPATCH")
        check("DISPATCH_EXCEPTION_AFTER_ALLOWED_CONTEXT", len(module_calls(sid, "pi.context", since=since)) == 1
              and not module_calls(sid, "pi.before_provider_request", since=since))
        # The bridge's JSON reports on stderr show that both sabotaged turns were refused because the
        # bridge caught its own exception (reason "exception"), not for some other reason.
        reports = [json.loads(line) for line in pi.stderr_text().splitlines() if line.startswith("{")]
        exceptions = {r.get("hook") for r in reports if r.get("code") == "THALAMUS_MODEL_SEND_REFUSED"
                      and r.get("reason") == "exception"}
        check("OWN_EXCEPTIONS_BECAME_ABORTS", exceptions == {"pi.context", "pi.before_provider_request"})
        # The same Pi still sends when allowed, so the earlier turns that sent nothing were refusals by
        # the bridge, not a broken host.
        _, settled, reqs, _ = pi.turn("LIVE_AFTER_FENCES_BYTES")
        check("ALLOWED_AFTER_REFUSALS", settled is not None and settled.get("aborted") is False and len(reqs) == 1)

        # Notice: the command carries only the delivery id; the bytes come from the module.
        notice_bytes = "NOTICE_LIVE_BYTES\n  kept spacing \nUnicode: café 🧭"
        Module.notices = {"dlv_live_1": notice_bytes}
        response, settled, reqs, _ = pi.turn("/thalamus-notice dlv_live_1")
        entries = pi.rpc.send({"type": "get_entries"})["data"]["entries"]
        custom = [e for e in entries if e.get("type") == "custom_message"]
        print("NOTICE_ENTRY", json.dumps(custom[-1] if custom else None, ensure_ascii=False), flush=True)
        check("NOTICE_COMMAND_HANDLED", response.get("success") is True)
        check("NOTICE_ROW_HAS_MODULE_BYTES", len(custom) == 1 and custom[0].get("customType") == "thalamus-notice"
              and custom[0].get("content") == notice_bytes and custom[0].get("display") is False
              and custom[0].get("details") == {"delivery_id": "dlv_live_1"})
        wire = provider_request(reqs[0])["body"]["messages"] if reqs else []
        check("NOTICE_REACHES_MODEL_AS_USER_TEXT", len(reqs) == 1
              and any(m.get("role") == "user" and text_of(m) == notice_bytes for m in wire))
        before = provider_requests()
        mark = pi.rpc.mark()
        response = pi.rpc.send({"type": "prompt", "message": "/thalamus-notice dlv_unknown"})
        time.sleep(1.0)
        errors = pi.events_since(mark, "extension_error")
        entries = pi.rpc.send({"type": "get_entries"})["data"]["entries"]
        print("NOTICE_REFUSED", json.dumps({"response": {k: response.get(k) for k in ("success", "data")}, "errors": errors}), flush=True)
        check("REFUSED_NOTICE_ADDS_NOTHING", provider_requests() == before
              and len([e for e in entries if e.get("type") == "custom_message"]) == 1
              and any(e.get("event") == "command" and e.get("error") == "THALAMUS_NOTICE_REFUSED" for e in errors))

        # Observations reached the module with the session's identity.
        observed = {c["body"].get("hook") for c in module_calls(sid, "/bridge/v2/observe")}
        print("OBSERVED_HOOKS", sorted(observed), flush=True)
        check("OBSERVATIONS_DELIVERED", {"pi.session_start", "pi.message_end", "pi.agent_settled", "pi.tool_result"} <= observed)
        check("EVERY_MODULE_CALL_AUTHENTICATED", all(c["authorized"] for c in module_calls(sid)))

        # The module dies mid-session: the next step is refused.
        module_server.shutdown()
        module_server.server_close()
        refused_turn(pi, "MODULE_DIED", "LIVE_AFTER_MODULE_DEATH_BYTES")
        stderr = pi.stderr_text()
        check("STDERR_HAS_NO_TOKEN", token not in stderr)
    finally:
        pi.stop()


def main():
    startup_reaper = ProcessGroupManager("pi-extension-live")
    startup_reaper.cleanup()
    pi_binary = os.environ.get("THALAMUS_PI_BIN")
    if not pi_binary or not Path(pi_binary).is_file():
        print("THALAMUS_PI_BIN must name the Pi %s executable" % PI_VERSION, file=sys.stderr)
        return 2
    if not shutil.which("node"):
        print("node must be on PATH", file=sys.stderr)
        return 2
    operator_before = operator_fingerprint()
    provider = serve(EnvMock)
    token = secrets.token_hex(24)
    Module.token = token
    manager = ProcessGroupManager("pi-extension-live")
    scratch = Scratch(Path(pi_binary), provider.server_port, manager)
    modules = []
    try:
        version = subprocess.run([pi_binary, "--version"], env=scratch.env({}), cwd=scratch.work,
                                 capture_output=True, text=True, timeout=30)
        print("PI_VERSION", version.stdout.strip(), "NODE", subprocess.run(["node", "--version"], capture_output=True,
                                                                            text=True).stdout.strip(), flush=True)
        check("PI_IS_PINNED_VERSION", version.stdout.strip() == PI_VERSION)
        phase_module_absent(scratch, token)
        modules.append(serve(Module))
        url = "http://127.0.0.1:%d" % modules[-1].server_port
        phase_main(scratch, url, token, modules[-1])
        print("MODEL_REQUESTS_TOTAL", provider_requests(), flush=True)
    finally:
        provider.shutdown()
        provider.server_close()
        for server in modules:
            try:
                server.shutdown()
                server.server_close()
            except OSError:
                pass
        manager.cleanup()
        shutil.rmtree(scratch.root, ignore_errors=True)
        print("SCRATCH_REMOVED", not scratch.root.exists(), flush=True)
    check("OPERATOR_CONFIG_UNCHANGED", operator_before == operator_fingerprint())
    print("CHECKS_PASSED", len(PASSED), "CHECKS_FAILED", len(FAILED), flush=True)
    if FAILED:
        print("FAILED_CHECKS", FAILED, flush=True)
        return 1
    print("ALL_CHECKS_PASSED", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
