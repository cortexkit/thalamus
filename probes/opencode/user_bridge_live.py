#!/usr/bin/env python3
"""Live check of Thalamus's user-OpenCode mode on a private OpenCode 1.18.35 server.

The server loads Thalamus's user entry (opencode-plugin/thalamus/user.mjs) first
and a stub of Magic Context's standalone plugin second. A fake Thalamus module
(an HTTP server plus a temporary data dir holding user-bridge/endpoint.json and
user-bridge/enrolled.json) answers admission, relays each Magic Context step
with a canned pass-through view, and a fake model provider answers the model.
Two sessions are opened and one is enrolled. The probe asserts that:
  - the enrolled session went through the module relay and the stub stood down;
  - the other session went through the stub, with no module traffic for it;
  - the provider got one request per session;
  - a historian run for the enrolled session creates a hidden child session
    that is marked as Thalamus-owned before its first prompt, so the stub
    stands down for it too;
  - after the fake module is killed, the enrolled session's next step is
    refused while the other session still runs.

Everything stays under a temporary HOME and loopback; port 9999 is refused.
Refusals need zero provider requests and either the named reply or its exact
UnknownError reference in a retained server error record. --evidence selects
the retained log directory; otherwise a private internal-docs directory is used.

    python3 probes/opencode/user_bridge_live.py

With --module-data-dir and --enroll-cmd the probe uses a running real module
instead of the fake one (see --help); the relay-count check then reads the
stub log only, and the kill check runs only with --stop-module-cmd.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
from probe import Mock, free_port, request  # noqa: E402
from process_guard import ProcessGroupManager, ensure_private_port  # noqa: E402
from refusal_evidence import REFUSAL_LOG_WAIT_SECONDS, model_refusal_evidence  # noqa: E402

OPENCODE_VERSION = "1.18.35"
USER_ENTRY = ROOT / "opencode-plugin" / "thalamus" / "user.mjs"


class FakeModule(ThreadingHTTPServer):
    """The module side of the user-mode contract, with canned answers."""

    def __init__(self, secret, binding_for):
        super().__init__(("127.0.0.1", 0), FakeModuleHandler)
        ensure_private_port(self.server_port)
        self.secret = secret
        self.binding_for = binding_for
        self.tokens = {}
        self.requests = []
        self.lock = threading.Lock()
        # Set by the probe to hand out one historian run on the next check-in.
        self.historian_claim = None
        self.historian_events = []


class FakeModuleHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def reply(self, status, body, content_type="application/json", headers=()):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        server = self.server
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        auth = self.headers.get("Authorization", "")
        session = self.headers.get("x-thalamus-session")
        body = None
        if self.headers.get("Content-Type", "").startswith("application/json") and raw:
            body = json.loads(raw)
            session = session or body.get("session") or body.get("session_id")
        with server.lock:
            server.requests.append({"path": self.path, "session": session, "auth": auth, "body": body})
        if self.path == "/bridge/v2/user/admit":
            if auth != "Bearer " + server.secret:
                return self.reply(401, {"error": "bad secret"})
            token = secrets.token_hex(16)
            server.tokens[body["session"]] = token
            return self.reply(200, {"decision": "bridged", "session_token": token, "binding": server.binding_for(body["session"])})
        if session not in server.tokens or auth != "Bearer " + server.tokens[session]:
            return self.reply(401, {"error": "bad session token"})
        if self.path == "/bridge/v2/mc/request":
            return self.reply(200, json.dumps({"view": "pass-through"}).encode(), "application/octet-stream",
                              [("x-thalamus-mc-source", "answer")])
        if self.path == "/bridge/v2/mc/cancel":
            return self.reply(200, {"cancelled": True})
        envelope = {"protocol_version": 2, "request_id": body["request_id"]}
        if self.path == "/bridge/v2/magic-context/ready":
            return self.reply(200, {**envelope, "decision": "allow"})
        if self.path == "/bridge/v2/historian/check-in":
            event = body.get("event")
            if event is not None:
                server.historian_events.append(event)
            claim, command = server.historian_claim, {"kind": "idle"}
            if event is None and claim is not None and claim["session_id"] == session:
                server.historian_claim = None
                command = {"kind": "run", "claim": claim, "deadline_ms": int(time.time() * 1000) + 60_000}
            return self.reply(200, {**envelope, "command": command})
        return self.reply(404, {"error": "not in the user-mode request set"})


def write_private(path, value):
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(json.dumps(value))
    os.chmod(temp, 0o600)
    os.replace(temp, path)


class Probe:
    def __init__(self, args):
        self.args = args
        self.guard = ProcessGroupManager("opencode-user-bridge-live")
        self.root = self.guard.new_runtime_dir(prefix="thalamus-user-bridge-")
        self.evidence = Path(args.evidence) if args.evidence else ROOT / ".cortexkit/internal-docs/research/user-bridge-live" / self.root.name
        self.process = None
        self.module = None
        self.provider = None
        self.password = None

    def check(self, condition, message):
        if not condition:
            raise AssertionError(message)
        print("ok:", message, flush=True)

    def setup(self):
        binary = shutil.which("opencode")
        if binary is None:
            raise RuntimeError("opencode must be installed")
        version = subprocess.check_output([binary, "--version"], text=True).strip()
        if version != OPENCODE_VERSION:
            raise RuntimeError("this probe is measured on OpenCode %s, found %s" % (OPENCODE_VERSION, version))
        print("OpenCode", version, flush=True)
        home, self.work = self.root / "home", self.root / "work"
        home.mkdir()
        self.work.mkdir()
        self.stub_log = self.root / "stub.jsonl"
        self.stub_log.touch()

        Mock.requests = []
        Mock.hold_next = Mock.fail_next = False
        Mock.release.set()
        self.provider = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
        ensure_private_port(self.provider.server_port)
        threading.Thread(target=self.provider.serve_forever, daemon=True).start()

        if self.args.module_data_dir:
            self.data_dir = Path(self.args.module_data_dir)
        else:
            self.data_dir = self.root / "module-data"
            bridge_dir = self.data_dir / "user-bridge"
            bridge_dir.mkdir(parents=True)
            os.chmod(bridge_dir, 0o700)
            mc = self.root / "mc"
            mc.mkdir()
            runner = mc / "host-runner.mjs"
            shutil.copyfile(HERE / "user_bridge_host_runner.mjs", runner)
            secret = secrets.token_hex(24)

            def binding_for(session):
                return {"enabled": True, "session": session, "harness": "opencode", "project_root": str(self.work),
                        "host_runner": str(runner), "storage_dir": str(mc / "store"), "config_path": str(mc / "config.jsonc"),
                        "subc": {"connection_file": str(mc / "subc-connection.json")},
                        "serializer_profile": "opencode-aisdk", "observation": "answer"}

            self.module = FakeModule(secret, binding_for)
            threading.Thread(target=self.module.serve_forever, daemon=True).start()
            write_private(bridge_dir / "endpoint.json", {"version": 1, "url": "http://127.0.0.1:%d" % self.module.server_port,
                                                         "secret": secret, "module_instance": str(uuid.uuid4())})
            write_private(bridge_dir / "enrolled.json", {"version": 1, "sessions": {}})

        config = {
            "$schema": "https://opencode.ai/config.json", "model": "probe/probe",
            "permission": "allow", "enabled_providers": ["probe"],
            # Thalamus's user entry first, the stand-in for Magic Context second.
            "plugin": [USER_ENTRY.as_uri(), (HERE / "user_bridge_stub_mc.mjs").as_uri()],
            "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback probe",
                "options": {"baseURL": "http://127.0.0.1:%s/v1" % self.provider.server_port, "apiKey": "fake"},
                "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}},
        }
        config_path = self.root / "opencode.json"
        config_path.write_text(json.dumps(config))
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("OPENCODE_", "THALAMUS_")) and key not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        self.password = secrets.token_hex(24)
        env.update({
            "HOME": str(home), "XDG_CONFIG_HOME": str(self.root / "config"),
            "XDG_DATA_HOME": str(self.root / "data"), "XDG_STATE_HOME": str(self.root / "state"),
            "XDG_CACHE_HOME": str(self.root / "cache"), "OPENCODE_CONFIG": str(config_path),
            "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true",
            "OPENCODE_SERVER_PASSWORD": self.password,
            "THALAMUS_HARNESS_DATA_DIR": str(self.data_dir),
            "USER_BRIDGE_PROBE_STUB_LOG": str(self.stub_log),
        })
        port = free_port()
        self.base = "http://127.0.0.1:%d" % port
        self.log = (self.root / "host.log").open("w+")
        # `serve` takes no directory argument, so argv[0] names the private run
        # directory the process guard requires; `executable` is the real binary.
        self.process = self.guard.start(
            [str(self.root / "opencode"), "serve", "--hostname", "127.0.0.1", "--port", str(port), "--print-logs"],
            runtime_dir=self.root, executable=binary, cwd=self.work, env=env, stdout=self.log, stderr=self.log)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError("private OpenCode exited during startup:\n" + self.tail())
            try:
                status, health = self.call("GET", "/global/health", timeout=1)
                if status == 200 and health.get("version") == OPENCODE_VERSION:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError("private OpenCode did not become healthy:\n" + self.tail())

    def tail(self):
        self.log.flush()
        return (self.root / "host.log").read_text()[-3000:].replace(self.password, "[redacted]")

    def call(self, method, path, body=None, timeout=60):
        return request(self.base, method, path, body, password=self.password, timeout=timeout)

    def open_session(self, title):
        status, session = self.call("POST", "/session", {"title": title})
        self.check(status == 200, "session %r created" % title)
        return session["id"]

    def prompt(self, session, text):
        status, result = self.call("POST", "/session/%s/message" % session, {
            "model": {"providerID": "probe", "modelID": "probe"}, "parts": [{"type": "text", "text": text}]})
        _, messages = self.call("GET", "/session/%s/message" % session)
        return status, result, json.dumps([result, messages])

    def refusal(self, reply, provider_start, timeout=REFUSAL_LOG_WAIT_SECONDS):
        return model_refusal_evidence(reply, lambda: Mock.requests[provider_start:], self.evidence / "host.log",
                                      refresh=self.retain_evidence, timeout=timeout)

    def retain_evidence(self):
        self.evidence.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.evidence.chmod(0o700)
        log = getattr(self, "log", None)
        if log is not None:
            log.flush()
        for name in ("host.log", "stub.jsonl"):
            source = self.root / name
            target = self.evidence / name
            if source.exists():
                target.write_text(source.read_text(errors="replace").replace(self.password or "\0", "[redacted]"))
            else:
                target.unlink(missing_ok=True)

    def enroll(self, session):
        if self.args.enroll_cmd:
            command = self.args.enroll_cmd.format(session=shlex.quote(session), project=shlex.quote(str(self.work)))
            subprocess.run(command, shell=True, check=True)
        else:
            write_private(self.data_dir / "user-bridge" / "enrolled.json", {"version": 1, "sessions": {
                session: {"project_root": str(self.work), "enrolled_at_ms": int(time.time() * 1000)}}})
        # The stub log marks the moment of enrolment; earlier entries predate it.
        with self.stub_log.open("a") as log:
            log.write(json.dumps({"probe": "enrolled", "session": session}) + "\n")

    def stub_entries(self, session, after_enrolment=False):
        entries, enrolled = [], False
        for line in self.stub_log.read_text().splitlines():
            entry = json.loads(line)
            if entry.get("probe") == "enrolled" and entry["session"] == session:
                enrolled = True
            elif entry.get("session") == session and (enrolled or not after_enrolment):
                entries.append(entry)
        return entries

    def provider_requests(self, text):
        return [r for r in Mock.requests if text in json.dumps(r["body"])]

    def module_requests(self, session):
        return [] if self.module is None else [r for r in self.module.requests if r["session"] == session]

    def historian_child(self, session):
        """Hand out one historian run and check the stub stood down for its hidden child."""
        before = len(self.provider_requests("HISTORIAN_PROBE_PROMPT"))
        self.module.historian_claim = {
            "run_id": "probe-run", "attempt": 1, "token": secrets.token_hex(8), "session_id": session,
            "prompt": {"system": "Probe historian system", "user": "HISTORIAN_PROBE_PROMPT"},
            "model_chain": ["probe/probe"], "await_budget_ms": 60_000, "historian_timeout_ms": 30_000}
        deadline = time.monotonic() + 60
        result = None
        while time.monotonic() < deadline and result is None:
            result = next((e for e in self.module.historian_events if e.get("kind") == "result"), None)
            time.sleep(0.1)
        self.check(result is not None, "the historian run reported its result to the module")
        self.check("output" in result.get("report", {}), "the historian run completed with output")
        opened = next(e for e in self.module.historian_events if e.get("kind") == "opened")
        child = opened["child_id"]
        self.check(len(self.provider_requests("HISTORIAN_PROBE_PROMPT")) == before + 1, "provider got one historian request")
        stub_child = self.stub_entries(child)
        self.check(any(e["hook"] == "experimental.chat.messages.transform" for e in stub_child),
                   "the stub's step hook was reached for the historian child")
        prompt_hooks = [e for e in stub_child if e["hook"] != "event"]
        self.check(prompt_hooks and all(e["marker"] and e["role"] == "historian-child" and not e["acted"] for e in prompt_hooks),
                   "the stub saw the historian-child marker and stood down on every prompt-time hook of the child (%d calls)" % len(prompt_hooks))
        # Only events emitted while OpenCode was still creating the child (before
        # the create call returned and the child was marked) may predate the mark.
        first = next(i for i, e in enumerate(stub_child) if e["marker"])
        self.check(all(e["hook"] == "event" for e in stub_child[:first]) and all(e["marker"] and not e["acted"] for e in stub_child[first:]),
                   "once marked, the child stayed marked for every stub call (%d unmarked creation events first)" % first)
        self.check(self.module_requests(child) == [], "the child was never admitted or relayed as a user session")
        print("stub calls for the historian child:", json.dumps([[e["hook"], e["marker"]] for e in stub_child]), flush=True)

    def run(self):
        self.setup()
        enrolled = self.open_session("Enrolled user-bridge session")
        other = self.open_session("Other user-bridge session")
        self.enroll(enrolled)

        status, _reply, text = self.prompt(enrolled, "ENROLLED_PROMPT_ONE")
        self.check(status == 200 and "PROBE_DONE" in text, "enrolled session completed its step")
        status, _reply, text = self.prompt(other, "OTHER_PROMPT_ONE")
        self.check(status == 200 and "PROBE_DONE" in text, "other session completed its step")

        self.check(len(self.provider_requests("ENROLLED_PROMPT_ONE")) == 1, "provider got one request for the enrolled session")
        self.check(len(self.provider_requests("OTHER_PROMPT_ONE")) == 1, "provider got one request for the other session")

        stub_enrolled = self.stub_entries(enrolled, after_enrolment=True)
        self.check(any(e["hook"] == "experimental.chat.messages.transform" for e in stub_enrolled),
                   "the stub's step hook was reached for the enrolled session")
        self.check(all(e["marker"] and not e["acted"] for e in stub_enrolled),
                   "the stub saw the marker and stood down on every enrolled-session hook after enrolment (%d calls)" % len(stub_enrolled))
        stub_other = self.stub_entries(other)
        self.check(any(e["hook"] == "experimental.chat.messages.transform" and e["acted"] for e in stub_other),
                   "the stub handled the other session's step")
        self.check(all(not e["marker"] for e in stub_other), "the other session was never marked")

        if self.module is not None:
            traffic = self.module_requests(enrolled)
            paths = [r["path"] for r in traffic]
            self.check(paths.count("/bridge/v2/user/admit") == 1, "the enrolled session was admitted once")
            admit = next(r for r in traffic if r["path"] == "/bridge/v2/user/admit")["body"]
            self.check(admit["opencode_version"] == OPENCODE_VERSION and Path(admit["project_root"]).resolve() == self.work.resolve(),
                       "admission named the session's directory and OpenCode %s" % OPENCODE_VERSION)
            self.check("/bridge/v2/mc/request" in paths, "the enrolled step went through the module relay")
            self.check(self.module_requests(other) == [], "no module request named the other session")
            self.check(all(r["session"] == enrolled for r in self.module.requests), "every module request belonged to the enrolled session")
            counts = {}
            for path in paths:
                counts[path] = counts.get(path, 0) + 1
            print("module requests for the enrolled session:", json.dumps(counts, sort_keys=True), flush=True)
            self.historian_child(enrolled)

        if self.module is not None or self.args.stop_module_cmd:
            if self.module is not None:
                self.module.shutdown()
                self.module.server_close()
                self.module = None
            else:
                subprocess.run(self.args.stop_module_cmd, shell=True, check=True)
            before = len(Mock.requests)
            status, reply, text = self.prompt(enrolled, "ENROLLED_PROMPT_TWO")
            evidence = self.refusal(reply, before)
            self.check(evidence,
                       "with the module gone, the enrolled session's step was refused")
            print("refusal seen:", json.dumps(evidence), flush=True)
            self.check(len(Mock.requests) == before, "the refused step sent nothing to the provider")
            self.check(not any(e["acted"] for e in self.stub_entries(enrolled, after_enrolment=True)),
                       "the stub still stood down for the refused session")
            status, _reply, text = self.prompt(other, "OTHER_PROMPT_TWO")
            self.check(status == 200 and "PROBE_DONE" in text.split("OTHER_PROMPT_TWO", 1)[-1], "the other session still ran")
            self.check(len(self.provider_requests("OTHER_PROMPT_TWO")) == 1, "provider got the other session's second request")
        print("user-bridge live probe passed", flush=True)

    def cleanup(self):
        try:
            if self.process is not None:
                self.guard.stop(self.process)
        finally:
            for server in (self.module, self.provider):
                if server is not None:
                    server.shutdown()
                    server.server_close()
            self.retain_evidence()
            print("evidence copied to", self.evidence, flush=True)
            self.guard.cleanup()
            shutil.rmtree(self.root, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--module-data-dir", help="a running real module's data dir (its user-bridge/endpoint.json is used)")
    parser.add_argument("--enroll-cmd", help="shell command enrolling a session with the real module; {session} and {project} are substituted")
    parser.add_argument("--stop-module-cmd", help="shell command stopping the real module, for the refusal check")
    parser.add_argument("--evidence", help="retain host/stub logs here (default: a private run directory under .cortexkit/internal-docs/research/user-bridge-live)")
    args = parser.parse_args()
    if bool(args.module_data_dir) != bool(args.enroll_cmd):
        parser.error("--module-data-dir and --enroll-cmd go together")
    probe = Probe(args)
    try:
        probe.run()
    except Exception:
        if probe.process is not None:
            print(probe.tail(), file=sys.stderr)
        raise
    finally:
        probe.cleanup()


if __name__ == "__main__":
    main()
