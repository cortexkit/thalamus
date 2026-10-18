#!/usr/bin/env python3
"""Test Magic Context memory delivery, cancellation and failures through a real harness module and OpenCode."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("opencode_probe", ROOT / "probes/opencode/probe.py")
assert spec is not None and spec.loader is not None
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
ProcessGroupManager = probe.ProcessGroupManager
# probe.py put process_guard on sys.path when it loaded; these helpers live there.
from process_guard import command_points_into_runtime, process_identity  # noqa: E402
from refusal_evidence import REFUSAL_LOG_WAIT_SECONDS, model_refusal_evidence  # noqa: E402
# The plugin names its MC adapter revision once, in mc-marker.mjs; the staged
# binary's --version must carry the same revision.
MC_REV = re.search(r'^export const MAGIC_CONTEXT_REV = "([0-9a-f]{40})";$', (ROOT / "opencode-plugin/thalamus/mc-marker.mjs").read_text(), re.M).group(1)
# The MC-supplied context-v102 fixture is reusable at f76234b8, whose bridge
# still requires migration 102. A different staged fixture
# must name its recorded digest in THALAMUS_MC_CONTEXT_FIXTURE_SHA256; the probe
# never computes the expected value itself.
FIXTURE_SHA = os.environ.get("THALAMUS_MC_CONTEXT_FIXTURE_SHA256", "fedd8cbe8ed1efc6eab01bfe18bd2b2eca7a7ea0558cddb6a37a3643f951b804")
# MC's bridge opens only a store at exactly its context migration head
# (LATEST_SUPPORTED_VERSION in storage-db.ts), and this plugin never lets it migrate.
CONTEXT_FENCE = 102
# storage-db.ts getPersistedSchemaVersion ignores fork migrations at or above this floor.
FORK_MIGRATION_FLOOR = 10_000


def required(name):
    path = Path(os.environ[name])
    assert path.is_absolute(), name + " must be absolute"
    return path.resolve(strict=True)


def check_inputs():
    # The Rust test launches a ckdev copy of ck-mc, and cortexkit-test-support strips
    # and re-signs that copy, so its bytes differ from the staged build. The staged
    # digest is therefore checked against the original file the test copied.
    binary = required("THALAMUS_MC_BIN_ORIGINAL" if "THALAMUS_MC_BIN_ORIGINAL" in os.environ else "THALAMUS_MC_BIN")
    fixture = required("THALAMUS_MC_CONTEXT_FIXTURE")
    # Use the expected digest recorded by the separate binary staging run.
    # Computing the expected value here would make any supplied binary pass.
    mc_sha = os.environ["THALAMUS_MC_SHA256"]
    assert re.fullmatch(r"[0-9a-f]{64}", mc_sha), "set the staged MC build's expected SHA256"
    assert hashlib.sha256(binary.read_bytes()).hexdigest() == mc_sha, "ck-mc checksum mismatch"
    assert re.fullmatch(r"[0-9a-f]{64}", FIXTURE_SHA), "THALAMUS_MC_CONTEXT_FIXTURE_SHA256 must be a SHA-256 digest"
    assert hashlib.sha256(fixture.read_bytes()).hexdigest() == FIXTURE_SHA, "fixture checksum mismatch"
    sums = (fixture.parent / "SHA256SUMS").read_text()
    assert mc_sha in sums and FIXTURE_SHA in sums, "staged SHA256SUMS mismatch"
    root = required("THALAMUS_SUBCONSCIOUS_ROOT")
    assert subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip() == "668dfbde461d30aa63580dd032c91cf3f1b75f5f"
    for name in ("THALAMUS_MC_HOST_RUNNER", "THALAMUS_OPENCODE_BIN", "THALAMUS_SUBC_BIN", "THALAMUS_HARNESS_BIN", "THALAMUS_SCOPE_FIXTURE_BIN"):
        required(name)
    print("MC binary and v" + str(CONTEXT_FENCE) + " fixture: 2 SHA256 checks passed; daemon pin verified", flush=True)


def until(check, label, seconds=40):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if check():
            return
        time.sleep(0.05)
    raise AssertionError("Timed out: " + label)


def listener():
    result = subprocess.run(["lsof", "-nP", "-iTCP:9999", "-sTCP:LISTEN"], capture_output=True, text=True, timeout=10)
    assert result.returncode in (0, 1), result.stderr
    return result.stdout.strip()


class RouteOpenError(RuntimeError):
    def __init__(self, code, message):
        super().__init__(f"route.open failed ({code}): {message}")
        self.code = code


class Flow:
    evidence: Path

    def __init__(self, root, guard):
        root = root.resolve(strict=True)
        self.guard = guard
        self.root = root
        self.processes, self.logs = [], []
        self.server = None
        self.host_runner = required("THALAMUS_MC_HOST_RUNNER")
        self.mc = required("THALAMUS_MC_BIN")
        # Run a private copy so the module's argv[0] identifies this run for safe signals.
        self.mc_runtime = root / "private-mc"
        shutil.copy2(self.mc, self.mc_runtime)
        self.opencode = required("THALAMUS_OPENCODE_BIN")
        self.bun = shutil.which("bun")
        assert self.bun, "Bun required for MC fixture/control-plane helpers"
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("OPENCODE_", "SUBC_", "MAGIC_CONTEXT_", "THALAMUS_")) and k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        for directory in ("project", "home", "config/cortexkit", "runtime", "data", "cache", "state", "mc", "mc-config", "plugin", "tmp"):
            (root / directory).mkdir(parents=True, exist_ok=True)
            (root / directory).chmod(0o700)
        self.env.update(HOME=str(root / "home"), XDG_CONFIG_HOME=str(root / "config"), XDG_RUNTIME_DIR=str(root / "runtime"), XDG_DATA_HOME=str(root / "data"), XDG_CACHE_HOME=str(root / "cache"), XDG_STATE_HOME=str(root / "state"), TMPDIR=str(root / "tmp"), CK_LOG="info", SUBC_PORT="0", NO_COLOR="1")
        assert subprocess.check_output([str(self.opencode), "--version"], env=self.env, text=True).strip() == "1.18.35"
        assert MC_REV[:8] in subprocess.check_output([str(self.mc), "--version"], env=self.env, text=True)
        self.project = root / "project"
        subprocess.run(["git", "init", "--quiet", str(self.project)], check=True)
        self.store = root / "mc"
        # Work only on this private copy: MC migrates any store it opens.
        shutil.copyfile(required("THALAMUS_MC_CONTEXT_FIXTURE"), self.store / "context.db")
        with sqlite3.connect(self.store / "context.db") as db:
            fence = db.execute("SELECT COALESCE(MAX(version), 0) FROM schema_migrations WHERE version < ?", (FORK_MIGRATION_FLOOR,)).fetchone()[0]
        assert fence == CONTEXT_FENCE, f"fixture context fence is {fence}, MC at the pin needs {CONTEXT_FENCE}"
        self.connection = root / "runtime/subc-connection.json"
        self.marker = "mcrelaymemory" + secrets.token_hex(10)
        seed = self.peer("seed", self.project, self.marker)
        now = int(time.time() * 1000)
        with sqlite3.connect(self.store / "context.db") as db:
            db.execute("INSERT INTO memories (project_path,category,content,normalized_hash,scope,status,first_seen_at,created_at,updated_at,last_seen_at) VALUES (?,?,?,?,?,?,?,?,?,?)", (seed["projectIdentity"], "ARCHITECTURE", self.marker, seed["normalizedHash"], "project", "active", now, now, now, now))
        self.mc_config = root / "mc-config/magic-context.jsonc"
        self.mc_config.write_text(json.dumps({"compaction": {"enabled": True}, "memory": {"enabled": True, "injection_budget_tokens": 4000}, "historian": {"disable": True, "host_runner": {"enabled": False}}, "dreamer": {"disable": True}}))
        probe.Mock.requests = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), probe.Mock)
        assert self.server.server_port != 9999
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.prepare_plugin()
        self.prepare_daemon()
        log = (root / "daemon.log").open("w+")
        self.logs.append(log)
        launcher = root / "private-subc"
        # The daemon has no runtime-path argument, so keep its run directory in argv[0].
        self.daemon = self.guard.start([str(launcher)], runtime_dir=root, executable=str(required("THALAMUS_SUBC_BIN")),
                                       cwd=self.project, env=self.env, stdout=log, stderr=log)
        self.processes.append(self.daemon)
        until(lambda: self.connection.exists() and (root / "scopes.json").exists(), "private daemon and authorized core scope")
        until(self.registered, "MC catalog registration")
        until(self.mc_process_ready, "private MC module process identity")
        self.guard.track_external(self.mc_pid, root)
        opened = self.management("harness.open", {"harness": "opencode", "project_root": str(self.project), "scope": {"owner": "reserved:prefrontal-core", "ref": "carrier", "epoch": 1}, "requires_magic_context": True})
        assert opened["result"]["ok"] is True, opened
        self.session = opened["result"]["session"]
        until(lambda: (root / "host.json").exists(), "real plugin initialization")
        host = json.loads((root / "host.json").read_text())
        self.base, self.password = host["base"], host["password"]
        assert ":9999" not in self.base

    def peer(self, action, *args, body=None, timeout: float = 75):
        assert self.bun is not None
        result = subprocess.run([self.bun, str(ROOT / "opencode-plugin/thalamus/test/mc-peer.mjs"), str(self.host_runner), str(self.connection), action, *map(str, args)], env=self.env, input=None if body is None else json.dumps(body), capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            try:
                error = json.loads(result.stdout).get("route_open_error")
            except (json.JSONDecodeError, AttributeError):
                error = None
            if isinstance(error, dict) and isinstance(error.get("code"), str):
                raise RouteOpenError(error["code"], error.get("message", ""))
        assert result.returncode == 0, result.stderr[-4000:]
        return json.loads(result.stdout)

    def management(self, method, params, *, deadline=None):
        deadline = time.monotonic() + 60 if deadline is None else deadline
        last_error = None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("harness management route did not become live before its startup deadline") from last_error
            try:
                return self.peer("management", self.project, body={"scopeFile": str(self.root / "scopes.json"), "request": {"method": method, "params": params}}, timeout=remaining)
            except RouteOpenError as error:
                # Catalog presence precedes liveness. Retry only a refused route.open,
                # never an RPC that could already have opened an OpenCode session.
                if error.code not in ("module_warming", "target_unavailable"):
                    raise
                last_error = error

    def mc_process_ready(self):
        try:
            pid = int((self.root / "mc.pid").read_text())
        except (OSError, ValueError):
            return False
        identity = process_identity(pid)
        if identity and command_points_into_runtime(identity, self.mc_runtime):
            self.mc_pid = pid
            return True
        return False

    def registered(self):
        assert self.daemon.poll() is None, "private daemon exited"
        try:
            return self.peer("catalog")["registered"] >= 1
        except AssertionError:
            return False

    def prepare_plugin(self):
        plugin = self.root / "plugin"
        (plugin / "index.mjs").write_text(f'''import realPlugin from {json.dumps((ROOT / "opencode-plugin/thalamus/index.mjs").as_uri())};
import {{appendFileSync, writeFileSync}} from "node:fs";
const viewLog = (entry) => appendFileSync({json.dumps(str(self.root / "views.jsonl"))}, JSON.stringify(entry)+"\\n", {{mode:0o600}});
export default async function(input) {{
  const port = process.argv[process.argv.indexOf("--port") + 1];
  writeFileSync({json.dumps(str(self.root / "host.json"))}, JSON.stringify({{base: String(input.serverUrl ?? `http://127.0.0.1:${{port}}`), password: process.env.OPENCODE_SERVER_PASSWORD}}), {{mode:0o600}});
  const hooks = await realPlugin(input);
  const transform = hooks["experimental.chat.messages.transform"];
  hooks["experimental.chat.messages.transform"] = async (input, output) => {{
    const original = output.messages;
    const session = original?.[0]?.info?.sessionID;
    try {{
      const result = await transform(input, output);
      viewLog({{stage:"bridge.messages.output", session, retained_array:output.messages === original, messages:output.messages}});
      return result;
    }} catch (error) {{
      viewLog({{stage:"bridge.messages.refused", session, retained_array:output.messages === original, messages:output.messages, code:error?.code}});
      throw error;
    }}
  }};
  return hooks;
}}
''')
        (plugin / "host-runner.mjs").write_text(f'''import {{createBridgeAdapter as realAdapter}} from {json.dumps(self.host_runner.as_uri())};
import {{appendFileSync, readFileSync}} from "node:fs";
import {{createHash}} from "node:crypto";
const log = (entry) => appendFileSync({json.dumps(str(self.root / "relay.jsonl"))}, JSON.stringify(entry)+"\\n", {{mode:0o600}});
const viewLog = (entry) => appendFileSync({json.dumps(str(self.root / "views.jsonl"))}, JSON.stringify(entry)+"\\n", {{mode:0o600}});
// Relay material summaries keep system digests and tool names. Full test views
// and provider bodies are retained separately for prefix-failure diagnosis.
const summary = (material) => material ? {{system_sha256: createHash("sha256").update(JSON.stringify(material.system)).digest("hex"), tools: material.tools.map((tool) => tool.name), unobserved_tools: material.unobserved_tools}} : null;
const originalFetch = globalThis.fetch;
globalThis.fetch = (url, opts) => {{
  if (String(url).endsWith("/mc/cancel")) log({{cancel: opts.headers["x-thalamus-request-id"]}});
  return originalFetch(url, opts);
}};
export async function createBridgeAdapter(options) {{
  if (!options.transport) throw Error("direct ck-mc connection attempted");
  const relay = options.transport;
    const adapter = await realAdapter({{...options, transport: {{async request(method, body, opts) {{
    const mode = readFileSync({json.dumps(str(self.root / "mode"))}, "utf8");
    const abort = new AbortController();
    let timer;
    if (mode === "deadline") opts = {{...opts, deadlineMs:Date.now()+150}};
    if (mode === "abort") {{
      opts = {{...opts, signal: AbortSignal.any([opts.signal, abort.signal].filter(Boolean))}};
      timer = setTimeout(() => abort.abort(), 80);
    }}
    log({{request: method, mode}});
    try {{ const reply = await relay.request(method, body, opts); log({{answer:method, mode}}); return reply; }}
    catch(error) {{ log({{error, mode}}); throw error; }}
    finally {{clearTimeout(timer);}}
  }}}}}});
  return {{...adapter,
    async run(input) {{
      viewLog({{stage:"mc.input", session:input.sessionId, messages:input.messages}});
      try {{
        const view = await adapter.run(input);
        viewLog({{stage:"mc.output", session:input.sessionId, receipt:view.receipt, messages:view.messages, input_after:input.messages}});
        log({{published:view.receipt, raw_ids:input.messages.map(m => m.info.id)}});
        return view;
      }} catch (error) {{
        viewLog({{stage:"mc.refused", session:input.sessionId, messages:input.messages, code:error?.code}});
        throw error;
      }}
    }},
    async recordHostFact(fact) {{
      const result = await adapter.recordHostFact(fact);
      const managed = fact.kind === "system_prompt" && result.accepted === true && Array.isArray(result.system) && result.system.every(text => typeof text === "string");
      log({{host_fact:fact.kind, accepted:result.accepted, usage:fact.usage ?? null, material:summary(fact.material), managed_system_sha256:managed ? createHash("sha256").update(result.system.join("\\n")).digest("hex") : null}});
      return result;
    }},
    completeRequest() {{ log({{completion:true}}); throw Error("OpenCode 1 cannot certify clean provider delivery"); }},
    async advanceNativeMarker(...args) {{
      const result = await adapter.advanceNativeMarker(...args);
      log({{native_marker:result, material:summary(args[2]?.material)}});
      return result;
    }},
  }};
}}
''')
        (self.root / "mode").write_text("normal")

    def prepare_daemon(self):
        root = self.root
        assert self.server is not None
        providers = {"model": "probe/probe", "enabled_providers": ["probe"], "permission": "allow", "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "options": {"baseURL": f"http://127.0.0.1:{self.server.server_port}/v1", "apiKey": "fake"}, "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}}}
        harness = {"executable": str(self.opencode), "plugin": str(root / "plugin/index.mjs"), "providers": providers, "magic_context": {"enabled": True, "host_runner": str(root / "plugin/host-runner.mjs"), "project_root": str(self.project), "connection_file": str(root / "forbidden-direct-connection.json"), "storage_dir": str(self.store), "config_path": str(self.mc_config)}, "mc_relay": {"enabled": True, "connection_file": str(self.connection)}}
        (root / "harness.json").write_text(json.dumps(harness))
        # The restart guard keeps a supervised MC outage real even if the daemon retries it.
        mc_command = f'if test -e "{root}/mc-disable"; then exit 0; fi; echo $$ > "{root}/mc.pid"; exec "$@"'
        modules = {"prefrontal-core": {"program": str(required("THALAMUS_SCOPE_FIXTURE_BIN")), "reserved": True, "args": [], "env": {"FIXTURE_EVIDENCE": str(root / "scopes.json")}}, "magic-context": {"program": "/bin/sh", "reserved": True, "args": ["-c", mc_command, "mc", str(self.mc_runtime)], "env": {"MAGIC_CONTEXT_CONFIG_PATH": str(self.mc_config), "MAGIC_CONTEXT_STORAGE_DIR": str(self.store)}}, "thalamus-harness": {"program": str(required("THALAMUS_HARNESS_BIN")), "reserved": True, "args": [], "env": {"THALAMUS_HARNESS_CONFIG": str(root / "harness.json")}}}
        (root / "config/cortexkit/subc.jsonc").write_text(json.dumps({"version": 1, "scope_authority_owners": ["prefrontal-core"], "storage": {"backend": "sqlite", "data_home": str(root / "data")}, "modules": modules}))

    def events(self):
        path = self.root / "relay.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def prompt(self, text, tools=None):
        before = len(probe.Mock.requests)
        self.provider_start = before
        view_start = len(self.view_events())
        body = {"model": {"providerID": "probe", "modelID": "probe"}, "parts": [{"type": "text", "text": text}]}
        if tools is not None:
            body["tools"] = tools
        status, result = None, None
        try:
            status, result = probe.request(self.base, "POST", "/session/" + self.session["native_id"] + "/message", body, password=self.password, timeout=45)
        finally:
            # Retain both sides before prove() can fail an assertion: MC's native
            # view, the completed bridge hook output, and the provider wire body.
            entry = {"prompt": text, "status": status, "response": result,
                     "views": self.view_events()[view_start:], "provider_requests": probe.Mock.requests[before:]}
            with (self.root / "requests.jsonl").open("a") as log:
                log.write(json.dumps(entry) + "\n")
        return status, result, probe.Mock.requests[before:]

    def view_events(self):
        path = self.root / "views.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def refusal(self, reply, sent, timeout=REFUSAL_LOG_WAIT_SECONDS):
        return model_refusal_evidence(reply, lambda: sent or probe.Mock.requests[self.provider_start:],
                                      self.evidence / "opencode.log",
                                      refresh=lambda: self.collect_evidence(self.evidence), timeout=timeout)

    def frozen(self):
        with sqlite3.connect(self.store / "context.db") as db:
            return dict(db.execute("SELECT message_id,hook_json FROM host_runner_entries WHERE session_id=? AND harness='opencode'", (self.session["native_id"],)).fetchall())

    def prove(self):
        _, result, first = self.prompt("MC_RELAY_BOOTSTRAP")
        assert len(first) == 1, "bootstrap refusal (no alternate route attempted): " + str(result)[:1000] + " relay=" + str(self.events()[-5:])
        system = [message["content"] for message in first[0]["body"]["messages"] if message.get("role") == "system"]
        digest = hashlib.sha256("\n".join(system).encode()).hexdigest()
        assert system and any(event.get("managed_system_sha256") == digest for event in self.events()), "turn 1 sent a system without MC-managed guidance"
        _, result, second = self.prompt("MC_RELAY_ORDINARY")
        assert len(second) == 1, result
        assert all(self.marker in json.dumps(request["body"]) for request in [first[0], second[0]]), "MC memory missing at fake provider"
        assert "§" in json.dumps(second[0]["body"], ensure_ascii=False), "MC's message-tag transform missing at fake provider"
        assert not (self.root / "forbidden-direct-connection.json").exists(), "direct MC connection unexpectedly configured"
        methods = [event["request"] for event in self.events() if "request" in event]
        assert "transform.declare" in methods and "transform.hook" in methods, methods
        print("MC memory and transform: reached fake provider through real module; direct connections=0", flush=True)
        until(lambda: {event.get("host_fact") for event in self.events() if event.get("accepted")} >= {"system_prompt", "provider_response"}, "MC accepted system and provider facts")
        assert not any(event.get("completion") for event in self.events()), "unproven OpenCode 1 completion receipt"
        for event in self.events():
            if event.get("host_fact") == "provider_response" and event.get("usage") is not None:
                usage = event["usage"]
                assert usage["input"] + usage["cacheRead"] + usage["cacheWrite"] > 0, "zero usage fact"
        assert all(event["published"]["delivery"] == "pending" for event in self.events() if "published" in event)
        print("MC host facts: system_prompt and provider_response accepted; completion receipts=0", flush=True)
        # Built-in tools carry only OpenCode's internal schema objects, so the
        # plugin can name them only in unobserved_tools. The pinned MC bounds
        # those from provider usage (MC_CONSUMES_UNOBSERVED_TOOLS in
        # mc-marker.mjs), so the usage fact of a built-in-carrying request carries
        # material naming every tool the provider received, none missing and
        # none extra. A request whose material could not be known (for example a
        # first step overlapped by OpenCode's title request) carries none, so at
        # least one of the two steps must carry it. No compaction is applied in
        # this flow, so the plugin's marker helper never reaches MC.
        sent_names = [sorted(tool["function"]["name"] for tool in request["body"].get("tools") or []) for request in (first[0], second[0])]
        assert all(sent_names), "a built-in-carrying request reached the provider without tools"
        carried = [event["material"] for event in self.events() if event.get("host_fact") == "provider_response" and event.get("material")]
        assert carried, "no usage fact carried material for a request carrying built-in tools"
        for material in carried:
            assert material["unobserved_tools"], ("built-in tools were not named as unobserved", material)
            assert material["unobserved_tools"] == sorted(set(material["unobserved_tools"])), material
            assert sorted(material["tools"] + material["unobserved_tools"]) in sent_names, ("material tool names differ from the provider request", material, sent_names)
        assert not any(event.get("native_marker") for event in self.events()), "marker attempt reached MC without an applied compaction"
        print("MC native marker: no attempt without an applied compaction; " + str(len(carried)) + " built-in-carrying usage facts named every sent tool; fold advancement NOT exercised", flush=True)
        frozen = self.frozen()
        assert frozen and any(json.loads(value).get("outcomes") for value in frozen.values()), "no durable MC hook outcomes"
        prefix = second[0]["body"]["messages"]
        _, _, third = self.prompt("MC_RELAY_FROZEN")
        assert len(third) == 1 and third[0]["body"]["messages"][:len(prefix)] == prefix
        assert all(self.frozen().get(key) == value for key, value in frozen.items())
        for mode, code in [("deadline", "deadline"), ("abort", "aborted")]:
            before = len(self.events())
            self.guard.signal_external(self.mc_pid, signal.SIGSTOP)
            try:
                (self.root / "mode").write_text(mode)
                _, result, sent = self.prompt("MC_RELAY_" + mode.upper())
                assert not sent, "failed relay call reached provider"
                assert self.refusal(result, sent), result
                events = self.events()[before:]
                assert any(event.get("error", {}).get("source") == "relay" and event["error"]["code"] == code for event in events), events
                if mode == "abort":
                    until(lambda: any("cancel" in event for event in self.events()[before:]), "abort cancel endpoint")
                assert not any("answer" in event and event.get("mode") == mode for event in events), "late result applied"
            finally:
                self.guard.signal_external(self.mc_pid, signal.SIGCONT)
                (self.root / "mode").write_text("normal")
            recovery_start = len(self.events())
            _, result, recovered = self.prompt("MC_RELAY_RECOVER_" + mode.upper())
            # MC's retryable refusal and the plugin's system-prompt fence must
            # never recover a timed-out turn by sending unmanaged raw history.
            if recovered:
                assert len(recovered) == 1, result
                # OpenCode may join the tail segments with one newline; joining all segments the same way preserves their bytes.
                system = [message["content"] for message in recovered[0]["body"]["messages"] if message.get("role") == "system"]
                digest = hashlib.sha256("\n".join(system).encode()).hexdigest()
                assert any(event.get("managed_system_sha256") == digest for event in self.events()[recovery_start:]), "recovery sent a system without MC-managed guidance: " + mode
                assert recovered[0]["body"]["messages"][:len(prefix)] == prefix, "late/cancelled reply changed frozen provider prefix"
            else:
                assert self.refusal(result, recovered), result
            print("MC recovery " + mode + ": " + ("managed" if recovered else "refused") + "; unmanaged sends=0", flush=True)
            assert all(self.frozen().get(key) == value for key, value in frozen.items()), "late/cancelled reply changed durable outcomes"
            print("MC relay " + mode + ": named " + code + "; failed provider sends=0; late results not applied", flush=True)
        self.prove_material()
        (self.root / "mc-disable").touch()
        self.guard.signal_external(self.mc_pid, signal.SIGKILL)
        before = len(self.events())
        _, result, sent = self.prompt("MC_RELAY_STOPPED")
        assert self.refusal(result, sent), result
        assert any(event.get("error", {}).get("code") == "relay_unavailable" for event in self.events()[before:]), self.events()[before:]
        print("MC stopped: relay_unavailable; provider sends=0; no direct fallback", flush=True)

    def prove_material(self):
        # Disable every registry tool for one request, so the request carries no
        # tools and its material is observable. The usage fact for that request
        # must carry material whose system strings are exactly the system
        # messages the fake provider received, and an empty tool list. This flow
        # has no applied compaction, so the plugin's marker helper stops at the
        # receipt check before calling MC: it is not a crossing-fold proof.
        status, ids = probe.request(self.base, "GET", "/experimental/tool/ids", password=self.password)
        assert status == 200 and isinstance(ids, list) and ids and all(isinstance(name, str) for name in ids), ids
        before = len(self.events())
        _, result, sent = self.prompt("MC_RELAY_MATERIAL", tools={name: False for name in ids})
        assert len(sent) == 1, result
        body = sent[0]["body"]
        assert not body.get("tools"), "a disabled tool reached the fake provider"
        system = [message["content"] for message in body["messages"] if message.get("role") == "system"]
        assert system and all(isinstance(text, str) for text in system), system
        # Same bytes as JSON.stringify in the adapter wrapper's digest.
        expected = {"system_sha256": hashlib.sha256(json.dumps(system, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest(), "tools": [], "unobserved_tools": []}
        until(lambda: any(event.get("host_fact") == "provider_response" and event.get("material") for event in self.events()[before:]), "usage fact with material")
        fact = next(event for event in self.events()[before:] if event.get("host_fact") == "provider_response" and event.get("material"))
        assert fact["material"] == expected, (fact, expected)
        print("MC request material: usage fact carried the provider's exact system strings, tools=[] and unobserved_tools=[]; fold advancement NOT exercised", flush=True)

    def close(self):
        if getattr(self, "closed", False):
            return
        self.closed = True
        for process in reversed(self.processes):
            self.guard.stop(process)
        if self.server:
            self.server.shutdown()
            self.server.server_close()
        for log in self.logs:
            log.close()
        self.guard.cleanup()

    def collect_evidence(self, destination):
        destination.mkdir(parents=True, exist_ok=True)
        destination.chmod(0o700)
        runtime_root = self.root.resolve()
        secrets_to_redact = set()

        def credentials(value, private=False):
            if isinstance(value, dict):
                for key, child in value.items():
                    credentials(child, private or any(word in key.lower() for word in ("nonce", "token", "secret", "password", "auth", "key")))
            elif isinstance(value, list):
                for child in value:
                    credentials(child, private)
            elif private and isinstance(value, str) and value:
                secrets_to_redact.add(value)

        for name in ("host.json", "scopes.json", "runtime/subc-connection.json", "data/cortexkit/run/subc-connection.json"):
            try:
                credentials(json.loads((self.root / name).read_text()))
            except (OSError, ValueError):
                pass

        def redact(text):
            for secret in sorted(secrets_to_redact, key=len, reverse=True):
                text = text.replace(secret, "[redacted]")
            return re.sub(r"Bearer [A-Za-z0-9._~+/=-]+", "Bearer [redacted]", text)

        # The daemon logger and supervised child streams do not normally go to daemon stdout.
        patterns = {
            "daemon": ("data/cortexkit/run/logs/subc.*.log", "runtime/logs/subc.*.log"),
            "module": ("data/cortexkit/run/logs/thalamus-harness.stderr.log*", "runtime/logs/thalamus-harness.stderr.log*"),
            "mc": ("data/cortexkit/magic-context/logs/magic-context.*.log*", "data/cortexkit/run/logs/magic-context.stderr.log*", "runtime/logs/magic-context.stderr.log*", "tmp/opencode/magic-context/*.log*"),
            "opencode": ("**/server.log", "**/data/opencode/log/*", "**/state/opencode/log/*"),
        }
        manifest = {"logs": [], "missing": [], "unreadable": [], "absent_patterns": []}
        for component, globs in patterns.items():
            chunks = []
            paths = sorted({path for pattern in globs for path in self.root.glob(pattern)})
            manifest["absent_patterns"].extend(pattern for pattern in globs if not any(self.root.glob(pattern)))
            for path in paths:
                if not path.is_file() or not path.resolve().is_relative_to(runtime_root):
                    continue
                relative = path.relative_to(self.root)
                try:
                    text = redact(path.read_text(errors="replace"))
                except OSError:
                    manifest["unreadable"].append(str(relative))
                    continue
                copy = destination / "logs" / relative
                copy.parent.mkdir(parents=True, exist_ok=True)
                copy.write_text(text)
                chunks.append(f"=== {relative} ===\n{text}\n")
                manifest["logs"].append({"component": component, "source": str(relative), "copy": str(copy.relative_to(destination)), "exists": True, "size_bytes": path.stat().st_size})
            (destination / (component + ".log")).write_text("".join(chunks))
            if not chunks:
                manifest["missing"].append(component)
        stdio = self.root / "daemon.log"
        if stdio.exists():
            (destination / "daemon-stdio.log").write_text(redact(stdio.read_text(errors="replace")))
        relay = self.root / "relay.jsonl"
        if relay.exists():
            entries = []
            for line in relay.read_text().splitlines():
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                safe = {key: event[key] for key in ("request", "answer", "mode", "cancel", "host_fact", "accepted", "usage", "published", "raw_ids", "completion", "native_marker", "material", "managed_system_sha256") if key in event}
                if isinstance(event.get("error"), dict):
                    safe["error"] = {key: event["error"][key] for key in ("source", "code") if key in event["error"]}
                entries.append(redact(json.dumps(safe)))
            (destination / "relay.jsonl").write_text("\n".join(entries) + "\n")
        for name in ("views.jsonl", "requests.jsonl"):
            path = self.root / name
            if path.exists():
                (destination / name).write_text(redact(path.read_text()))
        (destination / "provider.json").write_text(redact(json.dumps(probe.Mock.requests, indent=2)))
        (destination / "log-manifest.json").write_text(json.dumps(manifest, indent=2))
        return manifest


def main():
    manager = ProcessGroupManager("opencode1-magic-context-live")
    print("Python", sys.version.split()[0], flush=True)
    check_inputs()
    if "--check-inputs" in sys.argv:
        return
    before = listener()
    # Keep failure evidence out of build directories and never copy test credentials into it.
    evidence = Path(os.environ.get("THALAMUS_MC_RELAY_EVIDENCE", str(ROOT / ".cortexkit/internal-docs/research/mc-relay-live")))
    evidence.mkdir(parents=True, exist_ok=True)
    flow = Flow.__new__(Flow)
    try:
        with tempfile.TemporaryDirectory(prefix="thalamus-mc-relay-", dir=manager.private_dir) as temporary:
            os.chmod(temporary, 0o700)
            try:
                flow.__init__(Path(temporary), manager)
                flow.evidence = evidence
                flow.prove()
            except Exception:
                print("Failure evidence will be retained in " + str(evidence), file=sys.stderr)
                raise
            finally:
                try:
                    if hasattr(flow, "processes"):
                        flow.close()
                finally:
                    if hasattr(flow, "root"):
                        manifest = flow.collect_evidence(evidence)
                        print("Retained log components: " + str(sorted({entry["component"] for entry in manifest["logs"]})) + "; missing: " + str(manifest["missing"]), flush=True)
                        for entry in manifest["logs"]:
                            print(f'Log {entry["source"]}: exists=true size={entry["size_bytes"]} bytes', flush=True)
                        for pattern in manifest["absent_patterns"]:
                            print(f"Log {pattern}: exists=false size=0 bytes", flush=True)
    finally:
        try:
            manager.cleanup()
        finally:
            assert listener() == before, "operator OpenCode listener on port 9999 changed"
    print("OpenCode 1.18.35 port 9999: unchanged before/after", flush=True)
    print("1 real module/MC/OpenCode relay end-to-end flow passed", flush=True)


if __name__ == "__main__":
    main()
