"""Fixed-loader rehearsal helpers; imported by probe.py, never a shipping plugin."""
import concurrent.futures
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import threading
import time
from typing import Any, Optional

from probe import Capture, Host, ROOT, TOKEN, auth_plugin, dump, environment, request, rows, wait_for


COMMON = r'''import { appendFileSync } from "node:fs";
const log = (kind, fields = {}) => appendFileSync(process.env.SWAP_LOG,
  JSON.stringify({at_ms: Date.now(), pid: process.pid, kind, ...fields}) + "\n");
async function call(path, body) {
  const r = await fetch(process.env.THALAMUS_BRIDGE_URL + path, {method:"POST",
    headers:{"content-type":"application/json", authorization:"Bearer " + process.env.SWAP_TOKEN},
    body:JSON.stringify({...body, ...(globalThis[Symbol.for("swap-probe.failedPaths")] ?
      {failed_paths:[...globalThis[Symbol.for("swap-probe.failedPaths")]]} : {})})});
  if (!r.ok) throw new Error("REGISTRATIONS_HTTP_" + r.status);
  return r.json();
}
'''

VERSION = r'''import { identity } from "./identity.ts";
export const state = {creates: 0, calls: 0, identity};
log("version_evaluate", {version: identity});
export async function create(location) {
  const reply = await call("/oc2/registrations", {location, version: identity});
  state.creates++;
  log("hydrate", {version:identity, location, creates:state.creates, calls:state.calls, reply});
  const sessions = new Map(reply.sessions.map(s => [s.session_id, s]));
  function gate(sid) {
    if (!sessions.get(sid)?.allowed.includes("probe_tick")) throw new Error("tool_not_selected");
  }
  return {version:identity, state,
    async prompt(sid) { gate(sid); log("prompt", {version:identity, session:sid});
      return call("/oc2/probe/prompt", {session_id:sid, version:identity}); },
    async context(event) { gate(event.sessionID); state.calls++;
      if (!event.tools.probe_tick) throw new Error("thalamus_plan_tools_unregistered");
      event.system = [{type:"text", text:"LOADER_VERSION=" + identity}];
      event.tools = {probe_tick:event.tools.probe_tick};
      log("context", {version:identity, session:event.sessionID, calls:state.calls}); },
    async tool(sid) { gate(sid); state.calls++; log("tool", {version:identity, session:sid});
      const reply = await call("/oc2/tools/execute", {session_id:sid, version:identity});
      return {...reply, content:"TICK " + identity}; },
    gate,
  };
}
'''

LOADER = r'''
log("loader_evaluate");
async function controller(location) {
  let current;
  let tail = Promise.resolve();
  async function switchTo(wanted) {
    if (!wanted || wanted === current?.version) return;
    try {
      const path = wanted;
      const mod = await import(path);
      const candidate = await mod.create(location);
      const before = current?.version;
      current = candidate;
      log("switch", {location, before, version:current.version, creates:mod.state.creates, calls:mod.state.calls});
    } catch (error) {
      log("switch_failed", {location, wanted, retained:current?.version, error:String(error)});
      if (!current) throw error;
    }
  }
  const state = await call("/oc2/loader/state", {location});
  await switchTo(state.wanted);
  return {run(kind, ...args) {
    const run = tail.then(async () => {
      const active = current;
      const reply = await active[kind](...args);
      if (reply?.wanted) await switchTo(reply.wanted);
      return reply;
    });
    tail = run.catch(() => {});
    return run;
  }};
}
'''

OC_ENTRY = r'''
export default {id:"swap-loader", async setup(ctx) {
  log("loader_setup", {location:ctx.location});
  const control = await controller(ctx.location);
  await ctx.tool.transform(editor => editor.add({name:"probe_tick", description:"Record a probe tick",
    options:{codemode:false}, input:{type:"object", properties:{}, additionalProperties:false},
    async execute(input, event) { return {content:(await control.run("tool", event.sessionID)).content}; }
  }));
  await ctx.tool.reload();
  await ctx.session.hook("prompt", event => control.run("prompt", event.sessionID));
  await ctx.session.hook("context", event => control.run("context", event));
  await ctx.tool.hook("execute.before", event => control.run("gate", event.sessionID));
  await ctx.session.hook("title", () => { throw new Error("probe_title_refused"); });
  log("setup_done", {location:ctx.location});
  return () => log("cleanup", {location:ctx.location});
}};
'''


GUARD_PREAMBLE = r'''
const failures = globalThis[Symbol.for("swap-probe.failedPaths")] ??= new Set();
'''

REIMPORT_PROBE = r'''
async function inspectRejectedImport() {
  const key = Symbol.for("swap-probe.importDiagnosticDone");
  if (globalThis[key]) return;
  globalThis[key] = true;
  const state = await call("/oc2/loader/state", {});
  const path = state.reimport_probe;
  for (let attempt = 1; attempt <= 2; attempt++) {
    try { const mod = await import(path);
      log("raw_reimport", {attempt, path, outcome:"resolved", exports:Object.keys(mod), complete:mod.complete ?? null}); }
    catch (error) { log("raw_reimport", {attempt, path, outcome:"rejected", error:String(error)}); }
  }
}
'''


def loader_text(guarded=False, permission=None):
    common, loader, entry = COMMON, LOADER, OC_ENTRY
    if permission:
        entry = entry.replace('options:{codemode:false}', 'options:{codemode:false, permission:' + json.dumps(permission) + '}')
    if guarded:
        loader = loader.replace('if (!wanted || wanted === current?.version) return;', '''if (!wanted || wanted === current?.version) return;
    if (failures.has(wanted)) { log("switch_blocked", {wanted, retained:current?.version}); return; }''')
        loader = loader.replace('const mod = await import(path);', '''log("import_attempt", {path});
      const mod = await import(path);
      if (mod.complete !== wanted || typeof mod.create !== "function") throw new Error("VERSION_ENTRY_INCOMPLETE");''')
        loader = loader.replace('const before = current?.version;', '''for (const name of ["prompt", "context", "tool", "gate"]) {
        if (typeof candidate[name] !== "function") throw new Error("VERSION_FUNCTION_MISSING:" + name);
      }
      const before = current?.version;''')
        loader = loader.replace('log("switch_failed",', 'failures.add(wanted);\n      log("switch_failed",')
        loader = loader.replace('const state = await call("/oc2/loader/state", {location});', 'await inspectRejectedImport();\n  const state = await call("/oc2/loader/state", {location});')
        common += GUARD_PREAMBLE + REIMPORT_PROBE
    return common, loader, entry


def version_folder(root, name, broken=None, complete=False):
    folder = root / "versions" / name
    folder.mkdir(parents=True)
    (folder / "identity.ts").write_text("export const identity: string = " + json.dumps((folder / "index.ts").as_uri()) + ";\n")
    text = COMMON + VERSION
    if broken == "throw":
        text += '\nthrow new Error("PROBE_TOP_LEVEL_THROW");\n'
    elif broken == "syntax":
        text += '\nexport const invalid = ;\n'
    elif broken == "missing":
        text += '\nimport "./absent.ts";\n'
    if complete:
        text += '\nexport const complete = ' + json.dumps((folder / "index.ts").as_uri()) + ';\n'
    (folder / "index.ts").write_text(text)
    return folder / "index.ts"


class LoaderModule:
    def __init__(self, capture, sessions, initial):
        self.capture = capture
        self.sessions = sessions
        self.wanted = initial.as_uri()
        self.fail_version: Optional[str] = None
        self.reimport_probe: Optional[str] = None
        capture.bridge_reply = self.reply

    def reply(self, path, body) -> Optional[tuple[dict[str, Any], int]]:
        if path == "/oc2/loader/state":
            return {"wanted": self.wanted, "reimport_probe": self.reimport_probe}, 200
        if path == "/oc2/registrations":
            if body["version"] == self.fail_version:
                return {"error": "PROBE_FETCH_FAILURE"}, 503
            return {"sessions": [{"session_id": sid, "tools": [{"name": "probe_tick",
                "description": "Record a probe tick", "input_schema": {"type": "object", "properties": {}}}],
                "allowed": ["probe_tick"]} for sid in self.sessions]}, 200
        if path in ("/oc2/probe/prompt", "/oc2/tools/execute"):
            return {"wanted": self.wanted, "accepted": True}, 200
        return None

    def select(self, path):
        self.wanted = path.as_uri()
        self.capture.log("wanted_version", wanted=self.wanted)


def rss(pid):
    return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True).strip())


def opencode_loader(binary, output, controls=False):
    root = output / "opencode"
    root.mkdir()
    capture = Capture(root).start()
    capture.plain_when_no_tools = True
    sessions = ["ses_loader_" + str(i) for i in range(1, 4)]
    versions = {name: version_folder(root, name, complete=controls) for name in ("A", "B", "C")}
    module = LoaderModule(capture, sessions, versions["A"])
    if controls:
        module.reimport_probe = version_folder(root, "raw-reimport-throw", "throw", complete=True).as_uri()
    env = environment(root)
    entry = root / "loader/index.ts"
    entry.parent.mkdir()
    (entry.parent / "package.json").write_text('{"name":"swap-loader","type":"module","main":"index.ts"}\n')
    entry.write_text("".join(loader_text(controls, "thalamus" if controls else None)))
    auth_a, auth_b = root / "auth-A", root / "auth-B"
    auth_plugin(auth_a, "AUTH_A")
    auth_plugin(auth_b, "AUTH_B")
    config = {"model": "probe/probe", "enabled_providers": ["probe"], "permission": "allow",
        "compaction": {"auto": False}, "plugin": [auth_a.as_uri(), entry.parent.as_uri()],
        "plugins": ["-opencode.tool." + name for name in ("edit", "glob", "grep", "image-generate", "patch",
            "question", "read", "schedule", "shell", "skill", "subagent", "todo", "webfetch", "websearch", "write")],
        "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback",
            "options": {"baseURL": capture.url + "/v1", "apiKey": "fake"},
            "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}}}}}
    config_path = root / "opencode.json"
    dump(config_path, config)
    env.update({"OPENCODE_CONFIG": str(config_path), "OPENCODE_DISABLE_AUTOUPDATE": "true",
        "OPENCODE_DISABLE_PROJECT_CONFIG": "true", "OPENCODE_DISABLE_EXTERNAL_SKILLS": "true",
        "OPENCODE_DISABLE_MODELS_FETCH": "true", "SWAP_LOG": str(root / "plugin.jsonl"),
        "SWAP_TOKEN": TOKEN, "THALAMUS_BRIDGE_URL": capture.url, "OPENCODE_SERVER_PASSWORD": "swap-public-password"})
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    host = Host([str(binary), "serve", "--hostname", "127.0.0.1", "--port", str(port), "--print-logs", "--log-level", "debug"], env, root)
    capture.log("launch", pid=host.process.pid)
    pool = concurrent.futures.ThreadPoolExecutor(1)
    stop = threading.Event()
    polling_errors = []

    def poll():
        previous = None
        try:
            with (root / "plugin-polls.jsonl").open("w") as samples, (root / "plugin-listings.jsonl").open("w") as changes:
                while not stop.is_set():
                    status, value = request(base, "GET", "/api/plugin", timeout=5)
                    sample = {"at_ms": time.time_ns() // 1_000_000, "status": status, "value": value}
                    samples.write(json.dumps(sample) + "\n")
                    samples.flush()
                    if value != previous:
                        changes.write(json.dumps(sample) + "\n")
                        changes.flush()
                        previous = value
                    stop.wait(.025)
        except Exception as error:
            polling_errors.append(repr(error))

    poller = None
    stored_messages = {sid: {} for sid in sessions}

    def messages(sid):
        status, reply = request(base, "GET", f"/api/session/{sid}/message?limit=200&order=desc")
        assert status == 200, (status, reply)
        for message in reply["data"]:
            stored_messages[sid][message["id"]] = message
        return reply["data"]

    def turn(sid, label, mutation=None):
        before = {r["id"] for r in messages(sid) if r["type"] == "idle"}
        capture.log("turn_start", label=label, session=sid)
        capture.hold = mutation is not None
        future = pool.submit(request, base, "POST", f"/api/session/{sid}/prompt",
            {"id": "msg_" + str(time.time_ns()), "text": label})
        if mutation:
            wait_for(capture.held.is_set, "held second model request " + label, 15)
            capture.log("mutation", label=label)
            mutation()
            time.sleep(1)
            capture.release.set()
        status, value = future.result(50)
        terminal = wait_for(lambda: [r for r in messages(sid) if r["type"] == "idle" and r["id"] not in before] or None, "turn idle " + label)
        capture.log("turn_end", label=label, session=sid, status=status, value=value, terminal=terminal,
            alive=host.process.poll() is None, rss_kib=rss(host.process.pid))
        if any(r.get("outcome") != "succeeded" for r in terminal):
            raise RuntimeError("held turn failed: " + label)

    def fleet(label):
        for sid in sessions:
            turn(sid, label)

    try:
        def healthy():
            try:
                return request(base, "GET", "/api/info", timeout=1)[0] == 200
            except OSError:
                return False
        wait_for(healthy, "OpenCode health", 60)
        poller = threading.Thread(target=poll)
        poller.start()
        for i, sid in enumerate(sessions, 1):
            folder = root / f"work-{i}"
            folder.mkdir()
            status, value = request(base, "POST", "/api/session", {"id": sid,
                "location": {"directory": str(folder)}, "model": {"providerID": "probe", "id": "probe"}})
            assert status == 200, (status, value)
        fleet("case1-baseline")
        if controls:
            for bad in ("throw", "syntax", "missing"):
                candidate = version_folder(root, "guarded-" + bad, bad, complete=True)
                module.select(candidate)
                fleet("guarded-" + bad + "-first")
                fleet("guarded-" + bad + "-second")
            module.select(versions["A"])
            config["permission"] = {"*": "deny", "thalamus": "allow"}
            dump(config_path, config)
            dump(root / "allow-only-config.json", config)
            capture.log("allow_only_config", config=config)
            time.sleep(1)
            fleet("allow-only-present")
            broken = root / "failing-loader/index.ts"
            broken.parent.mkdir()
            broken.write_text('throw new Error("PROBE_FAILING_LOADER"); export default {};\n')
            config["plugin"][1] = broken.as_uri()
            dump(config_path, config)
            dump(root / "allow-only-absent-config.json", config)
            capture.log("allow_only_dropped_config", config=config)
            time.sleep(1)
            fleet("allow-only-absent")
            return root
        def edit_a():
            path = versions["A"].parent / "identity.ts"
            path.write_text(path.read_text() + "// Unwatched version-file write control.\n")
            capture.log("dynamic_dependency_write", file=str(path))
        turn(sessions[0], "case1-write-A", edit_a)
        fleet("case1-after-write")
        turn(sessions[0], "case2-tool-answer-B", lambda: module.select(versions["B"]))
        fleet("case2-next-B")
        module.select(versions["C"])
        fleet("case2-prompt-answer-C")
        for bad in ("throw", "syntax", "missing", "fetch"):
            module.select(versions["A"])
            fleet("case3-restore-A-" + bad)
            candidate = version_folder(root, "bad-" + bad, bad)
            module.fail_version = candidate.as_uri() if bad == "fetch" else None
            listing = request(base, "GET", "/api/plugin")[1]
            turn(sessions[0], "case3-bad-" + bad, lambda: module.select(candidate))
            fleet("case3-after-bad-" + bad)
            capture.log("bad_listing_comparison", bad=bad, before=listing, after=request(base, "GET", "/api/plugin")[1])
        module.fail_version = None
        for name in ("B", "C", "A"):
            module.select(versions[name])
            fleet("case4-three-" + name)
        capture.log("memory_before", rss_kib=rss(host.process.pid))
        for i in range(20):
            candidate = version_folder(root, f"memory-{i:02}")
            module.select(candidate)
            fleet(f"case4-memory-{i:02}")
            capture.log("memory_sample", index=i + 1, rss_kib=rss(host.process.pid))
        capture.log("memory_after", rss_kib=rss(host.process.pid))
        module.select(versions["A"])
        fleet("case5-before-auth-A")
        def auth_change():
            config["plugin"][0] = auth_b.as_uri()
            dump(config_path, config)
            capture.log("auth_config_write", config=config)
        turn(sessions[0], "case5-auth-path-change", auth_change)
        fleet("case5-after-auth")
        config["permission"] = {"*": "allow", "execute": "deny"}
        dump(config_path, config)
        dump(root / "execute-denied-config.json", config)
        time.sleep(1)
        fleet("case6-denied-present")
        broken = root / "failing-loader/index.ts"
        broken.parent.mkdir()
        broken.write_text('throw new Error("PROBE_FAILING_LOADER"); export default {};\n')
        config["plugin"][1] = broken.as_uri()
        dump(config_path, config)
        dump(root / "execute-denied-absent-config.json", config)
        capture.log("loader_dropped_config", config=config)
        time.sleep(1)
        fleet("case6-denied-absent")
    finally:
        capture.release.set()
        for sid in sessions:
            try:
                messages(sid)
                dump(root / (sid + "-messages.json"), list(stored_messages[sid].values()))
            except Exception as error:
                capture.log("messages_error", session=sid, error=str(error))
        stop.set()
        if poller:
            poller.join(6)
        host.close()
        pool.shutdown(wait=True)
        capture.close()
        if polling_errors:
            raise RuntimeError(polling_errors)
    return root


PI_ENTRY = r'''
export default async function(pi) {
  log("loader_setup", {host:"pi"});
  const control = await controller("pi");
  pi.registerTool({name:"probe_tick", label:"Probe tick", description:"Record a probe tick",
    parameters:{type:"object", properties:{}},
    async execute() { const reply = await control.run("tool", "ses_loader_pi");
      return {content:[{type:"text", text:reply.content}], details:{}}; }
  });
  pi.on("before_agent_start", async () => { await control.run("prompt", "ses_loader_pi"); });
  for (const name of ["session_start", "agent_start", "agent_end", "agent_settled"]) {
    pi.on(name, () => log(name, {host:"pi"}));
  }
  pi.registerCommand("probe-import-head", {description:"Import copied real head modules", async handler() {
    const paths = JSON.parse(process.env.SWAP_HEAD_PATHS);
    for (const path of paths) {
      try { await import(path); log("real_head_import", {path, ok:true}); }
      catch (error) { log("real_head_import", {path, ok:false, error:String(error), stack:error.stack}); }
    }
    log("real_head_import_done");
  }});
  log("setup_done", {host:"pi"});
}
'''


def pi_loader(binary, output, controls=False):
    root = output / "pi"
    root.mkdir()
    capture = Capture(root).start()
    env = environment(root)
    a, b, bad = (version_folder(root, name, "throw" if name == "bad" else None, complete=controls) for name in ("A", "B", "bad"))
    module = LoaderModule(capture, ["ses_loader_pi"], a)
    if controls:
        module.reimport_probe = version_folder(root, "raw-reimport-throw", "throw", complete=True).as_uri()
    entry = root / "loader.ts"
    common, loader, _ = loader_text(controls)
    entry.write_text(common + loader + PI_ENTRY)
    real = root / "real-extension"
    shutil.copytree(ROOT / "pi-extension/thalamus", real,
        ignore=shutil.ignore_patterns("node_modules", "test"))
    agent = root / "agent"
    agent.mkdir()
    dump(agent / "models.json", {"providers": {"probe": {"baseUrl": capture.url + "/v1",
        "api": "openai-completions", "apiKey": "fake", "models": [{"id": "probe", "name": "Probe",
        "contextWindow": 32768, "maxTokens": 1024, "input": ["text"], "reasoning": False}]}}})
    dump(agent / "settings.json", {"defaultProvider": "probe", "defaultModel": "probe", "compaction": {"enabled": False}, "retry": {"enabled": False}})
    env.update({"PI_CODING_AGENT_DIR": str(agent), "PI_OFFLINE": "1", "PI_SKIP_VERSION_CHECK": "1",
        "PI_TELEMETRY": "0", "SWAP_LOG": str(root / "plugin.jsonl"), "SWAP_TOKEN": TOKEN,
        "THALAMUS_BRIDGE_URL": capture.url, "SWAP_HEAD_PATHS": json.dumps([p.as_uri() for p in sorted((real / "head").glob("*.ts"))])})
    host = Host([str(binary), "--mode", "rpc", "--session-dir", str(root / "sessions"),
        "--no-extensions", "--extension", str(entry), "--no-skills", "--no-prompt-templates", "--no-context-files",
        "--no-mcp", "--no-approve", "--offline", "--provider", "probe", "--model", "probe"], env, root)
    capture.log("launch", pid=host.process.pid)

    def command(text):
        reply = host.rpc("prompt", message=text)
        capture.log("command_reply", message=text, value=reply)
        assert reply["success"], reply

    def turn(label, mutation=None):
        capture.log("turn_start", label=label)
        mark = len(host.events)
        capture.hold = mutation is not None
        command(label)
        if mutation:
            wait_for(capture.held.is_set, "Pi second model hold", 15)
            capture.log("mutation", label=label)
            mutation()
            capture.release.set()
        wait_for(lambda: any(e.get("type") == "agent_settled" for e in host.events[mark:]), "Pi turn settlement")
        capture.log("turn_end", label=label, errors=[e for e in host.events[mark:] if e.get("type") == "extension_error"])

    try:
        capture.log("state", value=host.rpc("get_state"))
        wait_for(lambda: any(e.get("kind") == "setup_done" for e in rows(root / "plugin.jsonl")), "Pi loader setup")
        turn("case7-small-ts-import")
        if controls:
            for failure in ("throw", "syntax", "missing"):
                candidate = version_folder(root, "guarded-" + failure, failure, complete=True)
                module.select(candidate)
                turn("guarded-" + failure + "-first")
                turn("guarded-" + failure + "-second")
            return root
        command("/probe-import-head")
        wait_for(lambda: any(e.get("kind") == "real_head_import_done" for e in rows(root / "plugin.jsonl")), "Pi real head imports")
        turn("case8-switch-B", lambda: module.select(b))
        turn("case8-next-B")
        turn("case8-throwing-version", lambda: module.select(bad))
        turn("case8-after-throw")
        state = host.rpc("get_state")["data"]
        if state.get("sessionFile"):
            shutil.copyfile(state["sessionFile"], root / "journal.jsonl")
    finally:
        capture.release.set()
        host.close()
        capture.close()
    return root
