import test from "node:test";
import assert from "node:assert/strict";
import { closeSync, mkdirSync, mkdtempSync, openSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import thalamus from "../index.mjs";
import { readPiVersion, registerHead } from "../head/bootstrap.mjs";
import { fakePi, TOKEN } from "./helpers.mjs";
import { fakePi as multiPi } from "./fake-pi.mjs";

const safe = () => ({ compaction: { enabled: false }, cacheWarming: "off" });

test("version_is_read_from_the_executing_pi_package_not_an_extension_dependency", async (t) => {
  const root = mkdtempSync(join(tmpdir(), "pi-head-version-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  mkdirSync(join(root, "dist"));
  const cli = join(root, "dist", "cli.js");
  writeFileSync(cli, "");
  const entry = join(root, "pi");
  symlinkSync(cli, entry);
  for (const version of ["1.3.0", "1.4.0", "2.0.0"]) {
    writeFileSync(join(root, "package.json"), JSON.stringify({ name: "@earendil-works/pi-coding-agent", version }));
    assert.equal(await readPiVersion({ entry }), version);
  }
  // Pi's npm bin runs the bundled CLI under dist/bundle.
  mkdirSync(join(root, "dist", "bundle"));
  const bundled = join(root, "dist", "bundle", "cli.js");
  writeFileSync(bundled, "");
  const bin = join(root, "bin-pi");
  symlinkSync(bundled, bin);
  assert.equal(await readPiVersion({ entry: bin }), "2.0.0");
  writeFileSync(join(root, "package.json"), JSON.stringify({ name: "some-other-cli", version: "1.3.0" }));
  await assert.rejects(readPiVersion({ entry }), /unknown_pi_install/);
  await assert.rejects(readPiVersion({ entry: bin }), /unknown_pi_install/);
  await assert.rejects(readPiVersion({ entry: join(root, "missing") }));
});
function fixture({ version = "1.3.0", settings = safe(), tools = [], commands = [], connectError, readError, register = registerHead } = {}) {
  const hooks = new Map();
  const notices = [];
  const opens = [];
  const models = [];
  let connections = 0;
  let closes = 0;
  let aborts = 0;
  const pi = {
    on: (name, fn) => hooks.set(name, fn), getSettings: () => settings,
    getAllTools: () => tools, getCommands: () => commands,
    registerFlag() { assert.fail("head mode must not choose a persona"); },
    registerTool() { assert.fail("bootstrap must check Magic Context before registering plan tools"); },
  };
  const ctx = { cwd: "/project", model: { provider: "test", id: "test-model", api: "test-api", contextWindow: 100_000, maxTokens: 16_000 },
    sessionManager: { getSessionId: () => "person-session", getSessionFile: () => "/project/person-session.jsonl",
      getLeafId: () => null, getEntry: () => undefined },
    ui: { notify: (message, level) => notices.push({ message, level }) }, abort: () => { aborts++; },
    isIdle: () => true };
  const initial = { lineage: "head-lineage", first_ordinal: 0, system_text: "core's project plan", tools: [] };
  const options = { readVersion: async () => { if (readError) throw readError; return version; }, connect: () => {
    connections++;
    return { open: async (payload) => { opens.push(payload); if (connectError) throw connectError; return initial; },
      model: async (payload) => { models.push(payload); }, close: () => { closes++; } };
  } };
  const head = register(pi, options);
  return { pi, ctx, head, tools, commands, notices, opens, models, initial, start: () => hooks.get("session_start")({}, ctx),
    hooks, connections: () => connections, closes: () => closes, aborts: () => aborts };
}

async function refused(f, reason) {
  await f.start();
  await f.start();
  assert.equal(f.head.session("person-session"), undefined, "unsafe Pi was attached");
  assert.equal(f.connections(), 0, "unsafe Pi reached the connector");
  assert.equal(f.opens.length, 0);
  assert.equal(f.notices.length, 1, "a failed check must show exactly one notice");
  assert.match(f.notices[0].message, reason);
  assert.equal(f.notices[0].level, "warning");
  assert.equal(f.aborts(), 0, "a refused head must continue as plain Pi");
  // The model hook only reports to an attached session, so it is no turn fence.
  assert.deepEqual([...f.hooks.keys()], ["session_start", "model_select", "session_shutdown"], "unmanaged Pi must have no turn fences");
}

test("supported_versions_attach_with_project_metadata_without_persona", async () => {
  for (const version of ["1.3.0", "1.4.0"]) {
    const f = fixture({ version });
    await Promise.all([f.start(), f.start()]);
    assert.deepEqual(f.opens, [{ session_id: "person-session", session_file: "/project/person-session.jsonl", cwd: "/project",
      pi_version: version, newest_compaction: null, moved_checkpoint: null, model: { provider: "test", id: "test-model", api: "test-api", context_window: 100_000, max_output_tokens: 16_000 },
      loop_state: "idle" }]);
    assert.equal(f.head.session("person-session").initial, f.initial);
    assert.equal(f.connections(), 1);
    assert.equal(f.notices.length, 0);
    f.hooks.get("session_shutdown")({}, f.ctx);
    assert.equal(f.head.session("person-session"), undefined);
    assert.equal(f.closes(), 1);
  }
});

test("a_model_picked_in_pi_is_reported_to_the_module", async () => {
  const f = fixture();
  await f.start();
  const picked = { provider: "anthropic", id: "claude-sonnet-5-5", api: "anthropic-messages", contextWindow: 200_000, maxTokens: 64_000 };
  await f.hooks.get("model_select")({ model: picked }, f.ctx);
  assert.deepEqual(f.models, [{ model: { provider: "anthropic", id: "claude-sonnet-5-5", api: "anthropic-messages",
    context_window: 200_000, max_output_tokens: 64_000 } }]);
  // An unattached session reports nothing.
  const unmanaged = fixture({ version: "0.9.0" });
  await unmanaged.start();
  await unmanaged.hooks.get("model_select")({ model: picked }, unmanaged.ctx);
  assert.deepEqual(unmanaged.models, []);
});

test("unsupported_versions_do_not_attach", async () => {
  for (const version of ["1.2.0", "1.3.1", "1.4.0-dev", "2.0.0", "", undefined]) {
    const f = fixture();
    // Supplying undefined explicitly must not fall back to the fixture's default.
    const head = registerHead(f.pi, { readVersion: async () => version, connect: () => assert.fail("unsupported version connected") });
    f.head = head;
    await refused(f, /Unsupported Pi version/);
  }
});

test("unsafe_settings_do_not_attach", async () => {
  for (const settings of [
    { ...safe(), compaction: { enabled: true } },
    { ...safe(), compaction: {} },
    { ...safe(), cacheWarming: "streaming" },
    { ...safe(), cacheWarming: "on" },
    { compaction: { enabled: false } }, null,
  ]) await refused(fixture({ settings }), /compaction.enabled.*false.*cacheWarming.*off/);
});

test("standalone_magic_context_registrations_do_not_attach_after_all_extensions_load", async () => {
  for (const name of ["ctx_reduce", "ctx_expand", "ctx_search", "ctx_memory", "ctx_note"]) {
    const f = fixture();
    // A plugin loaded after Thalamus still registers before session_start.
    f.tools.push({ name });
    await refused(f, new RegExp(`tool ${name}`));
  }
  for (const name of ["ctx-reduce", "/ctx-status"]) {
    const f = fixture();
    f.commands.push({ name });
    await refused(f, /command \/ctx-/);
  }
  const f = fixture({ tools: [{ name: "renamed", sourceInfo: { path: "/plugins/magic-context/index.mjs" } }] });
  await refused(f, /loaded path \/plugins\/magic-context\/index.mjs/);
});

test("configured_magic_context_paths_refuse_even_if_disabled_or_not_loaded", async () => {
  for (const settings of [
    { ...safe(), extensions: ["/plugins/magic-context/index.ts"] },
    { ...safe(), extensions: ["C:\\plugins\\pi-magic-context\\index.ts"] },
    { ...safe(), packages: ["npm:@cortexkit/magic-context-pi@1.0.0"] },
    { ...safe(), packages: [{ source: "npm:@cortexkit/magic-context", extensions: [] }] },
  ]) await refused(fixture({ settings }), /configured path.*magic-context/);
});

test("normal_pi_tools_and_settings_do_not_require_lifecycle_only_constraints", async () => {
  const f = fixture({ settings: { ...safe(), retry: { enabled: true }, steeringMode: "one-at-a-time", extensions: ["/plugins/example/index.mjs"] },
    tools: [{ name: "bash" }, { name: "read" }], commands: [{ name: "ctx" }, { name: "context" }] });
  await f.start();
  assert(f.head.session("person-session"));
  assert.equal(f.notices.length, 0);
});

test("failed_safety_reads_and_missing_session_metadata_show_one_notice", async () => {
  await refused(fixture({ readError: new Error("no version metadata") }), /Could not verify/);
  const f = fixture();
  f.pi.getSettings = () => { throw new Error("no settings"); };
  await refused(f, /Could not verify/);
  const missing = fixture();
  missing.ctx.sessionManager.getSessionFile = () => undefined;
  await refused(missing, /persisted Pi session/);
  const inventory = fixture();
  inventory.pi.getCommands = () => { throw new Error("no plugin inventory"); };
  await refused(inventory, /Could not verify/);
});

test("module_failure_leaves_pi_unmanaged_with_one_notice_and_no_token_leak", async () => {
  const f = fixture({ connectError: new Error(`failed Bearer ${TOKEN}`) });
  await f.start();
  await f.start();
  assert.equal(f.head.session("person-session"), undefined);
  assert.equal(f.closes(), 1);
  assert.equal(f.notices.length, 1);
  assert(!f.notices[0].message.includes(TOKEN));
  assert.equal(f.aborts(), 0);
});

test("shutdown_during_open_cannot_publish_an_attached_session", async () => {
  const f = fixture();
  let finish;
  let closes = 0;
  const head = registerHead(f.pi, { readVersion: async () => "1.3.0", connect: () => ({
    open: () => new Promise((resolve) => { finish = resolve; }), close: () => { closes++; },
  }) });
  const opening = f.start();
  await Promise.resolve();
  f.hooks.get("session_shutdown")({}, f.ctx);
  finish(f.initial);
  await opening;
  assert.equal(head.session("person-session"), undefined);
  assert.equal(closes, 1);
});

test("no_launch_descriptor_selects_head_mode", async () => {
  // Head mode registers several handlers per hook, so this uses the fake that runs
  // them all in order.
  const pi = multiPi();
  Object.assign(pi, { getSettings: safe, getAllTools: () => [], getCommands: () => [] });
  const opens = [];
  const notices = [];
  const ctx = { cwd: "/project", isIdle: () => true, model: { provider: "test", id: "test-model", api: "test-api", contextWindow: 100_000, maxTokens: 16_000 },
    sessionManager: { getSessionId: () => "person-session", getSessionFile: () => "/project/person-session.jsonl",
      getLeafId: () => null, getEntry: () => undefined },
    ui: { notify: (message, level) => notices.push({ message, level }) } };
  const connection = { open: async (payload) => { opens.push(payload); return { lineage: "head-lineage", first_ordinal: 0 }; },
    watch: () => new Promise(() => {}), close() {} };
  const head = thalamus(pi, { env: {}, headOptions: { readVersion: async () => "1.3.0", connect: () => connection },
    compose: { loadRenderer: async () => ({ install() {}, reset() {}, append() {}, context: () => undefined }) } });
  await pi.emit("session_start", {}, ctx);
  assert(head.session("person-session"));
  assert.equal(opens.length, 1);
  assert.deepEqual(notices, []);
  await pi.emit("session_shutdown", {}, ctx);
});

test("launch_descriptors_still_select_lifecycle_or_bridge_and_invalid_launch_stays_fenced", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "pi-head-mode-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const mode of ["lifecycle", "bridge"]) {
    const path = join(dir, mode);
    writeFileSync(path, TOKEN + "\n");
    const fd = openSync(path, "r");
    t.after(() => { try { closeSync(fd); } catch { /* Launch consumption closes the descriptor. */ } });
    const env = { THALAMUS_BRIDGE_URL: "http://127.0.0.1:9", THALAMUS_BRIDGE_TOKEN_FD: String(fd), THALAMUS_PI_VERSION: "1.3.0" };
    if (mode === "lifecycle") Object.assign(env, { THALAMUS_PI_LIFECYCLE_GENERATION: "7", PI_CODING_AGENT_DIR: dir });
    const pi = fakePi();
    thalamus(pi.api, { env, headOptions: { readVersion: () => assert.fail("launched Pi selected head mode") } });
    assert(pi.handlers.has(mode === "lifecycle" ? "context_with_system" : "context"));
    assert(pi.handlers.has("tool_call"));
    assert(!Object.keys(env).some((key) => key.startsWith("THALAMUS_BRIDGE_") || key.startsWith("THALAMUS_PI_")));
  }
  const pi = fakePi();
  thalamus(pi.api, { env: { THALAMUS_BRIDGE_TOKEN_FD: "bad" } });
  assert(pi.handlers.has("context"));
  assert(pi.handlers.has("tool_call"));
});

test("bootstrap_never_invents_or_sends_invalid_model_limits", async () => {
  for (const value of [undefined, null, 0, -1, 1.5, Infinity, NaN]) {
    const f = fixture();
    f.ctx.model.contextWindow = value;
    f.ctx.model.maxTokens = value;
    await f.start();
    assert(!("context_window" in f.opens[0].model));
    assert(!("max_output_tokens" in f.opens[0].model));
  }
});
