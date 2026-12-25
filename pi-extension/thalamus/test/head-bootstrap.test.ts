import test from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { closeSync, mkdirSync, mkdtempSync, openSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import thalamus from "../index.ts";
import manifest from "../package.json" with { type: "json" };
import { readPiVersion, registerHead, SUPPORTED_VERSIONS, takeLaunchToken, versionRefusal } from "../head/bootstrap.ts";
import type { HeadOptions } from "../head/bootstrap.ts";
import type { HeadConnection } from "../head/connect.ts";
import type { ExtensionAPI } from "../host.ts";
import type { OpenBody } from "../wire.ts";
import { fakePi, TOKEN } from "./helpers.ts";
import { fakePi as multiPi } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// A notice the extension showed, and a hook handler it registered.
type Notice = { message: string; level: unknown };
type Hook = (event: unknown, ctx: unknown) => unknown;

const safe = () => ({ compaction: { enabled: false }, cacheWarming: "off" });
const testPiVersion = manifest.devDependencies["@earendil-works/pi-coding-agent"];
const defaultPiVersion = "1.12.0";
// A launch token as the Pi heads module makes one.
const LAUNCH = "ab".repeat(32);
const HOLDER = { link: { origin: "http://127.0.0.1:4555", token: randomBytes(32).toString("hex") } };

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
function fixture({ version = testPiVersion, settings = safe(), tools = [], commands = [], connectError, readError, register = registerHead,
  launch = LAUNCH, runControl = "rpc", holder = HOLDER }: {
  version?: string;
  // Pi's settings as a test writes them, including ones that aren't settings at all.
  settings?: unknown;
  tools?: { name: string; sourceInfo?: { path: string } }[];
  commands?: { name: string }[];
  connectError?: Error;
  readError?: Error;
  register?: typeof registerHead;
  launch?: string | null;
  runControl?: string | null;
  holder?: HeadOptions["holder"] | null;
} = {}) {
  const hooks = new Map<string, Hook>();
  const notices: Notice[] = [];
  const opens: Observed[] = [];
  const connected: Observed[] = [];
  let connections = 0;
  let closes = 0;
  let aborts = 0;
  let shutdowns = 0;
  const pi = fake<ExtensionAPI>({
    on: (name: string, fn: Hook) => hooks.set(name, fn), getSettings: () => settings,
    getAllTools: () => tools, getCommands: () => commands,
    registerFlag() { assert.fail("head mode must not choose a persona"); },
    registerTool() { assert.fail("bootstrap must check Magic Context before registering plan tools"); },
  });
  // The model the context names, whose limits a test may spoil.
  const model: { provider: string; id: string; api: string; contextWindow?: number | null; maxTokens?: number | null } =
    { provider: "test", id: "test-model", api: "test-api", contextWindow: 100_000, maxTokens: 16_000 };
  const ctx = { cwd: "/project", model,
    sessionManager: { getSessionId: () => "head-session", getSessionFile: (): string | undefined => "/project/head-session.jsonl",
      getLeafId: () => null, getEntry: () => undefined },
    ui: { notify: (message: string, level: unknown) => notices.push({ message, level }) }, abort: () => { aborts++; },
    shutdown: () => { shutdowns++; }, isIdle: () => true };
  const initial = { lineage: "head-lineage", first_ordinal: 0, system_text: "core's project plan", tools: [],
    ...(runControl ? { run_control: runControl } : {}) };
  // `launch` may be null, which a launch without a token passes.
  const options = fake<HeadOptions>({ launch, holder, readVersion: async () => { if (readError) throw readError; return version; }, connect: (given: Observed) => {
    connections++;
    connected.push(given);
    return fake<HeadConnection>({ open: async (payload: OpenBody) => { opens.push(payload); if (connectError) throw connectError; return initial; },
      close: () => { closes++; } });
  } });
  const head = register(pi, options);
  const f = { pi, ctx, head, tools, commands, notices, opens, initial,
    // session_start, then the attach it started, which session_start doesn't wait for.
    start: async (): Promise<void> => {
      await hooks.get("session_start")!({}, ctx);
      await f.head.opened("head-session");
    },
    hooks, connections: () => connections, connected, closes: () => closes, aborts: () => aborts, shutdowns: () => shutdowns };
  return f;
}

async function refused(f: ReturnType<typeof fixture>, reason: RegExp) {
  await f.start();
  await f.start();
  assert.equal(f.head.session("head-session"), undefined, "unsafe Pi was attached");
  assert.equal(f.connections(), 0, "unsafe Pi reached the connector");
  assert.equal(f.opens.length, 0);
  assert.equal(f.notices.length, 1, "a failed check must show exactly one notice");
  assert.match(f.notices[0].message, reason);
  assert.equal(f.notices[0].level, "warning");
  assert.equal(f.aborts(), 0, "a refused head must not abort turns");
  // Whether turns run and stopping them are the module's; bootstrap reports neither.
  assert.deepEqual([...f.hooks.keys()], ["session_start", "session_shutdown"], "an unattached Pi must have no turn fences");
}

test("supported_versions_attach_with_project_metadata_and_the_launch_token_without_persona", async () => {
  assert.deepEqual(SUPPORTED_VERSIONS, new Set(["1.6.0", "1.6.1", "1.7.0", "1.8.0", "1.9.0", "1.9.1", "1.10.0", "1.11.0", defaultPiVersion]));
  // A newer 1.x that nobody has tested yet attaches like the newest tested one.
  for (const version of [...SUPPORTED_VERSIONS, "1.6.2", "1.12.1", "1.99.3"]) {
    const f = fixture({ version });
    await Promise.all([f.start(), f.start()]);
    assert.deepEqual(f.opens, [{ session_id: "head-session", session_file: "/project/head-session.jsonl", cwd: "/project",
      pi_version: version, model: { provider: "test", id: "test-model", api: "test-api", context_window: 100_000, max_output_tokens: 16_000 },
      launch: LAUNCH, forks: 1 }]);
    assert.equal(f.head.session("head-session")!.initial, f.initial);
    assert.equal(f.connections(), 1);
    assert.equal(f.notices.length, 0);
    f.hooks.get("session_shutdown")!({}, f.ctx);
    assert.equal(f.head.session("head-session"), undefined);
    assert.equal(f.closes(), 1);
  }
});

test("a_pi_the_module_did_not_start_does_not_attach", async () => {
  await refused(fixture({ launch: null }), /Only a Pi head that thalamus-harness starts attaches/);
});

test("the_launch_token_is_taken_from_the_environment_once_and_removed", () => {
  const env = { THALAMUS_HEAD_LAUNCH: LAUNCH, OTHER: "kept" };
  assert.equal(takeLaunchToken(env), LAUNCH);
  assert.deepEqual(env, { OTHER: "kept" }, "the tools Pi runs would inherit the token");
  assert.equal(takeLaunchToken(env), undefined);
  for (const bad of ["", "abc", LAUNCH.toUpperCase(), `${LAUNCH}0`]) {
    const malformed = { THALAMUS_HEAD_LAUNCH: bad };
    assert.equal(takeLaunchToken(malformed), undefined, bad);
    assert.deepEqual(malformed, {});
  }
});

test("a_module_that_does_not_control_turns_over_rpc_is_refused_and_pi_shuts_down", async () => {
  for (const runControl of [null, "extension"]) {
    const f = fixture({ runControl });
    await f.start();
    assert.equal(f.head.session("head-session"), undefined, "attached to a module that expects turn reports");
    assert.equal(f.opens.length, 1);
    assert.equal(f.closes(), 1);
    assert.equal(f.shutdowns(), 1);
    assert.equal(f.notices.length, 1);
    assert.equal(f.notices[0].level, "error");
  }
});

// A Pi under a holder reaches the module only through it: the connector gets the holder's
// link, and a link that couldn't be read leaves the Pi unattached by name, never looking
// for the module anywhere else.
test("a_held_head_attaches_through_its_holder_and_a_link_it_couldnt_read_is_named", async () => {
  const link = { origin: "http://127.0.0.1:4555", token: "b".repeat(64) };
  const held = fixture({ holder: { link } });
  await held.start();
  assert.ok(held.head.session("head-session"));
  assert.deepEqual(held.connected, [{ link }]);
  await refused(fixture({ holder: null }), /this Pi has no holder link/);
  await refused(fixture({ holder: { failure: "holder_token_unavailable" } }), /holder's link could not be read \(holder_token_unavailable\)/);
});

test("unsupported_versions_do_not_attach", async () => {
  for (const version of ["1.2.0", "1.3.0", "1.3.1", "1.4.0", "1.4.0-dev", "1.5.0", "1.5.1", "1.5.2", "1.6.0-rc.1", "2.0.0", "1.x", "", undefined]) {
    const f = fixture();
    // Supplying undefined explicitly must not fall back to the fixture's default.
    const head = registerHead(f.pi, { launch: LAUNCH, holder: HOLDER, readVersion: async () => version, connect: () => assert.fail("unsupported version connected") });
    f.head = head;
    await refused(f, /CortexKit/);
    assert.equal(f.notices[0].message, `Thalamus did not attach this Pi. ${versionRefusal(version)}`);
  }
  assert.equal(versionRefusal("1.5.2"), "Pi 1.5.2 is too old for CortexKit. It needs Pi 1.6.0 or newer.");
  assert.match(versionRefusal("2.0.0")!, /^Pi 2\.0\.0 is too new for this CortexKit\./);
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
  assert(f.head.session("head-session"));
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

// The module binds a Pi for deliveries while it answers the attach. An attach whose
// answer is lost may therefore have completed there: a Pi left running would take the
// module's turns with its own tools and system prompt.
test("a_failed_attach_shuts_pi_down_with_one_notice_and_no_token_leak", async () => {
  const f = fixture({ connectError: new Error(`failed Bearer ${TOKEN}`) });
  await f.start();
  await f.start();
  assert.equal(f.head.session("head-session"), undefined);
  assert.equal(f.closes(), 1);
  assert.equal(f.notices.length, 1);
  assert.equal(f.notices[0].level, "error");
  assert(!f.notices[0].message.includes(TOKEN));
  assert.equal(f.shutdowns(), 1, "a Pi whose attach failed kept running");
  assert.equal(f.aborts(), 0);
});

// A Pi under a holder is shut down too once its attach has failed for good: the module
// refused it, or its holder's link stayed in an outage past the outage's deadline. Pi
// ends itself; its holder then sees its host end.
test("a_held_pi_whose_attach_failed_for_good_shuts_down_and_is_left_unattached", async () => {
  const link = { origin: "http://127.0.0.1:4555", token: "b".repeat(64) };
  for (const code of ["thalamus_unavailable", "plan_refused"]) {
    const f = fixture({ holder: { link }, connectError: Object.assign(new Error(code), { code }) });
    await f.start();
    assert.deepEqual(f.connected, [{ link }]);
    assert.equal(f.head.session("head-session"), undefined, `a Pi whose attach failed counts as attached (${code})`);
    assert.equal(f.closes(), 1);
    assert.equal(f.shutdowns(), 1, `a held Pi whose attach failed for good kept running (${code})`);
    assert.equal(f.notices.length, 1);
    assert.match(f.notices[0].message, new RegExp(`attach to the Pi heads module failed \\(${code}\\); Pi shuts down`));
  }
});

test("a_pi_refused_before_the_module_was_asked_keeps_running_unattached", async () => {
  const f = fixture({ readError: new Error("no version metadata") });
  await f.start();
  assert.equal(f.connections(), 0);
  assert.equal(f.shutdowns(), 0);
});

test("shutdown_during_open_cannot_publish_an_attached_session", async () => {
  const f = fixture();
  let finish!: (state: unknown) => void;
  let closes = 0;
  const head = registerHead(f.pi, { launch: LAUNCH, holder: HOLDER, readVersion: async () => "1.6.0", connect: () => fake<HeadConnection>({
    open: () => new Promise((resolve) => { finish = resolve; }), close: () => { closes++; },
  }) });
  void f.start();
  const opening = head.opened("head-session");
  await Promise.resolve();
  f.hooks.get("session_shutdown")!({}, f.ctx);
  finish(f.initial);
  await opening;
  assert.equal(head.session("head-session"), undefined);
  assert.equal(closes, 1);
});

// Pi reads nothing from its RPC pipe until session_start has returned, and the module
// answers a held head's open only once it has heard from Pi over that pipe: the attach is
// started, not awaited, and the session is attached once the module answers.
test("session_start_starts_the_attach_and_returns_before_the_module_answers", async () => {
  const f = fixture();
  let finish: ((state: unknown) => void) | undefined;
  const head = registerHead(f.pi, { launch: LAUNCH, holder: HOLDER, readVersion: async () => "1.6.0", connect: () => fake<HeadConnection>({
    open: () => new Promise((resolve) => { finish = resolve; }), close() {},
  }) });
  const returned = f.hooks.get("session_start")!({}, f.ctx);
  assert.equal(returned, undefined, "session_start handed Pi the attach to wait for");
  for (let i = 0; i < 100 && !finish; i++) await new Promise((resolve) => setTimeout(resolve, 1));
  assert(finish, "the attach never reached the module");
  assert.equal(head.session("head-session"), undefined);
  finish(f.initial);
  await head.opened("head-session");
  assert.equal(head.session("head-session")!.initial, f.initial);
});

test("no_launch_descriptor_selects_head_mode", async () => {
  // Head mode registers several handlers per hook, so this uses the fake that runs
  // them all in order.
  const pi = multiPi();
  Object.assign(pi, { getSettings: safe, getAllTools: () => [], getCommands: () => [] });
  const opens: OpenBody[] = [];
  const notices: Notice[] = [];
  const ctx = { cwd: "/project", isIdle: () => true, model: { provider: "test", id: "test-model", api: "test-api", contextWindow: 100_000, maxTokens: 16_000 },
    sessionManager: { getSessionId: () => "head-session", getSessionFile: () => "/project/head-session.jsonl",
      getLeafId: () => null, getEntry: () => undefined },
    ui: { notify: (message: string, level: unknown) => notices.push({ message, level }) } };
  const connection = fake<HeadConnection>({ open: async (payload: OpenBody) => { opens.push(payload); return { lineage: "head-lineage", first_ordinal: 0, run_control: "rpc" }; },
    watch: () => new Promise(() => {}), close() {} });
  const env = { THALAMUS_HEAD_LAUNCH: LAUNCH };
  const head = thalamus(pi, { env, headOptions: { holder: HOLDER, readVersion: async () => "1.6.0", connect: () => connection },
    compose: { loadHelpers: async () => ({ toMessages: () => [] }) } });
  assert.deepEqual(env, {}, "the launch token stays where Pi's tools would inherit it");
  await pi.emit("session_start", {}, ctx);
  await head!.started("head-session");
  assert(head!.session("head-session"));
  assert.equal(opens.length, 1);
  assert.equal(opens[0]!.launch, LAUNCH);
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
