import test from "node:test";
import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createBridge } from "../bridge.mjs";
import { PLUGIN_VERSION } from "../transport.mjs";
import {
  BRIDGED_SESSIONS, USER_MODE_REQUESTS, createUserBridge, createUserFiles, userBridgeDir, userHooks,
} from "../user-bridge.mjs";
import thalamusUser from "../user.mjs";
import { httpServer, json } from "./helpers.mjs";

const SECRET = "ab".repeat(24);
const PROJECT = "/scratch/user-project";
let counter = 0;
const sessionId = (label) => `ses_user_${label}_${process.pid}_${++counter}`;
const bindingFor = (session) => ({
  enabled: true, session, harness: "opencode", project_root: PROJECT,
  host_runner: "/scratch/host-runner.js", storage_dir: "/scratch/mc", config_path: "/scratch/mc.jsonc",
  subc: { connection_file: "/scratch/subc-connection.json" },
  serializer_profile: "opencode-aisdk", observation: "answer",
});
const history = (session) => ({ messages: [{ info: { sessionID: session, id: "msg_user" }, parts: [{ type: "text", text: "PRIVATE_HISTORY" }] }] });
function adapter(overrides = {}) {
  return {
    run: async ({ messages }) => {
      const view = structuredClone(messages);
      view[0].parts[0].text = "MC_VIEW";
      return { messages: view, kind: "ordinary" };
    },
    isFallbackAdmissible: () => ({ admissible: false, reason: "fit_unproven" }),
    recordProviderUsage: () => {},
    recordHostFact: async () => ({ accepted: true }),
    receipt: () => undefined,
    advanceNativeMarker: async () => ({ kind: "deferred", reason: "no-pending-target" }),
    dispose: async () => {},
    ...overrides,
  };
}

// A fake Thalamus module. /bridge/v2/user/admit answers with a bare JSON object
// (by default `bridged` with a token and binding; `decide` replaces it); every
// other path answers `allow` with the protocol_version and request_id fields
// the bridge requires on its other replies.
async function fakeModule(t, decide = (body) => ({ decision: "bridged", session_token: `tok-${body.session}`, binding: bindingFor(body.session) })) {
  const requests = [];
  const service = await httpServer(async (request, response, body) => {
    requests.push({ path: request.url, headers: request.headers, body });
    if (request.url === "/bridge/v2/user/admit") return json(response, decide(body));
    json(response, { protocol_version: 2, request_id: body?.request_id, decision: "allow" });
  });
  t.after(() => service.close());
  return { ...service, requests };
}

async function writePrivate(path, value, mode = 0o600) {
  // Write beside the target and rename, as an atomic writer would.
  const temp = `${path}.${process.pid}.${++counter}.tmp`;
  await writeFile(temp, JSON.stringify(value));
  await chmod(temp, mode);
  await rename(temp, path);
}

async function dataDir(t, { url, instance = "instance-1", sessions = {} } = {}) {
  const root = await mkdtemp(join(tmpdir(), "thalamus-user-bridge-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dir = join(root, "user-bridge");
  await mkdir(dir, { mode: 0o700 });
  await chmod(dir, 0o700);
  const files = {
    root, dir,
    endpoint: (value) => writePrivate(join(dir, "endpoint.json"), value),
    enrolled: (ids) => writePrivate(join(dir, "enrolled.json"), {
      version: 1, sessions: Object.fromEntries(ids.map((id) => [id, { project_root: PROJECT, enrolled_at_ms: 1 }])),
    }),
  };
  if (url) await files.endpoint({ version: 1, url, secret: SECRET, module_instance: instance });
  await files.enrolled(Object.keys(sessions));
  return files;
}

function plugin({ dir, loadMagicContext = async () => adapter(), reports = [] }) {
  const report = (entry) => reports.push(entry);
  const user = createUserBridge({ directory: PROJECT, opencodeVersion: "1.18.35", report,
    files: createUserFiles({ dir, report }) });
  const bridge = createBridge({ directory: PROJECT, user, loadMagicContext, report });
  return { hooks: userHooks(bridge, user), bridge, user, reports };
}

// One call of every hook the user entry treats per session, with the input and
// output shapes OpenCode 1.18.35 passes for the given session.
function calls(session) {
  return [
    ["event", { event: { type: "session.created", properties: { info: { id: session, title: "t" } } } }],
    ["event", { event: { type: "session.idle", properties: { sessionID: session } } }],
    ["chat.message", { sessionID: session }, { message: { id: "msg_user" }, parts: [] }],
    ["experimental.chat.messages.transform", {}, history(session)],
    ["experimental.chat.system.transform", { sessionID: session, model: {} }, { system: ["SYSTEM"] }],
    ["chat.params", { sessionID: session, agent: "build", model: {} }, { temperature: 0 }],
    ["tool.execute.before", { sessionID: session, tool: "bash", callID: "call_1" }, { args: { command: "true" } }],
    ["tool.execute.after", { sessionID: session, tool: "bash", callID: "call_1" }, { output: "ok" }],
    ["experimental.session.compacting", { sessionID: session }, { context: [] }],
  ];
}
const marker = (session) => globalThis[BRIDGED_SESSIONS]?.get?.(session);

test("data dir follows THALAMUS_HARNESS_DATA_DIR, else XDG_DATA_HOME", () => {
  assert.equal(userBridgeDir({ THALAMUS_HARNESS_DATA_DIR: "/d" }), "/d/user-bridge");
  assert.equal(userBridgeDir({ XDG_DATA_HOME: "/x" }), "/x/cortexkit/thalamus-harness/user-bridge");
  assert.match(userBridgeDir({}), /\/\.local\/share\/cortexkit\/thalamus-harness\/user-bridge$/);
});

test("a non-enrolled session is byte-identical with zero network calls", async (t) => {
  const module = await fakeModule(t);
  const enrolled = sessionId("enrolled");
  const files = await dataDir(t, { url: module.url, sessions: { [enrolled]: {} } });
  const other = sessionId("other");
  const { hooks } = plugin({ dir: files.dir });
  for (const [name, input, output] of calls(other)) {
    const before = structuredClone([input, output]);
    assert.equal(await hooks[name](input, output), undefined, name);
    assert.deepEqual([input, output], before, name);
  }
  // A missing user-bridge folder enrols nobody.
  const absent = plugin({ dir: join(files.root, "absent", "user-bridge") });
  for (const [name, input, output] of calls(enrolled)) {
    const before = structuredClone([input, output]);
    await absent.hooks[name](input, output);
    assert.deepEqual([input, output], before, name);
  }
  assert.equal(module.requests.length, 0);
  assert.equal(marker(other), undefined);
  assert.equal(marker(enrolled), undefined);
});

test("an enrolled session is marked synchronously, before the hook's first await", async (t) => {
  const module = await fakeModule(t);
  const session = sessionId("sync");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const { hooks, bridge } = plugin({ dir: files.dir });
  const pending = hooks["chat.message"]({ sessionID: session }, { message: {}, parts: [] });
  // No microtask has run yet: the mark must already exist.
  assert.deepEqual(marker(session), { product: "thalamus", version: PLUGIN_VERSION });
  await pending;
  await bridge.idle();
});

test("the marker is set before a later plugin's first hook for the session's first event", async (t) => {
  const module = await fakeModule(t);
  const session = sessionId("order");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const { hooks, bridge } = plugin({ dir: files.dir });
  const seen = [];
  const mc = {
    event: (input) => { seen.push(["event", marker(input.event.properties.info.id)?.product]); },
    "chat.message": (input) => { seen.push(["chat.message", marker(input.sessionID)?.product]); },
  };
  // OpenCode calls each plugin's `event` hook in turn without awaiting it
  // (1.18.35 plugin/index.ts:255-262), so the hooks are invoked the same way here.
  for (const plugin of [hooks, mc]) void plugin.event({ event: { type: "session.created", properties: { info: { id: session } } } });
  // For other hooks OpenCode awaits each plugin's hook before calling the next
  // plugin's (plugin/index.ts:284-297), so each is awaited in turn here.
  for (const plugin of [hooks, mc]) await plugin["chat.message"]({ sessionID: session }, { message: {}, parts: [] });
  assert.deepEqual(seen, [["event", "thalamus"], ["chat.message", "thalamus"]]);
  await bridge.idle();
});

test("a non-Map marker global fails the enrolled session closed", async (t) => {
  const module = await fakeModule(t);
  const session = sessionId("nonmap");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const { hooks } = plugin({ dir: files.dir });
  const saved = globalThis[BRIDGED_SESSIONS];
  globalThis[BRIDGED_SESSIONS] = { not: "a map" };
  t.after(() => { globalThis[BRIDGED_SESSIONS] = saved; });
  const output = history(session);
  const before = structuredClone(output);
  assert.throws(() => hooks["experimental.chat.messages.transform"]({}, output),
    { code: "THALAMUS_MODEL_SEND_REFUSED", detail: "bridged_sessions_marker_unavailable" });
  assert.throws(() => hooks["tool.execute.before"]({ sessionID: session, tool: "bash", callID: "c" }, { args: {} }),
    { code: "THALAMUS_TOOL_REFUSED" });
  // `event` is not awaited by OpenCode, so it must not throw.
  assert.equal(hooks.event({ event: { type: "session.created", properties: { info: { id: session } } } }), undefined);
  assert.deepEqual(output, before);
  assert.equal(module.requests.length, 0);
});

test("files and folders that are not owner-only are refused by name", async (t) => {
  const module = await fakeModule(t);
  const session = sessionId("modes");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const reports = [];
  const { hooks } = plugin({ dir: files.dir, reports });
  // An enrolled.json readable by others enrols nobody.
  await chmod(join(files.dir, "enrolled.json"), 0o644);
  const skipped = history(session);
  await hooks["experimental.chat.messages.transform"]({}, skipped);
  assert.deepEqual(skipped, history(session));
  assert.equal(marker(session), undefined);
  assert(reports.some((r) => r.reason === "user_bridge_file_not_0600" && r.file === join(files.dir, "enrolled.json")));
  await chmod(join(files.dir, "enrolled.json"), 0o600);
  // A marked session with an insecure endpoint.json refuses its step.
  await chmod(join(files.dir, "endpoint.json"), 0o640);
  await assert.rejects(hooks["experimental.chat.messages.transform"]({}, history(session)),
    { code: "THALAMUS_MODEL_SEND_REFUSED", detail: "user_bridge_file_not_0600" });
  assert(reports.some((r) => r.reason === "user_bridge_file_not_0600" && r.file === join(files.dir, "endpoint.json")));
  await chmod(join(files.dir, "endpoint.json"), 0o600);
  // A folder others can enter is refused even when the files are private.
  await chmod(files.dir, 0o755);
  await assert.rejects(hooks["experimental.chat.messages.transform"]({}, history(session)),
    { code: "THALAMUS_MODEL_SEND_REFUSED", detail: "user_bridge_dir_not_0700" });
  assert(reports.some((r) => r.reason === "user_bridge_dir_not_0700" && r.file === files.dir));
  await chmod(files.dir, 0o700);
  assert.equal(module.requests.length, 0);
});

test("bridged admission runs the Magic Context lane with the session token", async (t) => {
  const module = await fakeModule(t);
  const session = sessionId("bridged");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const loads = [];
  const { hooks, bridge } = plugin({ dir: files.dir, loadMagicContext: async (binding, options) => {
    loads.push({ binding, settings: options.settings });
    return adapter();
  } });
  const output = history(session);
  await hooks["experimental.chat.messages.transform"]({}, output);
  assert.equal(output.messages[0].parts[0].text, "MC_VIEW");
  const admit = module.requests.find((r) => r.path === "/bridge/v2/user/admit");
  assert.deepEqual(admit.body, { session, project_root: PROJECT, opencode_version: "1.18.35" });
  assert.equal(admit.headers.authorization, `Bearer ${SECRET}`);
  // The lane's settings carry the session token as `token`, where a
  // module-launched server's settings carry the launch token.
  assert.equal(loads.length, 1);
  assert.deepEqual(loads[0].binding, bindingFor(session));
  assert.deepEqual({ ...loads[0].settings }, { origin: module.url, token: `tok-${session}`, version: "1.18.35" });
  const ready = module.requests.find((r) => r.path === "/bridge/v2/magic-context/ready");
  assert.equal(ready.headers.authorization, `Bearer tok-${session}`);
  // A second step reuses the admission.
  await hooks["experimental.chat.messages.transform"]({}, history(session));
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/user/admit").length, 1);
  assert(module.requests.every((r) => USER_MODE_REQUESTS.includes(r.path)), "a request outside the user-mode set");
  await bridge.idle();
});

test("the relay carries the session token in the launch credential's Authorization slot", async (t) => {
  const relayed = [];
  const module = await fakeModule(t);
  const relay = await httpServer(async (request, response) => {
    relayed.push({ path: request.url, headers: request.headers });
    response.writeHead(200, { "content-type": "application/octet-stream", "x-thalamus-mc-source": "answer" });
    response.end("{}");
  });
  t.after(() => relay.close());
  const session = sessionId("slot");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const runner = join(files.root, "host-runner.mjs");
  await writeFile(runner, `export async function createBridgeAdapter(options) {
    const base = { isFallbackAdmissible() { return {admissible:false}; }, recordProviderUsage() {}, recordHostFact() {}, receipt() {}, advanceNativeMarker() {}, onOutcome() {}, dispose() {} };
    return { ...base, async run({ messages }) {
      await options.transport.request("run", Buffer.from("{}"), { deadlineMs: Date.now() + 2000 });
      return { messages, kind: "ordinary" };
    } };
  }`);
  const { loadPinnedAdapter } = await import("../magic-context.mjs");
  const { hooks, bridge } = plugin({ dir: files.dir, loadMagicContext: (binding, options) =>
    loadPinnedAdapter({ ...binding, host_runner: runner }, { ...options, settings: { ...options.settings, origin: relay.url } }) });
  await hooks["experimental.chat.messages.transform"]({}, history(session));
  assert.equal(relayed.length, 1);
  assert.equal(relayed[0].path, "/bridge/v2/mc/request");
  assert.equal(relayed[0].headers.authorization, `Bearer tok-${session}`);
  assert.equal(relayed[0].headers["x-thalamus-session"], session);
  await bridge.idle();
});

test("a not_enrolled admission refuses the enrolled session's step by name", async (t) => {
  const module = await fakeModule(t, () => ({ decision: "not_enrolled" }));
  const session = sessionId("notenrolled");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const { hooks } = plugin({ dir: files.dir, loadMagicContext: async () => { throw Error("must not load"); } });
  const output = history(session);
  await assert.rejects(hooks["experimental.chat.messages.transform"]({}, output),
    { code: "THALAMUS_MODEL_SEND_REFUSED", detail: "module_reports_not_enrolled", message: "THALAMUS_MODEL_SEND_REFUSED: module_reports_not_enrolled" });
  assert.deepEqual(output, history(session));
  assert.equal(marker(session)?.product, "thalamus", "the session stays marked so Magic Context's plugin keeps standing down");
});

test("a module that is down refuses the enrolled session's step", async (t) => {
  const module = await fakeModule(t);
  const url = module.url;
  await module.close();
  const session = sessionId("down");
  const files = await dataDir(t, { url, sessions: { [session]: {} } });
  const { hooks } = plugin({ dir: files.dir });
  const output = history(session);
  await assert.rejects(hooks["experimental.chat.messages.transform"]({}, output),
    { code: "THALAMUS_MODEL_SEND_REFUSED", detail: "unreachable" });
  assert.deepEqual(output, history(session));
  // Without endpoint.json the module counts as absent, which also refuses.
  await rm(join(files.dir, "endpoint.json"));
  await assert.rejects(hooks["experimental.chat.messages.transform"]({}, history(session)),
    { code: "THALAMUS_MODEL_SEND_REFUSED", detail: "module_endpoint_missing" });
});

test("a session stays bridged after it is removed from enrolled.json", async (t) => {
  const module = await fakeModule(t);
  const session = sessionId("sticky");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const { hooks, bridge } = plugin({ dir: files.dir });
  await hooks["experimental.chat.messages.transform"]({}, history(session));
  await files.enrolled([]);
  const output = history(session);
  await hooks["experimental.chat.messages.transform"]({}, output);
  assert.equal(output.messages[0].parts[0].text, "MC_VIEW");
  await bridge.idle();
});

test("a new module instance is admitted once more", async (t) => {
  const module = await fakeModule(t);
  const session = sessionId("restart");
  const files = await dataDir(t, { url: module.url, sessions: { [session]: {} } });
  const disposed = [];
  let loads = 0;
  const { hooks, bridge } = plugin({ dir: files.dir, loadMagicContext: async () => {
    const id = ++loads;
    return adapter({ dispose: async () => { disposed.push(id); } });
  } });
  const admits = () => module.requests.filter((r) => r.path === "/bridge/v2/user/admit").length;
  await hooks["experimental.chat.messages.transform"]({}, history(session));
  await hooks["experimental.chat.messages.transform"]({}, history(session));
  assert.equal(admits(), 1);
  await files.endpoint({ version: 1, url: module.url, secret: SECRET, module_instance: "instance-2" });
  await hooks["experimental.chat.messages.transform"]({}, history(session));
  await hooks["experimental.chat.messages.transform"]({}, history(session));
  assert.equal(admits(), 2);
  assert.equal(loads, 2);
  // The replaced lane is disposed in the background.
  for (let i = 0; i < 50 && !disposed.length; i++) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.deepEqual(disposed, [1]);
  await bridge.idle();
});

test("the user entry never reads the launch token and exports one plugin", async (t) => {
  const entry = await import("../user.mjs");
  assert.deepEqual(Object.keys(entry), ["default"]);
  const root = await mkdtemp(join(tmpdir(), "thalamus-user-entry-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const saved = { ...process.env };
  t.after(() => { for (const key of ["THALAMUS_HARNESS_DATA_DIR", "THALAMUS_BRIDGE_TOKEN", "THALAMUS_BRIDGE_TOKEN_FD"]) {
    if (key in saved) process.env[key] = saved[key]; else delete process.env[key];
  } });
  process.env.THALAMUS_HARNESS_DATA_DIR = root;
  // index.mjs refuses a token in the environment and reads the token pipe named
  // by THALAMUS_BRIDGE_TOKEN_FD; the user entry must ignore both.
  process.env.THALAMUS_BRIDGE_TOKEN = "leaked";
  process.env.THALAMUS_BRIDGE_TOKEN_FD = "999998";
  const hooks = await thalamusUser({ directory: PROJECT }, {});
  assert.equal(typeof hooks["experimental.chat.messages.transform"], "function");
  const output = history(sessionId("entry"));
  const before = structuredClone(output);
  await hooks["experimental.chat.messages.transform"]({}, output);
  assert.deepEqual(output, before);
  assert.equal(globalThis[Symbol.for("thalamus.bridge.inheritedToken")]?.has(999998), false);
});
