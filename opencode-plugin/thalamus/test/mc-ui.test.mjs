import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createUiController, commandHooks, COMMANDS, RPCS, renderRead } from "../mc-ui/controller.mjs";
import { moduleUiTransport, readLines } from "../mc-ui/transport.mjs";
import { startUiIpc, discoverUi, ipcCall, nativeActions, nativeReceipt } from "../mc-ui/ipc.mjs";
import { displayNative, installTui } from "../mc-ui/tui.mjs";

const target = () => ({ session: "session-1", scope_epoch: 7, project_generation: 1, lineage_generation: 1 });
const read = (model = "sidebar", state = "available", value = { count: 0, ttl: -1, schema: null }) => ({ model, read: {
  schema_version: "1", provenance: { authority: "mc", source: "fake", project_generation: 1 },
  generation: 1, as_of_ms: 1000, state, ...(state === "available" ? { value } : { reason: state, last_known: value }),
} });
const event = (overrides = {}) => ({ schema_version: "1", event_id: "event-1", sequence: 1, target: target(), kind: "terminal", title: "Embedding", text: "UI_RESULT_ONLY", level: "info", currentness: { policy: "current_until_withdrawn", notice_id: "notice-1" }, ...overrides });
const caps = () => ({ schema_version: "1", ui_capabilities: Object.fromEntries([...COMMANDS.map((n) => `command/${n}`), ...RPCS.map((n) => `opencode.rpc/${n}`)].map((n) => [n, { support: "supported" }])), release: { version: "fake-1", features: ["reads", "flush"], footer: "Fake only" } });
const SESSION_FOLDER = "/host/launch-1/work";
function fake() {
  // The binding names the plan's project; OpenCode serves the session from the host's
  // private session folder, which is a different directory.
  const state = { binding: { harness: "opencode", project_root: "/plan/project", target: target() }, calls: [], acks: [], shows: [], intents: [], reads: 0 };
  const transport = {
    binding: async () => structuredClone(state.binding),
    ack: async (_session, ack) => { state.acks.push(ack); },
    request: async (_binding, operation, params, commandId) => {
      state.calls.push({ operation, params, commandId });
      if (operation === "mc.ui_capabilities") return { kind: "capabilities", value: caps() };
      if (operation.startsWith("mc.read_")) return { kind: "read", value: read(operation.slice(8), "available", { count: 0, sentinel: "UI_RESULT_ONLY" }) };
      if (operation === "mc.flush") return { kind: "admission", value: { result: "completed", value: { pending: { count: 3, tag_ids: ["a", "b", "c"] }, job_id: "flush-1", obligations: ["materialize", "history_refresh", "system_refresh"] } } };
      if (operation === "mc.flush_handoff") return { kind: "admission", value: { result: "completed", value: { handed_off: true } } };
      if (operation === "mc.job_read") return { kind: "job", value: { schema_version: "1", session: "session-1", job_id: "flush-1", operation: "mc.flush", state: state.reads++ ? { state: "drained", count: 2 } : { state: "armed" } } };
      return { kind: "admission", value: { result: "accepted", command_id: commandId, job_id: "job-embed" } };
    },
  };
  const nativeClient = { session: { get: async ({ path }) => ({ data: path.id === "session-1" ? { directory: SESSION_FOLDER } : undefined }) } };
  const controller = createUiController({ transport, nativeClient, sessionDirectory: SESSION_FOLDER, present: async (notice) => { state.shows.push(notice); return "shown"; }, journal: async (intent) => state.intents.push(intent), pause: async () => {} });
  return { state, transport, nativeClient, controller };
}

test("seven UI commands stop before any model request or history write", async () => {
  const f = fake();
  const hooks = commandHooks(f.controller);
  const config = {};
  await hooks.config(config);
  assert.deepEqual(Object.keys(config.command), COMMANDS);
  const history = [];
  const provider = [];
  async function hostCommand(command, args = "") {
    const output = { parts: [{ type: "text", text: `/${command} ${args}` }] };
    await hooks["command.execute.before"]({ sessionID: "session-1", command, arguments: args }, output);
    // After the awaited pre-execution hook resolves, OpenCode inserts the
    // command's parts into history and sends that history to the model provider.
    history.push(...output.parts);
    provider.push(JSON.stringify(history));
  }
  for (const name of COMMANDS) await hostCommand(name).catch(() => {});
  await f.controller.idle();
  assert.equal(provider.length, 0, "UI command reached the model prompt path");
  history.push({ type: "text", text: "GENUINE_NEXT_PROMPT" });
  provider.push(JSON.stringify(history));
  assert.equal(provider.length, 1);
  assert(!provider[0].includes("UI_RESULT_ONLY"));
  assert(!provider[0].includes("/ctx-"), "command text reached model history");
  assert(f.state.shows.some((n) => n.text.includes("UI_RESULT_ONLY")), "control did not reach native UI");
});

test("ack waits for native presentation", async () => {
  const f = fake();
  let release;
  let entered;
  const entry = new Promise((r) => { entered = r; });
  const controller = createUiController({ transport: f.transport, nativeClient: f.nativeClient, sessionDirectory: SESSION_FOLDER, present: async () => { entered(); await new Promise((r) => { release = r; }); return "shown"; } });
  await controller.resolve("session-1");
  const pending = controller.consume({ kind: "event", value: event() });
  await entry;
  assert.equal(f.state.acks.length, 0, "socket receipt acknowledged presentation");
  release();
  await pending;
  assert.deepEqual(f.state.acks, [{ event_id: "event-1", sequence: 1, outcome: "shown" }]);
});

test("completion replay is visible exactly once even after a lost ack", async () => {
  const f = fake();
  await f.controller.resolve("session-1");
  let fail = true;
  f.transport.ack = async (_s, ack) => { if (fail) { fail = false; throw Error("ack lost"); } f.state.acks.push(ack); };
  await assert.rejects(f.controller.consume({ kind: "event", value: event() }), /ack lost/);
  assert.equal(f.controller.snapshot().after, 0);
  await f.controller.consume({ kind: "event", value: event() });
  assert.equal(f.state.shows.length, 1);
  assert.equal(f.controller.snapshot().after, 1);
});

test("old epoch and withdrawn completions are suppressed never shown", async () => {
  const f = fake();
  await f.controller.resolve("session-1");
  await f.controller.consume({ kind: "event", value: event({ target: { ...target(), scope_epoch: 6 } }) });
  await f.controller.consume({ kind: "event", value: event({ event_id: "withdrawn", sequence: 2, kind: "withdrawn" }) });
  assert.equal(f.state.shows.length, 0, "stale epoch event shown");
  assert(f.state.acks.every((a) => a.outcome === "suppressed"));
});

test("native failure is typed and never acknowledged or silently text-fallbacked", async () => {
  const f = fake();
  const controller = createUiController({ transport: f.transport, nativeClient: f.nativeClient, sessionDirectory: SESSION_FOLDER, present: async () => { throw Error("native renderer broken"); } });
  await controller.resolve("session-1");
  await assert.rejects(controller.consume({ kind: "event", value: event() }), { code: "ui_notice_unsupported" });
  assert.equal(f.state.acks.length, 0);
  assert.equal(controller.snapshot().after, 0);
  assert.match(controller.snapshot().lastFailure.message, /renderer broken/);
});

test("flush reports pending then only the job drained count", async () => {
  const f = fake();
  await f.controller.execute("session-1", "ctx-flush");
  await f.controller.idle();
  assert.match(f.state.shows[0].text, /^flush queued: 3 pending$/);
  assert.match(f.state.shows[1].text, /^flush drained: 2$/);
  assert.equal(f.state.shows.length, 2);
  assert(!f.state.shows[0].text.includes("flushed"), "synchronous flush claimed done");
  assert.deepEqual(f.state.calls.filter((c) => c.operation.includes("flush")).map((c) => c.operation), ["mc.flush", "mc.flush_handoff"]);
  assert.deepEqual(f.state.calls.find((c) => c.operation === "mc.flush_handoff").params, { job_id: "flush-1", obligations: ["materialize", "history_refresh", "system_refresh"] });
  assert.equal(f.state.intents.length, 2, "mutation IDs not persisted before both handoffs");
});

test("gap commands refuse by name without reporting started", async () => {
  const f = fake();
  for (const name of ["recomp", "dream", "wrapup"]) {
    await assert.rejects(f.controller.execute("session-1", `ctx-${name}`), { code: "unsupported_ui_capability" });
    await assert.rejects(f.controller.rpc(name, { sessionId: "session-1" }), { code: "unsupported_ui_capability" });
  }
  assert.equal(f.state.calls.filter((c) => /mc\.(recomp|dream|wrapup)/.test(c.operation)).length, 0);
  assert.equal(f.state.shows.length, 0);
  const gaps = f.controller.controls().filter((c) => ["ctx-recomp", "ctx-dream", "ctx-wrapup"].includes(c.name));
  assert(gaps.every((c) => !c.enabled && c.reason.length > 0));
  for (const name of RPCS.filter((n) => n.startsWith("debug."))) await assert.rejects(f.controller.rpc(name), { code: "unsupported_ui_capability" });
});


test("read states provenance and sentinels remain visibly distinct", () => {
  const states = ["available", "unknown", "disabled", "paused", "error"];
  const texts = states.map((state) => renderRead(read("status", state)));
  assert.equal(new Set(texts).size, 5);
  assert.match(texts[0], /"count": 0/);
  assert.match(texts[0], /"ttl": -1/);
  assert.match(texts[0], /"schema": null/);
  assert.match(renderRead(read(), true), /STALE last-known/);
  const mirror = read(); mirror.read.provenance.authority = "host_mirror";
  assert.match(renderRead(mirror), /authority=host_mirror/);
});

test("RPC grammar routing and all fifteen names are deliberate", async () => {
  assert.equal(RPCS.length, 15);
  const f = fake();
  for (const params of [{ messagesToKeep: 0 }, { messagesToKeep: "20" }, { messagesToKeep: 1.5 }]) await assert.rejects(f.controller.rpc("wrapup", { sessionId: "session-1", ...params }), { code: "invalid_arguments" });
  await assert.rejects(f.controller.rpc("embed", { sessionId: "session-1", action: "typo" }), { code: "invalid_arguments" });
  await assert.rejects(f.controller.rpc("sidebar-snapshot", { sessionId: "session-1", directory: "/other" }), { code: "scope_stale" });
  await assert.rejects(f.controller.rpc("sidebar-snapshot", { sessionId: "session-1", directory: "/plan/project" }), { code: "scope_stale" });
  assert.equal(f.state.calls.length, 0);
  assert.deepEqual(await f.controller.rpc("session-owner", { sessionId: "absent" }), { owned: false });
  assert.equal((await f.controller.rpc("compartment-count", { sessionId: "session-1" })).count, 0);
  assert.equal((await f.controller.rpc("toast-duration")).duration, 5000);
  assert.equal((await f.controller.rpc("get-announcement")).release.version, "fake-1");
  await assert.rejects(f.controller.rpc("mark-announced"), /shared seen-version state unavailable/);
});

test("source-bound rescore confirmation is invalid after an epoch or lineage change", async () => {
  const f = fake();
  const original = f.transport.request;
  const token = { token: "opaque", target: target(), source_generation: 9, compartment_ids: ["c-1"], protected_tail_id: "m-20", expires_at_ms: Date.now() + 60000 };
  f.transport.request = async (...args) => args[1] === "mc.rescore" && args[2].action === "preview" ? { kind: "admission", value: { result: "completed", value: { snapshot_id: "snap-1", confirmation: token } } } : original(...args);
  await f.controller.execute("session-1", "ctx-rescore");
  f.state.binding.target.lineage_generation++;
  await assert.rejects(f.controller.execute("session-1", "ctx-rescore", "confirm snap-1"), { code: "scope_stale" });
  assert.equal(f.state.calls.filter((c) => c.operation === "mc.rescore").length, 0);
});

test("module gap resync announces missing outcomes without inventing completion", async () => {
  const f = fake();
  await f.controller.resolve("session-1");
  await f.controller.consume({ kind: "resync", value: { announcement: "Cursor gap", canonical: [{ schema_version: "1", response: { kind: "read", value: read() } }] } });
  assert.equal(f.state.acks.length, 0);
  assert.match(f.state.shows[0].text, /missing completions are unknown/);
  assert.equal(f.controller.snapshot().stale, true);
});

test("HTTP module transport authenticates binding request push resume and ack", async (t) => {
  const requests = [];
  const binding = { harness: "opencode", project_root: "/native/project", target: target() };
  const server = createServer(async (req, res) => {
    const chunks = []; for await (const chunk of req) chunks.push(chunk);
    const data = chunks.length ? JSON.parse(Buffer.concat(chunks)) : undefined;
    requests.push({ url: req.url, headers: req.headers, data });
    res.setHeader("Content-Type", req.url.endsWith("events") ? "application/x-ndjson" : "application/json");
    if (req.url.endsWith("binding")) res.end(JSON.stringify(binding));
    else if (req.url.endsWith("request")) res.end(JSON.stringify({ schema_version: "1", request_id: data.request.request_id, command_id: data.request.command_id, response: { kind: "read", value: read() } }));
    else if (req.url.endsWith("ack")) res.end(JSON.stringify({ acknowledged: data.event_id }));
    else res.end(JSON.stringify({ kind: "event", value: event() }) + "\n");
  });
  server.listen(0, "127.0.0.1"); await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const transport = moduleUiTransport({ origin: `http://127.0.0.1:${server.address().port}`, token: "launch-secret" });
  const bound = await transport.binding("session-1");
  await transport.request(bound, "mc.read_sidebar");
  for await (const push of transport.events("session-1", 12, new AbortController().signal)) assert.equal(push.value.event_id, "event-1");
  await transport.ack("session-1", { event_id: "event-1", sequence: 1, outcome: "shown" });
  assert(requests.every((r) => r.headers.authorization === "Bearer launch-secret" && r.headers["x-thalamus-session"] === "session-1"));
  assert.equal(requests.find((r) => r.url.endsWith("events")).headers["x-ui-after-sequence"], "12");
  assert.deepEqual(requests[1].data.request.target, binding.target);
  assert(requests.every((r) => !r.url.includes("secret")));
});

test("push framing rejects oversized and truncated lines", async () => {
  const body = (value) => new Response(value).body;
  await assert.rejects(async () => { for await (const _ of readLines(body("x".repeat(1024 * 1024)), new AbortController().signal)) {} }, /exceeds/);
  await assert.rejects(async () => { for await (const _ of readLines(body('{"kind":"heartbeat"}'), new AbortController().signal)) {} }, /Unterminated/);
});

test("bridge IPC separates attached native receipt from headless text and failures", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "thalamus-mc-ui-test-"));
  const fallback = [];
  const f = fake();
  const ipc = await startUiIpc({ root, dispatch: f.controller.rpc, text: async (n) => { fallback.push(n.text); return "shown"; } });
  t.after(async () => { await ipc.close(); await rm(root, { recursive: true, force: true }); });
  const endpoint = JSON.parse(await readFile(ipc.file, "utf8"));
  assert.equal((await stat(root)).mode & 0o777, 0o700);
  assert.equal((await stat(ipc.file)).mode & 0o777, 0o600);
  assert.equal((await discoverUi("session-1", root)).launch, endpoint.launch);
  await assert.rejects(ipcCall({ ...endpoint, token: "wrong" }, "toast-duration"), { code: "not_admitted" });
  const notice = { action: "flush", title: "Flush", text: "pending", target: target() };
  assert.equal(await ipc.present(notice), "shown");
  assert.equal(fallback.length, 1);
  const abort = new AbortController();
  const actions = nativeActions(endpoint, "session-1", abort.signal);
  assert.equal((await actions.next()).value.kind, "heartbeat");
  let settled = false;
  const presentation = ipc.present(notice).finally(() => { settled = true; });
  const action = (await actions.next()).value.value;
  assert.equal(settled, false, "native action queue counted as shown");
  await nativeReceipt(endpoint, "session-1", action.id, "shown");
  assert.equal(await presentation, "shown");
  const failed = ipc.present(notice);
  const rejection = assert.rejects(failed, /renderer failed/);
  const next = (await actions.next()).value.value;
  await nativeReceipt(endpoint, "session-1", next.id, undefined, Error("renderer failed"));
  await rejection;
  assert.equal(fallback.length, 1, "native failure silently fell back to text");
  abort.abort();
  await actions.return();
});

test("public native dialogs propagate failures and disabled TUI installs nothing", async () => {
  let rendered;
  const api = { ui: { DialogAlert: (props) => { rendered = props; return "native dialog"; }, dialog: { replace: (render) => render() } } };
  assert.equal(await displayNative(api, { action: "show-status", title: "MC", text: "unknown" }), "shown");
  assert.equal(rendered.message, "unknown");
  api.ui.dialog.replace = () => { throw Error("render refused"); };
  await assert.rejects(displayNative(api, { action: "embed", title: "MC", text: "paused" }), /render refused/);
  await installTui({}, { enabled: false });
});


test("push connects initially and reconnects from last acknowledged sequence", async () => {
  const f = fake();
  const cursors = [];
  f.transport.events = async function* (_session, after, signal) {
    assert.equal(signal.aborted, false, "binding bootstrap aborted the initial stream");
    cursors.push(after);
    yield { kind: "heartbeat" };
    yield { kind: "event", value: event() };
    if (cursors.length === 2) f.controller.close();
  };
  await f.controller.connect("session-1");
  await f.controller.idle();
  assert.deepEqual(cursors, [0, 1]);
  assert.equal(f.state.shows.filter((n) => n.text === "UI_RESULT_ONLY").length, 1);
});


test("ambiguous UI mutation reconciles its durable command ID without resending", async () => {
  const f = fake();
  const original = f.transport.request;
  let admitted;
  f.transport.request = async (bound, operation, params, id) => {
    if (operation === "mc.embed") { admitted = id; const error = Error("reply lost"); error.source = "relay"; error.code = "outcome_unknown"; throw error; }
    if (operation === "mc.job_read") {
      assert.deepEqual(params, { command_id: admitted });
      assert.equal(f.state.intents.length, 1);
      return { kind: "job", value: { command_id: admitted, job_id: "recovered-job" } };
    }
    return original(bound, operation, params, id);
  };
  const result = await f.controller.execute("session-1", "ctx-embed", "start");
  assert.equal(result.result, "accepted");
  assert.equal(result.job_id, "recovered-job");
  assert.equal(f.state.intents[0].command_id, admitted);
});

test("flush off mode and superseded jobs never claim drained", async () => {
  const f = fake();
  const original = f.transport.request;
  f.transport.request = async (...args) => args[1] === "mc.flush" ? { kind: "admission", value: { result: "no_op", reason: "Compaction off" } } : original(...args);
  await f.controller.execute("session-1", "ctx-flush");
  assert.match(f.state.shows[0].text, /Compaction off/);
  assert(!f.state.calls.some((c) => c.operation === "mc.flush_handoff"));
  f.transport.request = async (...args) => args[1] === "mc.job_read" ? { kind: "job", value: { session: "session-1", job_id: "flush-1", operation: "mc.flush", state: { state: "superseded" } } } : original(...args);
  await f.controller.execute("session-1", "ctx-flush");
  await f.controller.idle();
  assert.match(f.state.shows.at(-1).text, /flush superseded; no drained count claimed/);
});

test("current rescore confirmation forwards the opaque MC token exactly once", async () => {
  const f = fake();
  const original = f.transport.request;
  const token = { token: "opaque", target: target(), source_generation: 9, compartment_ids: ["c-1"], protected_tail_id: "m-20", expires_at_ms: Date.now() + 60000 };
  f.transport.request = async (...args) => args[1] === "mc.rescore" && args[2].action === "preview" ? { kind: "admission", value: { result: "completed", value: { snapshot_id: "snap-1", confirmation: token } } } : original(...args);
  await f.controller.execute("session-1", "ctx-rescore");
  await f.controller.execute("session-1", "ctx-rescore", "confirm snap-1");
  assert.deepEqual(f.state.calls.find((c) => c.operation === "mc.rescore").params.confirmation, token);
  await assert.rejects(f.controller.execute("session-1", "ctx-rescore", "confirm snap-1"), { code: "scope_stale" });
});

test("a session is resolved against the host's session folder, never the admitted project", async () => {
  const f = fake();
  assert.equal((await f.controller.resolve("session-1")).project_root, "/plan/project");
  assert.deepEqual(await f.controller.rpc("session-owner", { sessionId: "session-1" }), { owned: true, directory: "/plan/project", target: target() });
  for (const sessionDirectory of ["/plan/project", undefined]) {
    const controller = createUiController({ transport: f.transport, nativeClient: f.nativeClient, sessionDirectory, present: async () => "shown" });
    await assert.rejects(controller.resolve("session-1"), { code: "scope_stale" });
  }
  assert.equal(f.state.calls.length, 0);
});
