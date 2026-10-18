import test from "node:test";
import assert from "node:assert/strict";
import { createBridge } from "../bridge.mjs";
import { advanceMarker, MAGIC_CONTEXT_REV, MC_CONSUMES_UNOBSERVED_TOOLS } from "../mc-marker.mjs";
import { createHostFacts } from "../mc-host-facts.mjs";
import { createMaterialTracker, requestMaterial } from "../mc-material.mjs";
import { STOCK_TITLE_PROMPT } from "../mc-title.mjs";
import { createHash } from "node:crypto";
import { magicContextLane, loadPinnedAdapter, STEP_WATCHDOG_MS } from "../magic-context.mjs";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fakeModule, envFor, history } from "./helpers.mjs";
import { bridgeTransport } from "../mc-relay.mjs";
import { createServer } from "node:http";
import { once } from "node:events";

const binding = {
  enabled: true, session: "ses_test", harness: "opencode", project_root: "/scratch/project",
  host_runner: "/scratch/host-runner.js", storage_dir: "/scratch/mc", config_path: "/scratch/mc.jsonc",
  subc: { connection_file: "/scratch/subc-connection.json" },
  serializer_profile: "opencode-aisdk", observation: "answer",
};
function adapter(overrides = {}) {
  return {
    isFallbackAdmissible: () => ({ admissible: false, reason: "fit_unproven" }),
    recordProviderUsage: () => {},
    onSessionDeleted: async () => {},
    recordHostFact: async (fact) => ({ accepted: true, ...(fact.kind === "system_prompt" ? { system: fact.system } : {}) }),
    receipt: () => undefined,
    advanceNativeMarker: async () => ({ kind: "deferred", reason: "no-pending-target" }),
    ...overrides,
    async run(input) {
      const result = await (overrides.run ?? (async ({ messages }) => ({ messages: structuredClone(messages), kind: "ordinary" })))(input);
      return { ...result, receipt: result.receipt ?? appliedReceipt() };
    },
  };
}
async function service(t) {
  const module = await fakeModule((req) => req.url === "/bridge/v2/admit" ? { decision: "prepare", magic_context: binding } : {});
  t.after(() => module.close());
  return module;
}
const transform = async (bridge, output = history()) => {
  const sessionID = output.messages[0]?.info?.sessionID;
  await bridge.hooks["experimental.chat.system.transform"]({ sessionID, model: factModel }, { system: ["fixture system"] });
  return bridge.hooks["experimental.chat.messages.transform"]({}, output);
};

test("Magic Context off never loads the adapter and preserves today's history", async (t) => {
  const module = await fakeModule();
  t.after(() => module.close());
  const b = createBridge({ env: envFor(module.url), loadMagicContext: () => { throw Error("must not load"); } });
  for (const order of ["stock", "system-first"]) {
    const output = history();
    const expected = structuredClone(output);
    const system = { system: ["off system"] };
    if (order === "stock") await b.hooks["experimental.chat.messages.transform"]({}, output);
    await b.hooks["experimental.chat.system.transform"]({ sessionID: "ses_test", model: factModel }, system);
    if (order === "system-first") await b.hooks["experimental.chat.messages.transform"]({}, output);
    await b.hooks["chat.params"]({ sessionID: "ses_test", agent: "build", model: factModel }, {});
    assert.deepEqual(output, expected);
    assert.deepEqual(system.system, ["off system"]);
  }
  assert(!module.requests.some((r) => r.path.includes("magic-context")));
});

test("Magic Context preparation cannot send until adapter readiness is acknowledged", async (t) => {
  const module = await service(t);
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => { throw Error("missing seams"); } });
  await assert.rejects(transform(b), { code: "THALAMUS_MODEL_SEND_REFUSED" });
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/hook").length, 0);
  assert.equal(module.requests.find((r) => r.path.endsWith("/ready")).body.ready, false);
});

test("an unavailable outcome replays identically through a fresh bridge using the adapter store", async (t) => {
  const module = await service(t);
  const outcomes = new Map();
  let available = false;
  let callbacks = 0;
  const fake = adapter({
    async run({ messages }) {
      const id = messages[0].info.id;
      if (!outcomes.has(id)) {
        outcomes.set(id, available ? { ops: [{ op: "append", text: "tag" }] } : { unavailable: true });
        // Magic Context commits the outcome before observers see it; the module stores no copy.
        await onOutcome(id, "pre_user", outcomes.get(id));
      }
      const view = structuredClone(messages);
      if (!outcomes.get(id).unavailable) view[0].parts[0].text += "tag";
      return { messages: view, kind: "ordinary" };
    },
  });
  async function onOutcome(id, _subject, outcome) {
    assert.deepEqual(outcomes.get(id), outcome);
    callbacks++;
  }
  const make = () => createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => fake });
  const first = history();
  const b = make();
  await transform(b, first);
  available = true;
  const second = history();
  await transform(b, second);
  await b.idle();
  const restarted = history();
  const fresh = make();
  await transform(fresh, restarted);
  await fresh.idle();
  assert.deepEqual(first, second);
  assert.deepEqual(second, restarted);
  assert.equal(callbacks, 1);
});

test("MC commit acknowledgement fences the provider send", async (t) => {
  const module = await service(t);
  let commit;
  let entered;
  const started = new Promise((resolve) => { entered = resolve; });
  const held = new Promise((resolve) => { commit = resolve; });
  t.after(() => commit());
  let durable = false;
  let sent = 0;
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    async run({ sessionId, messages, kind }) {
      assert.equal(sessionId, "ses_test");
      assert.equal(kind, "model");
      entered();
      await held;
      durable = true;
      const view = structuredClone(messages);
      view[0].parts[0].text = "MC_TRANSFORM";
      return { messages: view, kind: "ordinary" };
    },
  }) });
  const output = history();
  const pending = transform(b, output).then(() => { sent++; });
  await started;
  await new Promise(setImmediate);
  assert.equal(sent, 0, "provider send escaped before MC's commit acknowledgement");
  assert.equal(output.messages[0].parts[0].text, "PRIVATE_HISTORY");
  commit();
  await pending;
  assert.equal(durable, true);
  assert.equal(sent, 1);
  assert.equal(output.messages[0].parts[0].text, "MC_TRANSFORM");
  await b.idle();
});

test("refused Magic Context fallback blocks the provider send", async (t) => {
  const module = await service(t);
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    run: async () => { throw Error("MC stopped"); },
    // Diagnostic data on a refusal cannot authorize sending its attached fallback messages.
    isFallbackAdmissible: () => ({ admissible: false, reason: "covered_range_changed", view: history().messages }),
  }) });
  let sent = 0;
  await assert.rejects(async () => { await transform(b); sent++; }, { code: "THALAMUS_MODEL_SEND_REFUSED" });
  assert.equal(sent, 0, "refused fallback reached the provider");
  await b.idle();
});

test("admissible fallback serves exactly MC's view, never unmanaged history", async () => {
  const view = history().messages;
  view[0].parts[0].text = "MC_LAST_VIEW";
  const lane = magicContextLane(adapter({ run: async () => { throw Error("MC stopped"); }, isFallbackAdmissible: () => ({ admissible: true, view }) }));
  const result = await lane.transform({ kind: "ordinary", messages: history().messages });
  assert.strictEqual(result.view, view);
  assert.equal(result.lastFailure, "magic_context_step_failed");
});

test("MC relay fail-closed refusals cannot reopen an otherwise admissible fallback", async () => {
  for (const error of [
    Object.assign(Error("Magic Context relay refused"), { code: "EMERGENCY_FAIL_CLOSED" }),
    ...["relay_unavailable", "session_scope_missing", "deadline", "aborted"].map((code) => ({ source: "relay", code })),
  ]) {
    let fallback = 0;
    const lane = magicContextLane(adapter({
      run: async () => { throw error; },
      isFallbackAdmissible: () => { fallback++; return { admissible: true, view: history().messages }; },
    }));
    await assert.rejects(lane.transform({ session: "ses_test", messages: history().messages }), (received) => received === error);
    assert.equal(fallback, 0);
  }
});

test("outer watchdog expires through MC fallback without guessing pass kind", async () => {
  assert.equal(STEP_WATCHDOG_MS, 30_000);
  let calls = 0;
  let fallback = 0;
  let entered = 0;
  const lane = magicContextLane(adapter({
    run: async ({ kind }) => { assert.equal(kind, "model"); entered++; return new Promise(() => {}); },
    isFallbackAdmissible: () => { fallback++; return { admissible: false, reason: "fit_unproven" }; },
  }), { now: () => calls++ === 0 ? 0 : 30_000 });
  await assert.rejects(lane.transform({ session: "ses_test", messages: history().messages }), { code: "magic_context_fallback_refused", kind: "unknown" });
  assert.equal(fallback, 1);
  assert.equal(entered, 1);
});

test("usage evidence is passed to MC with the exact sent prefix model and envelope", () => {
  const evidence = { messages: history().messages, model: "probe/probe", envelope: "provider-request-envelope", inputTokens: 47 };
  let received;
  let session;
  const lane = magicContextLane(adapter({ recordProviderUsage: (sessionId, value) => { session = sessionId; received = value; } }));
  lane.recordProviderUsage("ses_test", evidence);
  assert.equal(session, "ses_test");
  assert.strictEqual(received, evidence);
});

test("bridge publishes MC's frozen replay unchanged on later steps", async (t) => {
  const module = await service(t);
  const frozen = { info: { sessionID: "ses_test", id: "msg_test" }, parts: [{ type: "text", text: "FROZEN_MC_TAG PRIVATE_HISTORY" }] };
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    run: async ({ messages }) => ({ messages: [structuredClone(frozen), ...structuredClone(messages.slice(1))], kind: "ordinary" }),
  }) });
  const first = history();
  await transform(b, first);
  assert.deepEqual(first.messages[0], frozen);
  const second = history();
  second.messages.push({ info: { sessionID: "ses_test", id: "msg_tail" }, parts: [{ type: "text", text: "NEW_TAIL" }] });
  await transform(b, second);
  assert.deepEqual(second.messages[0], frozen, "bridge changed MC's frozen replay");
  assert.equal(second.messages[1].parts[0].text, "NEW_TAIL");
  await b.idle();
});

test("public constructor gets explicit roots and client but never migration permission", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "thalamus-mc-constructor-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, "host-runner.mjs");
  await writeFile(file, `export async function createBridgeAdapter(options) {
    return { options, run() {}, isFallbackAdmissible() {}, recordProviderUsage() {}, recordHostFact() {}, receipt() {}, advanceNativeMarker() {}, onOutcome() {}, onSessionDeleted() {}, dispose() {} };
  }`);
  const client = { fixture: "OpenCode SDK client" };
  const loaded = await loadPinnedAdapter({ ...binding, host_runner: file }, { openCodeClient: client, settings: { origin: "http://127.0.0.1:1", token: "test" } });
  assert.equal(typeof loaded.options.transport.request, "function");
  const { transport, ...options } = loaded.options;
  assert.deepEqual(options, {
    openCodeClient: client, projectRoot: "/scratch/project", connectionFile: "/scratch/subc-connection.json", storageDir: "/scratch/mc", configPath: "/scratch/mc.jsonc",
  });
  assert(!Object.hasOwn(loaded.options, "allowMigration"));
  await loaded.dispose();
});

test("store version mismatch refuses readiness with a distinct fixed code", async (t) => {
  const module = await service(t);
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => {
    throw Object.assign(Error("diagnostic text is not a protocol"), { code: "store_version_mismatch", found: 95, expected: 100 });
  } });
  await assert.rejects(transform(b), { code: "THALAMUS_MODEL_SEND_REFUSED" });
  const ready = module.requests.find((r) => r.path.endsWith("/ready")).body;
  assert.equal(ready.ready, false);
  assert.equal(ready.last_failure, "store_version_mismatch");
  assert.deepEqual(ready.version_mismatch, { found: 95, expected: 100 });
  assert(!module.requests.some((r) => r.path === "/bridge/v2/hook"));
});

test("OpenCode 1 reply tokens never become exact-request usage evidence", async (t) => {
  const module = await service(t);
  let measurements = 0;
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    recordProviderUsage: () => { measurements++; },
  }) });
  await transform(b);
  const info = { id: "msg_reply", sessionID: "ses_test", parentID: "msg_test", role: "assistant", providerID: "probe", modelID: "probe", time: { created: 1, completed: 2 }, tokens: { input: 19, output: 4, reasoning: 0, cache: { read: 8, write: 3 } } };
  b.hooks.event({ event: { type: "message.updated", properties: { info } } });
  await b.idle();
  assert.equal(measurements, 0, "reply without an exact request witness was recorded as usage");
});

test("MC whole-pass budget refusal preserves kind and asks MC for fallback", async () => {
  const view = history().messages;
  let checked = 0;
  const lane = magicContextLane(adapter({
    run: async () => { throw Object.assign(Error("cancelled by MC"), { code: "step_budget_exceeded", budget_ms: 5_000, kind: "ordinary" }); },
    isFallbackAdmissible: () => { checked++; return { admissible: true, view }; },
  }));
  const result = await lane.transform({ session: "ses_test", messages: history().messages });
  assert.strictEqual(result.view, view);
  assert.equal(result.kind, "ordinary");
  assert.equal(result.lastFailure, "step_budget_exceeded");
  assert.equal(checked, 1);
});

test("post-commit observers are not publication authority", async () => {
  let subscriptions = 0;
  let disposed = 0;
  const view = history().messages;
  const lane = magicContextLane(adapter({
    onOutcome: () => { subscriptions++; return () => {}; },
    run: async () => ({ messages: view, kind: "ordinary" }),
    isFallbackAdmissible: () => { throw Error("a committed result needs no observer mirror"); },
    dispose: async () => { disposed++; },
  }));
  assert.strictEqual((await lane.transform({ session: "ses_test", messages: history().messages })).view, view);
  assert.equal(subscriptions, 0);
  await lane.dispose();
  assert.equal(disposed, 1);
});

test("native host compaction stays unchanged off and is refused while MC owns history", async (t) => {
  const off = createBridge({ env: {}, report: () => {} });
  await off.hooks["experimental.session.compacting"]({ sessionID: "ses_test" });
  const module = await service(t);
  const on = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter() });
  await transform(on);
  await assert.rejects(on.hooks["experimental.session.compacting"]({ sessionID: "ses_test" }), { code: "THALAMUS_MODEL_SEND_REFUSED", retryable: true });
  await on.idle();
});

test("MC inserted heads remain in OpenCode's original messages array", async (t) => {
  const module = await service(t);
  const head = { info: { role: "user" }, parts: [{ type: "text", text: "MC_SYNTHETIC_HEAD", synthetic: true }] };
  const correction = { info: { role: "user" }, parts: [{ type: "text", text: "MC_CORRECTIONS", synthetic: true }] };
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    run: async ({ messages }) => ({ messages: [head, correction, ...messages], kind: "bootstrap" }),
  }) });
  const output = history();
  const original = output.messages;
  const raw = original[0];
  await transform(b, output);
  assert.strictEqual(output.messages, original, "MC view replaced OpenCode's retained array reference");
  assert.deepEqual(original, [head, correction, raw], "MC's inserted synthetic heads were lost");
  await b.idle();
});

async function relayService(t, handle) {
  const calls = [];
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const call = { path: request.url, headers: request.headers, body: Buffer.concat(chunks) };
    calls.push(call);
    await handle(call, response);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.close(); server.closeAllConnections(); });
  const settings = { origin: `http://127.0.0.1:${server.address().port}`, token: "private-test-token" };
  return { calls, settings, transport: bridgeTransport(settings, binding) };
}

function answer(response, body, source = "answer") {
  response.writeHead(200, { "content-type": "application/octet-stream", "x-thalamus-mc-source": source });
  response.end(body);
}

test("MC relay preserves opaque frame bytes and sends one request per page", async (t) => {
  const raw = Buffer.from([255, 0, 123, 32, 125, 10]);
  const service = await relayService(t, (call, response) => answer(response, call.body));
  const deadlineMs = Date.now() + 2000;
  assert.deepEqual(await service.transport.request("not-a-dispatch-key", raw, { deadlineMs }), raw);
  const page = Buffer.from('{ "method": "reply.page", "reply_page_index": 1 }\n');
  assert.deepEqual(await service.transport.request("reply.page", page, { deadlineMs }), page);
  assert.equal(service.calls.length, 2);
  for (const call of service.calls) {
    assert.equal(call.path, "/bridge/v2/mc/request");
    assert.equal(call.headers.authorization, "Bearer private-test-token");
    assert.equal(call.headers["content-type"], "application/octet-stream");
    assert.equal(call.headers["x-thalamus-session"], binding.session);
    assert.equal(call.headers["x-thalamus-project-root"], binding.project_root);
    assert.equal(call.headers["x-thalamus-deadline-ms"], String(deadlineMs));
    assert.match(call.headers["x-thalamus-request-id"], /^[0-9a-f-]{36}$/);
  }
  assert.notEqual(service.calls[0].headers["x-thalamus-request-id"], service.calls[1].headers["x-thalamus-request-id"]);
});

test("MC relay abort sends cancel with original correlation and rejects aborted", async (t) => {
  let entered;
  let cancelled;
  const started = new Promise((resolve) => { entered = resolve; });
  const cancelReceived = new Promise((resolve) => { cancelled = resolve; });
  const service = await relayService(t, (call, response) => {
    if (call.path.endsWith("/cancel")) {
      response.end('{}');
      cancelled();
    } else entered();
  });
  const abort = new AbortController();
  const pending = service.transport.request("session.status", Buffer.from("{}"), { deadlineMs: Date.now() + 2000, signal: abort.signal });
  await started;
  abort.abort();
  await assert.rejects(pending, { source: "relay", code: "aborted" });
  await Promise.race([cancelReceived, new Promise((_, reject) => {
    const timer = setTimeout(() => reject(Error("cancel never arrived")), 500);
    cancelReceived.finally(() => clearTimeout(timer));
  })]);
  assert.equal(service.calls.length, 2);
  assert.equal(service.calls[0].headers["x-thalamus-request-id"], service.calls[1].headers["x-thalamus-request-id"]);
  assert.equal(service.calls[1].headers["x-thalamus-session"], binding.session);
});

test("MC relay deadline rejects a late answer without retry or publication", async (t) => {
  let release;
  let entered;
  const started = new Promise((resolve) => { entered = resolve; });
  const service = await relayService(t, (call, response) => {
    if (call.path.endsWith("/cancel")) return response.end('{}');
    release = () => answer(response, Buffer.from('{"late":true}'));
    entered();
  });
  let applied = 0;
  const pending = service.transport.request("slow", Buffer.from("{}"), { deadlineMs: Date.now() + 80 }).then(() => { applied++; });
  await started;
  await assert.rejects(pending, { source: "relay", code: "deadline" });
  release();
  await new Promise(setImmediate);
  assert.equal(applied, 0);
  assert.equal(service.calls.filter((call) => call.path.endsWith("/request")).length, 1);
});

test("MC relay JSON refusals remain relay errors and MC Error frames remain module errors", async (t) => {
  let reply;
  const service = await relayService(t, (_call, response) => reply(response));
  for (const code of ["relay_unavailable", "session_scope_missing", "deadline", "aborted"]) {
    reply = (response) => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ source: "relay", code }));
    };
    await assert.rejects(service.transport.request("status", Buffer.from("{}"), { deadlineMs: Date.now() + 2000 }), { source: "relay", code });
  }
  const error = { code: "host_lane_scope_missing", message: "MC original", details: { root: "/original" } };
  reply = (response) => answer(response, Buffer.from(JSON.stringify(error)), "module");
  await assert.rejects(service.transport.request("status", Buffer.from("{}"), { deadlineMs: Date.now() + 2000 }), { ...error, source: "module" });
  reply = (response) => answer(response, Buffer.from('{ "code": "deadline" }\n'), "module");
  await assert.rejects(service.transport.request("status", Buffer.from("{}"), { deadlineMs: Date.now() + 2000 }), { code: "deadline", source: "module" });
  assert.equal(service.calls.length, 6);
});

test("MC relay invalid HTTP replies and network errors fail unavailable without retry", async (t) => {
  let reply;
  const service = await relayService(t, (_call, response) => reply(response));
  for (const [status, headers, body] of [
    [503, {}, "down"], [200, { "content-type": "application/octet-stream" }, "{}"],
    [200, { "content-type": "application/json" }, '{"source":"relay","code":"unknown"}'],
    [200, { "content-type": "application/json" }, "garbage"],
    [200, { "content-type": "application/octet-stream", "x-thalamus-mc-source": "module" }, '{}'],
  ]) {
    reply = (response) => { response.writeHead(status, headers); response.end(body); };
    await assert.rejects(service.transport.request("status", Buffer.from("{}"), { deadlineMs: Date.now() + 2000 }), { source: "relay", code: "relay_unavailable" });
  }
  assert.equal(service.calls.length, 5);
  const offline = bridgeTransport({ ...service.settings, origin: "http://127.0.0.1:1" }, binding);
  await assert.rejects(offline.request("status", Buffer.from("{}"), { deadlineMs: Date.now() + 2000 }), { source: "relay", code: "relay_unavailable" });
});

test("MC bridge always injects relay and never opens a direct connection on refusal", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "thalamus-mc-no-direct-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, "host-runner.mjs");
  await writeFile(file, `export async function createBridgeAdapter(options) {
    if (!options.transport) throw Error("direct ck-mc connection attempted");
    return { run: () => options.transport.request("status", Buffer.from("{}"), {deadlineMs: Date.now()+2000}),
      isFallbackAdmissible() { return {admissible:false}; }, recordProviderUsage() {}, recordHostFact() {}, receipt() {}, advanceNativeMarker() {}, onOutcome() {}, onSessionDeleted() {}, dispose() {} };
  }`);
  const service = await relayService(t, (_call, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.end('{"source":"relay","code":"relay_unavailable"}');
  });
  const loaded = await loadPinnedAdapter({ ...binding, host_runner: file }, { settings: service.settings });
  await assert.rejects(loaded.run(), { source: "relay", code: "relay_unavailable" });
  assert.equal(service.calls.length, 1);
});

const appliedReceipt = () => ({ request_id: "request-current", delivery: "pending", lineage_id: "lineage-current", served_through_ordinal: 0, unserved_subjects: [], last_applied: { compaction_id: "compaction-current", version: 3, range: { from: 1, to: 4 } }, coverage: { end_mid: "msg_test", ordinal: 2 } });
const markerInputs = () => ({ messages: history().messages, model: "probe/probe", contextWindow: 32000, material: { system: ["actual system"], tools: [], unobserved_tools: [] } });

test("native marker requires a durable applied covering receipt", async () => {
  assert.equal(MAGIC_CONTEXT_REV, "f76234b8b362d3f1ee10850f754020ab991d62e9");
  // MC at this revision bounds unobserved tools from attributed provider usage.
  assert.equal(MC_CONSUMES_UNOBSERVED_TOOLS, true);
  let calls = 0;
  let current;
  const fake = adapter({ receipt: () => current, advanceNativeMarker: async () => { calls++; return { kind: "applied" }; } });
  for (const change of [
    (r) => { delete r.last_applied; },
    (r) => { delete r.coverage; },
    (r) => { r.last_not_applied = { reason: "late" }; },
  ]) {
    current = appliedReceipt(); change(current);
    assert.equal((await advanceMarker(fake, "ses_test", current, markerInputs())).kind, "deferred");
  }
  const receipt = appliedReceipt();
  current = undefined;
  assert.equal((await advanceMarker(fake, "ses_test", receipt, markerInputs())).kind, "deferred");
  current = { ...receipt, request_id: "superseded" };
  assert.equal((await advanceMarker(fake, "ses_test", receipt, markerInputs())).kind, "deferred");
  assert.equal(calls, 0, "marker advanced without a durable applied covering receipt");
});

test("native marker uses pending applied receipt and all current fit inputs without completion", async () => {
  const receipt = appliedReceipt();
  const inputs = markerInputs();
  let seen;
  const fake = adapter({ receipt: () => receipt, advanceNativeMarker: async (...args) => { seen = args; return { kind: "applied" }; }, completeRequest: () => assert.fail("completion is not a marker prerequisite") });
  assert.deepEqual(await advanceMarker(fake, "ses_test", receipt, inputs), { kind: "applied" });
  assert.deepEqual(seen, ["ses_test", receipt, inputs]);
  assert.equal(receipt.delivery, "pending");
  assert.equal(receipt.served_through_ordinal, 0);
});

test("native marker waits for every missing envelope input and optional writer failures still serve", async () => {
  const receipt = appliedReceipt();
  const fake = adapter({ receipt: () => receipt, advanceNativeMarker: () => assert.fail("incomplete evidence reached MC") });
  for (const key of Object.keys(markerInputs())) {
    const inputs = markerInputs(); delete inputs[key];
    assert.equal((await advanceMarker(fake, "ses_test", receipt, inputs)).kind, "deferred", key);
  }
  const read = { name: "read", description: "read", inputSchema: { type: "object" } };
  for (const material of [{ system: ["actual system"], unobserved_tools: [] }, { tools: [], unobserved_tools: [] }, { system: [1], tools: [], unobserved_tools: [] },
    { system: [], tools: [{ name: "read", description: "read" }], unobserved_tools: [] }, { system: [], tools: [] },
    { system: [], tools: [], unobserved_tools: ["read", "glob"] }, { system: [], tools: [], unobserved_tools: ["glob", "glob"] },
    { system: [], tools: [read], unobserved_tools: ["read"] }]) {
    assert.equal((await advanceMarker(fake, "ses_test", receipt, { ...markerInputs(), material }, true)).kind, "deferred", JSON.stringify(material));
  }
  // With the gate off, material that names any tool in `unobserved_tools` is withheld from MC.
  const unobserved = { ...markerInputs(), material: { system: [], tools: [read], unobserved_tools: ["glob"] } };
  assert.equal((await advanceMarker(fake, "ses_test", receipt, unobserved, false)).kind, "deferred");
  fake.advanceNativeMarker = async () => ({ kind: "applied" });
  assert.equal((await advanceMarker(fake, "ses_test", receipt, unobserved, true)).kind, "applied");
  // The pinned MC counts unobserved tools, so the default gate passes the material on.
  assert.equal((await advanceMarker(fake, "ses_test", receipt, unobserved)).kind, "applied");
  fake.advanceNativeMarker = () => assert.fail("incomplete evidence reached MC");
  fake.advanceNativeMarker = () => { throw Error("optional writer unavailable"); };
  assert.equal((await advanceMarker(fake, "ses_test", receipt, markerInputs())).kind, "deferred");
  const lane = magicContextLane(adapter({ run: async ({ messages }) => ({ messages, kind: "ordinary", receipt }), receipt: () => receipt,
    advanceNativeMarker: () => assert.fail("absent material reached MC") }));
  const result = await lane.transform({ session: "ses_test", messages: history().messages });
  assert.deepEqual(result.view, history().messages);
  // A request whose material was not observable carries no `material` key.
  const { material: _absent, ...withoutMaterial } = markerInputs();
  assert.equal((await lane.advance("ses_test", withoutMaterial)).reason, "host-envelope-unavailable");
});

const factModel = { providerID: "probe", id: "probe", limit: { input: 32000, context: 32768, output: 768 } };
const responseInfo = (tokens = { input: 19, cache: { read: 8, write: 3 }, output: 4 }) => ({ id: "msg_response", sessionID: "ses_test", role: "assistant", providerID: "probe", modelID: "probe", time: { created: 100, completed: 150 }, finish: "tool-calls", tokens });
function factsFixture(extra = {}, options = {}) {
  const facts = [];
  const completions = [];
  const fake = adapter({ recordHostFact: async (fact) => { facts.push(fact); return { accepted: true }; }, completeRequest: (...args) => completions.push(args), ...extra });
  const host = createHostFacts(fake, { now: () => 200, ...options });
  host.model({ model: factModel });
  host.event({ type: "message.updated", properties: { info: { ...responseInfo(), time: { created: 100 } } } });
  host.published(appliedReceipt());
  return { host, facts, completions };
}
const responseEvent = (info) => ({ type: "message.updated", properties: { info } });

test("zero-total provider usage is absent rather than reported as zero", async () => {
  const { host, facts } = factsFixture();
  await host.event(responseEvent(responseInfo({ input: 0, cache: { read: 0, write: 0 }, output: 4 })));
  assert.equal(facts.length, 1);
  assert.equal(facts[0].kind, "provider_response");
  assert(!Object.hasOwn(facts[0], "usage"), "zero-total provider usage was reported");
});

test("provider host facts carry exact receipt scope raw meters and resolved window", async () => {
  const { host, facts } = factsFixture();
  await host.event(responseEvent(responseInfo()));
  await host.event(responseEvent(responseInfo()));
  assert.deepEqual(facts, [{ sessionId: "ses_test", lineageId: "lineage-current", model: { providerID: "probe", modelID: "probe" }, observedAt: 200, kind: "provider_response", requestId: "request-current", completedAt: 150, finishReason: "tool-calls", outcome: "success", usage: { input: 19, cacheRead: 8, cacheWrite: 3, output: 4 }, contextWindow: 32000 }]);
});

test("OpenCode 1 provider response never sends a completion receipt", async () => {
  const { host, facts, completions } = factsFixture();
  await host.event(responseEvent(responseInfo()));
  assert.equal(facts.length, 1);
  assert.equal(completions.length, 0, "OpenCode 1 sent an unproven completion receipt");
});

test("provider facts require claimed reply identity model and effective input window", async () => {
  for (const change of [
    (info, host) => { info.id = "unclaimed"; },
    (info, host) => { info.modelID = "other"; },
    (info, host) => { host.model({ model: { providerID: "probe", id: "probe" } }); },
    (info, host) => { delete info.finish; },
  ]) {
    const { host, facts } = factsFixture();
    const info = responseInfo(); change(info, host);
    await host.event(responseEvent(info));
    assert.deepEqual(facts, []);
  }
});

test("system_prompt host fact uses full effective segments and sends MC normalized bytes", async () => {
  let seen;
  const { host } = factsFixture({ recordHostFact: async (fact) => { seen = fact; return { accepted: true, system: ["frozen date", "full instructions"] }; } });
  const output = { system: ["live date", "full instructions"] };
  await host.system({ sessionID: "ses_test", model: factModel }, output);
  assert.deepEqual(seen, { sessionId: "ses_test", lineageId: "lineage-current", model: { providerID: "probe", modelID: "probe" }, observedAt: 200, kind: "system_prompt", system: ["live date", "full instructions"] });
  assert.deepEqual(output.system, ["frozen date", "full instructions"]);
});

const systemInput = { sessionID: "ses_test", model: factModel };
const managedGuidance = ["MC managed guidance", "sticky date"];
async function systemBridge(t, recordHostFact, options = {}) {
  const { run, ...bridgeOptions } = options;
  const module = await service(t);
  const reports = [];
  const bridge = createBridge({ env: envFor(module.url), report: (entry) => reports.push(entry),
    loadMagicContext: async () => adapter({
      run: run ?? (async ({ messages }) => ({ messages, kind: "ordinary", receipt: appliedReceipt() })),
      recordHostFact,
    }), ...bridgeOptions });
  bridge.hooks.event({ event: { type: "session.updated", properties: { info: { id: "ses_test", title: "Named conversation" } } } });
  bridge.hooks["chat.message"]({ sessionID: "ses_test" }, {});
  // Await readiness without transforming an earlier request's messages or system.
  await bridge.hooks["tool.execute.before"]({ sessionID: "ses_test", tool: "read", callID: "fixture-admit" }, { args: {} });
  await bridge.idle();
  return { bridge, reports, module };
}
async function sendSystem(bridge, output, sent, { messages = true, order = "system-first" } = {}) {
  if (messages && order === "stock") await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  await bridge.hooks["experimental.chat.system.transform"](systemInput, output);
  if (messages && order === "system-first") await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  // LLMRequestPrep.prepare copies the strings BEFORE it invokes chat.params.
  const prepared = [...output.system];
  await bridge.hooks["chat.params"]({ ...systemInput, agent: "build", message: stepUser }, {});
  sent.push(prepared);
}

test("fresh MC conversation manages turn one before provider system snapshot", async (t) => {
  const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }));
  const sent = [];
  await sendSystem(bridge, { system: ["raw first system"] }, sent);
  assert.deepEqual(sent, [managedGuidance], "turn one reached the provider with a raw system");
});

test("deferred system guidance preserves MC's exact message view and refusal preserves the raw window", async (t) => {
  const view = Object.freeze([
    { info: { role: "user" }, parts: [{ type: "text", text: "MC frozen head", synthetic: true }] },
    ...stepHistory().messages,
  ]);
  const expected = structuredClone(view);
  let refuse = false;
  const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }), {
    run: async () => {
      if (refuse) throw { source: "relay", code: "aborted" };
      return { messages: view, kind: "ordinary", receipt: appliedReceipt() };
    },
  });
  const output = stepHistory();
  const array = output.messages;
  await bridge.hooks["experimental.chat.system.transform"](systemInput, { system: ["raw system"] });
  await bridge.hooks["experimental.chat.messages.transform"]({}, output);
  assert.strictEqual(output.messages, array);
  assert.deepEqual(output.messages, expected);
  assert.deepEqual(view, expected, "system guidance mutated the MC-returned view");

  refuse = true;
  const failed = stepHistory();
  const failedArray = failed.messages;
  const raw = structuredClone(failed);
  await bridge.hooks["experimental.chat.system.transform"](systemInput, { system: ["next raw system"] });
  await assert.rejects(bridge.hooks["experimental.chat.messages.transform"]({}, failed), { code: "THALAMUS_MODEL_SEND_REFUSED" });
  assert.strictEqual(failed.messages, failedArray);
  assert.deepEqual(failed, raw, "failure bookkeeping changed the host message window");
});

test("stock title base matches the pinned prompt bytes", () => {
  assert.equal(createHash("sha256").update(STOCK_TITLE_PROMPT + "\n").digest("hex"), "e7a6848eba328f28c7e870874cf0591e4edbaf90d7602ad8fdfe90601c6e656f");
});

for (const titleFirst of [false, true]) {
  test(`stock turn one is managed with title ${titleFirst ? "before" : "after"} the messages hook`, async (t) => {
    const facts = [];
    const { bridge } = await systemBridge(t, async (fact) => {
      facts.push(fact);
      return { accepted: true, system: managedGuidance };
    });
    bridge.hooks.event({ event: { type: "session.updated", properties: { info: { id: "ses_test", title: "New session - 2026-01-01T00:00:00.000Z" } } } });
    const title = { system: [STOCK_TITLE_PROMPT + "\nuser system suffix"] };
    const raw = [...title.system];
    if (!titleFirst) await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
    await bridge.hooks["experimental.chat.system.transform"](systemInput, title);
    const titleSnapshot = [...title.system];
    await bridge.hooks["chat.params"]({ ...systemInput, agent: "title", message: stepUser }, {});
    assert.deepEqual(titleSnapshot, raw, "stock title was changed or refused");
    if (titleFirst) await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
    const step = { system: ["raw stock conversation"] };
    await bridge.hooks["experimental.chat.system.transform"](systemInput, step);
    const stepSnapshot = [...step.system];
    await bridge.hooks["chat.params"]({ ...systemInput, agent: "build", message: stepUser }, {});
    assert.deepEqual(stepSnapshot, managedGuidance, "stock conversation reached provider raw");
    assert.deepEqual(facts.filter((fact) => fact.kind === "system_prompt").map((fact) => fact.system), [["raw stock conversation"]]);
  });
}

test("a customised stock title with a current publication is managed without refusal", async (t) => {
  const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }));
  await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  const title = { system: ["A customised title-agent prompt"] };
  await bridge.hooks["experimental.chat.system.transform"](systemInput, title);
  const snapshot = [...title.system];
  await bridge.hooks["chat.params"]({ ...systemInput, agent: "title", message: stepUser }, {});
  assert.deepEqual(snapshot, managedGuidance);
});

test("an ambiguous pre-publication system is managed for a conversation or refused, never sent raw", async (t) => {
  for (const messages of [true, false]) {
    const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }));
    const sent = [];
    const sending = sendSystem(bridge, { system: ["A customised agent prompt"] }, sent, { messages });
    if (messages) {
      await sending;
      assert.deepEqual(sent, [managedGuidance]);
    } else {
      await assert.rejects(sending, { code: "THALAMUS_MODEL_SEND_REFUSED" });
      assert.deepEqual(sent, []);
    }
  }
});

test("a pre-publication custom title may stay raw but cannot authorize a raw conversation", async (t) => {
  const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }));
  const title = { system: ["A customised early title prompt"] };
  await bridge.hooks["experimental.chat.system.transform"](systemInput, title);
  const titleSnapshot = [...title.system];
  await bridge.hooks["chat.params"]({ ...systemInput, agent: "title", message: stepUser }, {});
  assert.deepEqual(titleSnapshot, ["A customised early title prompt"]);
  const sent = [];
  await assert.rejects(sendSystem(bridge, { system: ["raw stock step"] }, sent, { order: "stock" }), { code: "THALAMUS_MODEL_SEND_REFUSED" });
  assert.deepEqual(sent, [], "custom title array authorized a different request");
});

test("MC params barrier refuses a raw request without this request's managed system", async (t) => {
  const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }));
  const sent = [];
  await sendSystem(bridge, { system: ["previous managed input"] }, sent);
  const raw = { system: ["new raw input"] };
  await assert.rejects(sendSystem(bridge, raw, sent, { messages: false }), { code: "THALAMUS_MODEL_SEND_REFUSED", reason: "system_missing" });
  assert.deepEqual(sent, [managedGuidance], "previous claim authorized a raw request");
  assert.deepEqual(raw.system, ["new raw input"]);
  await assert.rejects(sendSystem(bridge, { system: [STOCK_TITLE_PROMPT] }, sent, { messages: false }), { code: "THALAMUS_MODEL_SEND_REFUSED" });
});

test("MC params barrier binds management to the model user agent and exact system strings", async (t) => {
  const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }));
  const previous = { system: ["previous managed input"] };
  await sendSystem(bridge, previous, []);
  for (const mismatch of [{ model: { ...factModel } }, { agent: "other" }, { message: { ...stepUser, id: "another-user" } }]) {
    await assert.rejects(bridge.hooks["chat.params"]({ ...systemInput, agent: "build", message: stepUser, ...mismatch }, {}), { code: "THALAMUS_MODEL_SEND_REFUSED" });
  }
  previous.system.push("unmanaged addition after MC");
  await assert.rejects(bridge.hooks["chat.params"]({ ...systemInput, agent: "build", message: stepUser }, {}), { code: "THALAMUS_MODEL_SEND_REFUSED" });
});

test("stock-title content cannot reuse a completed conversation's managed authorization", async (t) => {
  const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }));
  const sent = [];
  await sendSystem(bridge, { system: ["managed earlier request"] }, sent);
  await assert.rejects(sendSystem(bridge, { system: [STOCK_TITLE_PROMPT] }, sent, { messages: false }), { code: "THALAMUS_MODEL_SEND_REFUSED" });
  assert.deepEqual(sent, [managedGuidance], "a title exemption reused the previous conversation's authorization");
});

for (const code of ["refused", "aborted"]) for (const order of ["stock", "system-first"]) {
  test(`a fresh system after a ${code} messages pass is managed or refused, never raw (${order})`, async (t) => {
    let fail = true;
    const { bridge } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }), {
      run: async ({ messages }) => {
        if (fail) throw { source: "relay", code };
        return { messages, kind: "ordinary", receipt: appliedReceipt() };
      },
    });
    const sent = [];
    await assert.rejects(sendSystem(bridge, { system: ["failed turn"] }, sent, { order }), { code: "THALAMUS_MODEL_SEND_REFUSED" });
    fail = false;
    await sendSystem(bridge, { system: ["recovery turn"] }, sent, { order });
    assert.deepEqual(sent, [managedGuidance], "recovery reached provider without MC guidance");
  });
}

for (const [name, answer, reason] of [
  ["threw", () => { throw Error("PRIVATE_ERROR_TEXT"); }, "threw"],
  ["accepted_false", () => ({ accepted: false, system: managedGuidance }), "accepted_false"],
  ["missing answer", () => undefined, "accepted_false"],
  ["non-boolean acceptance", () => ({ accepted: "true", system: managedGuidance }), "accepted_false"],
  ["missing system", () => ({ accepted: true }), "system_missing"],
  ["non-array system", () => ({ accepted: true, system: "PRIVATE_SYSTEM" }), "system_missing"],
  ["non-string segment", () => ({ accepted: true, system: ["PRIVATE_SYSTEM", 1] }), "system_missing"],
  ["sparse system", () => ({ accepted: true, system: new Array(1) }), "system_missing"],
  ["relay deadline", () => { throw { code: "deadline", message: "PRIVATE_ERROR_TEXT" }; }, "deadline"],
]) {
  test(`main system fact refuses ${name} and recovers next turn`, async (t) => {
    let failing = true;
    const { bridge, reports } = await systemBridge(t, async (fact) => fact.kind === "system_prompt"
      ? failing ? answer() : { accepted: true, system: managedGuidance } : { accepted: true });
    const output = { system: ["PRIVATE_RAW_SYSTEM"] };
    const array = output.system;
    const sent = [];
    await assert.rejects(sendSystem(bridge, output, sent), { code: "THALAMUS_MODEL_SEND_REFUSED", reason, retryable: true });
    assert.deepEqual(sent, [], "unmanaged system reached provider");
    assert.equal(output.system, array);
    assert.deepEqual(array, ["PRIVATE_RAW_SYSTEM"]);
    assert(reports.some((entry) => entry.code === "THALAMUS_MODEL_SEND_REFUSED" && entry.reason === reason));
    assert(!JSON.stringify(reports).includes("PRIVATE"), "refusal logged private content");
    failing = false;
    await sendSystem(bridge, output, sent);
    assert.equal(output.system, array);
    assert.deepEqual(sent, [managedGuidance]);
    await bridge.idle();
  });
}

test("main system fact awaits managed guidance before provider send", async (t) => {
  let release;
  let entered;
  const held = new Promise((resolve) => { release = resolve; });
  const started = new Promise((resolve) => { entered = resolve; });
  t.after(() => release({ accepted: true, system: managedGuidance }));
  const { bridge } = await systemBridge(t, (fact) => {
    assert.equal(fact.kind, "system_prompt");
    entered();
    return held;
  });
  const output = { system: ["raw system"] };
  const array = output.system;
  const sent = [];
  const sending = sendSystem(bridge, output, sent);
  await started;
  await new Promise(setImmediate);
  assert.deepEqual(sent, [], "provider send escaped before managed guidance");
  // The forked title can reach params while the conversation awaits guidance.
  await bridge.hooks["chat.params"]({ ...systemInput, agent: "title" }, {});
  release({ accepted: true, system: managedGuidance });
  await sending;
  assert.equal(output.system, array, "OpenCode's array was replaced instead of spliced");
  assert.deepEqual(sent, [managedGuidance]);
  await bridge.idle();
});

test("main system fact checks the absolute deadline even before its timer runs", async (t) => {
  let clock = 1000;
  const { bridge } = await systemBridge(t, () => {
    clock += 1001;
    return { accepted: true, system: managedGuidance };
  }, { now: () => clock });
  const output = { system: ["raw system"] };
  const sent = [];
  await assert.rejects(sendSystem(bridge, output, sent), { code: "THALAMUS_MODEL_SEND_REFUSED", reason: "deadline" });
  assert.deepEqual(sent, []);
  assert.deepEqual(output.system, ["raw system"]);
});

test("main system fact deadline refuses and ignores late guidance without poisoning next turn", async (t) => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  let first = true;
  const { bridge } = await systemBridge(t, () => first ? held : { accepted: true, system: managedGuidance });
  const output = { system: ["raw system"] };
  const sent = [];
  await assert.rejects(sendSystem(bridge, output, sent), { code: "THALAMUS_MODEL_SEND_REFUSED", reason: "deadline" });
  assert.deepEqual(sent, []);
  first = false;
  const recovered = { system: ["next raw system"] };
  await sendSystem(bridge, recovered, sent);
  release({ accepted: true, system: ["late guidance"] });
  await new Promise(setImmediate);
  assert.deepEqual(output.system, ["raw system"], "late result changed a refused request");
  assert.deepEqual(sent, [managedGuidance]);
  await bridge.idle();
});

function readmissionUser(module) {
  let instance = "first";
  let admit = async () => ({ instance, settings: { origin: module.url, token: "test", version: "1.18.35" }, binding });
  return { user: { instance: () => instance, admit: (...args) => admit(...args) },
    restart(operation) { instance = "restarted"; if (operation) admit = operation; } };
}

test("main system fact refuses rejected admission and recovers next turn", async (t) => {
  const module = await service(t);
  const control = readmissionUser(module);
  const { bridge, reports } = await systemBridge(t, async () => ({ accepted: true, system: managedGuidance }), { user: control.user });
  let reject;
  const pending = new Promise((_, fail) => { reject = fail; });
  void pending.catch(() => {});
  control.restart(() => pending);
  bridge.hooks["chat.message"]({ sessionID: "ses_test" }, {});
  const output = { system: ["raw system"] };
  const sent = [];
  const sending = sendSystem(bridge, output, sent);
  reject(Error("PRIVATE_ADMISSION_ERROR"));
  await assert.rejects(sending, { code: "THALAMUS_MODEL_SEND_REFUSED", retryable: true });
  assert.deepEqual(sent, []);
  assert.deepEqual(output.system, ["raw system"]);
  assert(!JSON.stringify(reports).includes("PRIVATE"));
  control.restart(async () => ({ instance: "restarted", settings: { origin: module.url, token: "test", version: "1.18.35" }, binding }));
  await sendSystem(bridge, output, sent);
  assert.deepEqual(sent, [managedGuidance]);
});

test("main system fact refuses a lane retired while guidance is in flight", async (t) => {
  const module = await service(t);
  const control = readmissionUser(module);
  let release;
  let entered;
  const started = new Promise((resolve) => { entered = resolve; });
  const held = new Promise((resolve) => { release = resolve; });
  const { bridge } = await systemBridge(t, () => { entered(); return held; }, { user: control.user });
  const output = { system: ["raw system"] };
  const sent = [];
  const sending = sendSystem(bridge, output, sent);
  await started;
  control.restart();
  bridge.hooks["chat.message"]({ sessionID: "ses_test" }, {});
  release({ accepted: true, system: managedGuidance });
  await assert.rejects(sending, { code: "THALAMUS_MODEL_SEND_REFUSED", reason: "admission_failed" });
  assert.deepEqual(sent, []);
  assert.deepEqual(output.system, ["raw system"]);
  await bridge.idle();
});

test("main system fact refuses a lane removed before the fact starts", async (t) => {
  const module = await service(t);
  const control = readmissionUser(module);
  const { bridge } = await systemBridge(t, () => assert.fail("missing lane reached MC"), { user: control.user,
    run: async ({ messages }) => {
      bridge.hooks.event({ event: { type: "session.deleted", properties: { info: { id: "ses_test" } } } });
      return { messages, kind: "ordinary", receipt: appliedReceipt() };
    } });
  const output = { system: ["raw system"] };
  const sent = [];
  const sending = sendSystem(bridge, output, sent);
  await assert.rejects(sending, { code: "THALAMUS_MODEL_SEND_REFUSED", reason: "admission_failed" });
  assert.deepEqual(sent, []);
  assert.deepEqual(output.system, ["raw system"]);
});

test("non-main title and side system hooks do not wait or change raw segments", async (t) => {
  const { bridge } = await systemBridge(t, () => assert.fail("side request recorded a system fact"));
  for (const agent of ["title", "compaction"]) {
    const output = { system: [`${agent} raw system`] };
    const array = output.system;
    assert.equal(bridge.hooks["experimental.chat.system.transform"](systemInput, output), undefined);
    await bridge.hooks["chat.params"]({ ...systemInput, agent }, {});
    assert.equal(output.system, array);
    assert.deepEqual(array, [`${agent} raw system`]);
  }
  await bridge.idle();
});

test("MC-off system hook does not wait for pending admission or change segments", async (t) => {
  let release;
  let entered;
  const held = new Promise((resolve) => { release = resolve; });
  const started = new Promise((resolve) => { entered = resolve; });
  const module = await fakeModule(async (req) => { if (req.url === "/bridge/v2/admit") { entered(); await held; } return {}; });
  t.after(() => module.close());
  const bridge = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: () => assert.fail("MC is off") });
  bridge.hooks["chat.message"]({ sessionID: "ses_test" }, {});
  await started;
  const output = { system: ["raw off system"] };
  const array = output.system;
  assert.equal(bridge.hooks["experimental.chat.system.transform"](systemInput, output), undefined);
  assert.equal(output.system, array);
  assert.deepEqual(array, ["raw off system"]);
  release();
  await bridge.idle();
});

function todoClient({ deny = false, child = false, owner = true } = {}) {
  return {
    session: {
      get: async () => ({ data: { ...(child ? { parentID: "parent" } : {}), permission: deny ? [{ permission: "todowrite", pattern: "*", action: "deny" }] : [] } }),
      messages: async () => ({ data: owner ? [{ info: { id: "msg_owner", sessionID: "ses_test", role: "assistant", agent: "build" }, parts: [{ type: "tool", tool: "todowrite", callID: "call_todo", state: { status: "running" } }] }] : [] }),
    },
    app: { agents: async () => ({ data: [{ name: "build", permission: [{ permission: "*", pattern: "*", action: "allow" }] }] }) },
  };
}
const todoInput = { sessionID: "ses_test", tool: "todowrite", callID: "call_todo" };
const todos = [{ id: "todo1", content: "Build feature", status: "in_progress", priority: "high" }];

test("todowrite host fact requires native successful owner and live callability verdict", async () => {
  const { host, facts } = factsFixture({}, { client: todoClient() });
  host.beforeTool(todoInput, { args: { todos } });
  await host.afterTool(todoInput);
  assert.deepEqual(facts, [{ sessionId: "ses_test", lineageId: "lineage-current", model: { providerID: "probe", modelID: "probe" }, observedAt: 200, kind: "todowrite", tool: "todowrite", ownerMessageId: "msg_owner", callable: true, todos }]);
  for (const options of [{ child: true }, { owner: false }]) {
    const fixture = factsFixture({}, { client: todoClient(options) });
    fixture.host.beforeTool(todoInput, { args: { todos } });
    await fixture.host.afterTool(todoInput);
    assert.deepEqual(fixture.facts, []);
  }
  const denied = factsFixture({}, { client: todoClient({ deny: true }) });
  denied.host.beforeTool(todoInput, { args: { todos } });
  await denied.host.afterTool(todoInput);
  assert.equal(denied.facts[0].callable, false);
  host.beforeTool({ ...todoInput, tool: "mcp_todowrite" }, { args: { todos } });
  await host.afterTool({ ...todoInput, tool: "mcp_todowrite" });
  assert.equal(facts.length, 1);
});

test("next MC model pass awaits in-flight host facts", async () => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  let runs = 0;
  const receipt = appliedReceipt();
  const lane = magicContextLane(adapter({ run: async ({ messages }) => { runs++; return { messages, kind: "ordinary", receipt }; }, recordHostFact: () => held }));
  lane.facts.model({ model: factModel });
  lane.facts.event(responseEvent({ ...responseInfo(), time: { created: 100 } }));
  await lane.transform({ session: "ses_test", messages: history().messages });
  lane.facts.event(responseEvent({ ...responseInfo(), time: { completed: Date.now() } }));
  const next = lane.transform({ session: "ses_test", messages: history().messages });
  await new Promise(setImmediate);
  assert.equal(runs, 1);
  release({ accepted: true });
  await next;
  assert.equal(runs, 2);
});

test("OpenCode hooks forward scoped host facts only on the enabled MC lane", async (t) => {
  const module = await service(t);
  const received = [];
  const receipt = appliedReceipt();
  const bridge = createBridge({ env: envFor(module.url), report: () => {}, openCodeClient: todoClient(), loadMagicContext: async () => adapter({
    run: async ({ messages }) => ({ messages, kind: "ordinary", receipt }),
    recordHostFact: async (fact) => { received.push(fact); return { accepted: true, ...(fact.kind === "system_prompt" ? { system: ["MC normalized system"] } : {}) }; },
  }) });
  bridge.hooks["chat.message"]({ sessionID: "ses_test", model: { providerID: "probe", modelID: "probe" } }, {});
  bridge.hooks.event({ event: responseEvent({ ...responseInfo(), time: { created: 100 } }) });
  const system = { system: ["host system", "all other segments"] };
  await bridge.hooks["experimental.chat.system.transform"]({ sessionID: "ses_test", model: factModel }, system);
  await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  await bridge.hooks["chat.params"]({ sessionID: "ses_test", model: factModel, agent: "build", message: stepUser });
  bridge.hooks.event({ event: responseEvent(responseInfo()) });
  await bridge.hooks["tool.execute.before"](todoInput, { args: { todos } });
  await bridge.hooks["tool.execute.after"](todoInput, { output: "tool completed" });
  await bridge.idle();
  assert.deepEqual(system.system, ["MC normalized system"]);
  assert.deepEqual(received.map((fact) => fact.kind), ["system_prompt", "provider_response", "todowrite"]);
  assert(received.every((fact) => fact.lineageId === receipt.lineage_id));
  const offModule = await fakeModule(); t.after(() => offModule.close());
  const off = createBridge({ env: envFor(offModule.url), loadMagicContext: () => assert.fail("MC is off") });
  const unchanged = { system: ["host system"] };
  await off.hooks["experimental.chat.system.transform"]({ sessionID: "ses_test", model: factModel }, unchanged);
  assert.deepEqual(unchanged.system, ["host system"]);
});

test("usage and todo hooks stay fire-and-forget while their facts are pending", async (t) => {
  let release;
  let entered;
  const held = new Promise((resolve) => { release = resolve; });
  const started = new Promise((resolve) => { entered = resolve; });
  const received = [];
  const { bridge } = await systemBridge(t, (fact) => {
    received.push(fact.kind);
    if (fact.kind === "system_prompt") return { accepted: true, system: managedGuidance };
    entered();
    return held;
  }, { openCodeClient: todoClient() });
  t.after(() => release({ accepted: true }));
  bridge.hooks.event({ event: responseEvent({ ...responseInfo(), time: { created: 100 } }) });
  await bridge.hooks["experimental.chat.system.transform"](systemInput, { system: ["raw system"] });
  await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  await bridge.hooks["chat.params"]({ ...systemInput, agent: "build", message: stepUser });
  assert.equal(bridge.hooks.event({ event: responseEvent(responseInfo()) }), undefined);
  await started;
  await bridge.hooks["tool.execute.before"](todoInput, { args: { todos } });
  assert.equal(bridge.hooks["tool.execute.after"](todoInput, {}), undefined);
  assert.deepEqual(received, ["system_prompt", "provider_response"]);
  release({ accepted: true });
  await bridge.idle();
  assert.deepEqual(received, ["system_prompt", "provider_response", "todowrite"]);
});

// Reproduce the live conversation order: system, messages, then chat.params.
const nativeCatalog = [
  { module_id: "aft", name: "read", description: "AFT read description", input_schema: { type: "object", properties: { filePath: { type: "string" } }, required: ["filePath"] } },
  { module_id: "aft", name: "bash", description: "AFT bash description", input_schema: { type: "object", properties: { command: { type: "string", description: "command bytes" } } } },
];
const requestModel = { ...factModel, api: { npm: "@ai-sdk/anthropic", id: "probe" } };
const stepUser = { id: "msg_test", sessionID: "ses_test", role: "user", agent: "build", time: { created: 1 } };
const stepHistory = () => ({ messages: [{ info: { ...stepUser }, parts: [{ type: "text", text: "PRIVATE_HISTORY" }] }] });
// The SDK surfaces the material reads: MCP status and the step's permission rules.
const hostClient = ({ mcp = {}, agentPermission = [{ permission: "*", pattern: "*", action: "allow" }], sessionPermission } = {}) => ({
  mcp: { status: async () => ({ data: mcp }) },
  app: { agents: async () => ({ data: [{ name: "build", permission: agentPermission }] }) },
  session: { get: async () => ({ data: { id: "ses_test", ...(sessionPermission ? { permission: sessionPermission } : {}) } }) },
});
const noMcp = hostClient();

async function materialBridge(t, { native = true, unobserved = MC_CONSUMES_UNOBSERVED_TOOLS, client = noMcp, guidance } = {}) {
  const module = await fakeModule((request) => request.url.endsWith("/catalog")
    ? { catalog: { owner: "aft", tools: nativeCatalog, fallback_ms: 120_000, relay_margin_ms: 10 } }
    : request.url === "/bridge/v2/admit" ? { decision: "prepare", magic_context: binding } : {});
  t.after(() => module.close());
  const receipt = appliedReceipt();
  const markers = [];
  const facts = [];
  const reports = [];
  // The launcher names MC's host runner whenever MC is configured for the launch.
  const env = { ...envFor(module.url), THALAMUS_MAGIC_CONTEXT_HOST_RUNNER: binding.host_runner, ...(native ? { THALAMUS_NATIVE_TOOLS: "true" } : {}) };
  const bridge = createBridge({ env, report: (entry) => reports.push(entry), openCodeClient: client, consumesUnobservedTools: unobserved,
    loadMagicContext: async () => adapter({
      run: async ({ messages }) => ({ messages: structuredClone(messages), kind: "ordinary", receipt }),
      receipt: () => receipt,
      recordHostFact: async (fact) => { facts.push(fact); return { accepted: true, ...(fact.kind === "system_prompt" ? { system: guidance ?? [...fact.system] } : {}) }; },
      advanceNativeMarker: async (...args) => { markers.push(args); return { kind: "applied" }; },
    }) });
  await bridge.initializeNativeTools();
  return { bridge, markers, facts, reports };
}

async function modelStep(bridge, { builtin = ["glob"], user = { tools: { glob: false } }, afterOurs = () => {}, afterSystem = () => {}, attempts = 1, model = requestModel, order = "system-first" } = {}) {
  bridge.hooks["chat.message"]({ sessionID: "ses_test", agent: "build" }, {});
  bridge.hooks.event({ event: responseEvent({ ...responseInfo(), time: { created: 100 } }) });
  // OpenCode's registry passes every tool, in its own order, through the hook.
  for (const name of ["read", ...builtin, "bash"]) {
    const output = { description: `${name} host description`, parameters: {} };
    bridge.hooks["tool.definition"]({ toolID: name }, output);
    afterOurs(name, output);
  }
  const output = { system: ["host system", "instructions"] };
  if (order === "stock") await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  await bridge.hooks["experimental.chat.system.transform"]({ sessionID: "ses_test", model }, output);
  // Later system plugins and OpenCode's fold run before the messages hook.
  afterSystem(output.system);
  if (order === "system-first") await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  // The shipped processor retries LLM preparation, not the transform hooks.
  for (let attempt = 0; attempt < attempts; attempt++) {
    await bridge.hooks["chat.params"]({ sessionID: "ses_test", agent: "build", model, provider: {}, message: { ...stepUser, ...user } }, {});
  }
  bridge.hooks.event({ event: responseEvent(responseInfo()) });
  await bridge.idle();
}

const nativeMaterial = (tool) => ({ name: tool.name, description: tool.description, inputSchema: tool.input_schema });

test("marker material carries the final system strings and every carried tool in request order", async (t) => {
  const { bridge, markers, facts } = await materialBridge(t, { guidance: managedGuidance });
  await modelStep(bridge, { afterSystem: (system) => system.push("appended by a later plugin") });
  assert.equal(markers.length, 1, "complete material did not reach MC");
  const [session, receipt, inputs] = markers[0];
  assert.equal(session, "ses_test");
  assert.deepEqual(receipt, appliedReceipt());
  // OpenCode sorts the request's tools by name (session/llm/request.ts:184);
  // the disabled built-in is not carried and so is not listed.
  assert.deepEqual(inputs, { messages: stepHistory().messages, model: "probe/probe", contextWindow: 32000, material: {
    system: managedGuidance,
    tools: [nativeMaterial(nativeCatalog[1]), nativeMaterial(nativeCatalog[0])], unobserved_tools: [],
  } });
  assert.deepEqual(facts.find((fact) => fact.kind === "system_prompt").system, ["host system", "instructions", "appended by a later plugin"]);
});

test("stock marker and usage material carry the managed system from the direct system seam", async (t) => {
  const { bridge, markers, facts } = await materialBridge(t, { guidance: managedGuidance });
  await modelStep(bridge, { order: "stock" });
  assert.equal(markers.length, 1);
  assert.deepEqual(markers[0][2].material.system, managedGuidance);
  assert.strictEqual(facts.find((fact) => fact.kind === "provider_response").material, markers[0][2].material);
});

test("while MC ignores unobserved_tools, one unobservable tool schema omits the request material", async (t) => {
  // This is the gate's off position; the pinned MC counts unobserved tools.
  for (const step of [
    // A built-in tool carries only OpenCode's internal schema object.
    { user: {} },
    // A later plugin replaced the schema this plugin set.
    { builtin: [], user: {}, afterOurs: (name, output) => { if (name === "bash") output.jsonSchema = { type: "object", properties: {} }; } },
  ]) {
    const { bridge, markers, facts, reports } = await materialBridge(t, { unobserved: false });
    await modelStep(bridge, step);
    assert.equal(markers.length, 0, "partial tool material reached MC");
    assert.deepEqual(reports.find((entry) => entry.code === "THALAMUS_MC_MARKER"), { code: "THALAMUS_MC_MARKER", kind: "deferred", reason: "host-envelope-unavailable" });
    const response = facts.find((fact) => fact.kind === "provider_response");
    assert(response && !Object.hasOwn(response, "material"), "usage fact carried material the marker lacked");
  }
});

test("with unobserved_tools counted, a built-in-carrying request names its built-ins and keeps only exact schemas", async (t) => {
  // A session rule denies webfetch and the user message disables grep, so neither is sent.
  const client = hostClient({ sessionPermission: [{ permission: "webfetch", pattern: "*", action: "deny" }] });
  const { bridge, markers, facts } = await materialBridge(t, { unobserved: true, client });
  await modelStep(bridge, { builtin: ["task", "glob", "webfetch", "grep"], user: { tools: { grep: false } } });
  assert.equal(markers.length, 1, "built-in-carrying material did not reach MC");
  const { material } = markers[0][2];
  assert.deepEqual(material, { system: ["host system", "instructions"], tools: [nativeMaterial(nativeCatalog[1]), nativeMaterial(nativeCatalog[0])],
    unobserved_tools: ["glob", "task"] }, "an unobserved tool's name is missing");
  assert.strictEqual(facts.find((fact) => fact.kind === "provider_response").material, material);
  // OpenCode rewrites every tool schema for OpenAI-family packages, so all
  // tools, the native ones included, are named only.
  const openai = await materialBridge(t, { unobserved: true });
  await modelStep(openai.bridge, { builtin: ["glob"], user: {}, model: { ...requestModel, api: { npm: "@ai-sdk/openai", id: "gpt-5" } } });
  assert.deepEqual(openai.markers[0][2].material, { system: ["host system", "instructions"], tools: [], unobserved_tools: ["bash", "glob", "read"] },
    "an unobserved tool's name is missing");
  assert.strictEqual(openai.facts.find((fact) => fact.kind === "provider_response").material, openai.markers[0][2].material);
});

test("material omits OpenCode's unsent invalid tool and keeps every other tool name", async (t) => {
  // OpenCode registers `invalid` but filters it out of the provider request
  // (session/llm.ts:317 at v1.18.35), so naming it would describe a different request.
  const { bridge, markers, facts } = await materialBridge(t, { unobserved: true });
  await modelStep(bridge, { builtin: ["invalid", "task", "glob"], user: {} });
  assert.equal(markers.length, 1, "material did not reach MC");
  const { material } = markers[0][2];
  assert.deepEqual(material, { system: ["host system", "instructions"], tools: [nativeMaterial(nativeCatalog[1]), nativeMaterial(nativeCatalog[0])],
    unobserved_tools: ["glob", "task"] }, "the unsent invalid tool was named");
  assert.strictEqual(facts.find((fact) => fact.kind === "provider_response").material, material);
  // With every schema rewritten, all sent tools are named; still not `invalid`.
  const openai = await materialBridge(t, { unobserved: true });
  await modelStep(openai.bridge, { builtin: ["invalid", "glob"], user: {}, model: { ...requestModel, api: { npm: "@ai-sdk/openai", id: "gpt-5" } } });
  assert.deepEqual(openai.markers[0][2].material, { system: ["host system", "instructions"], tools: [], unobserved_tools: ["bash", "glob", "read"] },
    "the unsent invalid tool was named");
});

test("a request without tools sends an explicit empty tool list", async (t) => {
  // With native tools off, MC's launch still records the registry's pass.
  for (const native of [true, false]) {
    const { bridge, markers } = await materialBridge(t, { native });
    await modelStep(bridge, { user: { tools: { glob: false, read: false, bash: false } } });
    assert.equal(markers.length, 1, `native=${native}`);
    assert.deepEqual(markers[0][2].material, { system: ["host system", "instructions"], tools: [], unobserved_tools: [] });
  }
});

test("the provider usage fact carries the same material as that request's marker", async (t) => {
  const { bridge, markers, facts } = await materialBridge(t);
  await modelStep(bridge);
  const response = facts.find((fact) => fact.kind === "provider_response");
  assert.deepEqual(response.usage, { input: 19, cacheRead: 8, cacheWrite: 3, output: 4 });
  assert.equal(response.requestId, appliedReceipt().request_id);
  assert.strictEqual(response.material, markers[0][2].material);
  // After a retried request, the reply belongs to the retry, whose material was not evaluated.
  const retried = await materialBridge(t);
  await modelStep(retried.bridge, { attempts: 2 });
  assert.equal(retried.markers.length, 1);
  assert(!Object.hasOwn(retried.facts.find((fact) => fact.kind === "provider_response"), "material"), "retried request reused the first attempt's material");
});

const ownedTool = (name) => {
  const output = { description: `${name} description`, jsonSchema: { type: "object", properties: {} } };
  return { input: { toolID: name }, output, owned: output.jsonSchema };
};

async function trackedMaterial(change = {}) {
  const tracker = createMaterialTracker();
  if (change.observe !== false) tracker.observe();
  if (change.prompt !== false) tracker.message("ses_test");
  for (const definition of change.definitions ?? [ownedTool("read")]) tracker.definition(definition.input, definition.output, definition.owned);
  change.beforeStep?.(tracker);
  for (let i = 0; i < (change.systems ?? 1); i++) tracker.system("ses_test", { system: ["host system"] }, change.model ?? requestModel);
  const taken = tracker.rotate("ses_test");
  change.beforeSystem?.(tracker);
  tracker.claim("ses_test", taken, stepHistory().messages);
  const request = tracker.deferred("ses_test", taken);
  if (request) tracker.managed("ses_test", request);
  const step = tracker.request({ sessionID: "ses_test", agent: "build", model: change.model ?? requestModel, message: { ...stepUser, ...change.user } });
  return step && requestMaterial(step, change.client ?? noMcp, { unobservedTools: change.unobserved ?? false });
}

test("material is omitted when the request may carry anything the hooks cannot see", async () => {
  assert.deepEqual(await trackedMaterial(), { system: ["host system"], tools: [{ name: "read", description: "read description", inputSchema: { type: "object", properties: {} } }], unobserved_tools: [] });
  // Private title requests call chat.params but skip both transform hooks,
  // including while the conversation's messages pass awaits MC.
  const title = (tracker) => { tracker.request({ sessionID: "ses_test", agent: "title", message: stepUser }); };
  assert.deepEqual((await trackedMaterial({ beforeSystem: title })).system, ["host system"]);
  for (const [name, change] of Object.entries({
    "another session's pass took this step's definitions": { beforeStep: (tracker) => tracker.rotate("ses_other") },
    "the tool ID appears twice": { definitions: [ownedTool("read"), ownedTool("read")] },
    "no prompt opened this step's window": { prompt: false },
    "tool definitions are not observed": { observe: false },
    "another system hook supersedes the in-flight pass": { beforeSystem: (tracker) => tracker.system("ses_test", { system: ["other prompt"] }, requestModel) },
    "the system hook did not run for this request": { systems: 0 },
    "chat.params is for another user message": { user: { id: "msg_other" } },
    // With unobserved tools not counted (the default gate), a tool that could only be named in
    // `unobserved_tools` makes the whole material be omitted.
    "a description is appended after the hook": { definitions: [ownedTool("task")] },
    // MCP tool names are not knowable, so counting unobserved tools does not help.
    "an MCP server is present": { unobserved: true, client: hostClient({ mcp: { docs: { status: "failed" } } }) },
    "MCP status is unavailable": { unobserved: true, client: { ...hostClient(), mcp: undefined } },
    "the step's permission rules are unreadable": { unobserved: true, client: { mcp: noMcp.mcp } },
    "a permission rule has an unknown shape": { unobserved: true, client: hostClient({ agentPermission: { "*": "allow" } }) },
    "GitHub Copilot may add a tool": { unobserved: true, model: { ...requestModel, providerID: "github-copilot" } },
    "the model's package is unknown": { unobserved: true, model: factModel },
    "a structured-output tool is added": { user: { format: { type: "json_schema", schema: {} } } },
    "the provider rewrites tool schemas": { model: { ...requestModel, api: { npm: "@ai-sdk/openai", id: "gpt-5" } } },
    "Gemini schemas are rewritten": { model: { ...requestModel, api: { npm: "@ai-sdk/anthropic", id: "gemini-3" } } },
  })) assert.equal(await trackedMaterial(change), undefined, name);
});

test("a title request between two main steps leaves the main model and usage facts intact", async (t) => {
  const { bridge, facts } = await materialBridge(t);
  const titleModel = { providerID: "probe", id: "probe-small", limit: { input: 8000, context: 8192, output: 192 }, api: { npm: "@ai-sdk/anthropic", id: "probe-small" } };
  const step = async (reply, text) => {
    bridge.hooks.event({ event: responseEvent({ ...responseInfo(), id: reply, time: { created: 100 } }) });
    await bridge.hooks["experimental.chat.system.transform"]({ sessionID: "ses_test", model: requestModel }, { system: [text] });
    await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
    await bridge.hooks["chat.params"]({ sessionID: "ses_test", agent: "build", model: requestModel, provider: {}, message: stepUser }, {});
  };
  bridge.hooks["chat.message"]({ sessionID: "ses_test", agent: "build" }, {});
  await step("msg_reply_1", "first step system");
  // The title request is forked at step 1 and may reach its hooks after step 1 was sent.
  await bridge.hooks["chat.params"]({ sessionID: "ses_test", agent: "title", model: titleModel, provider: {}, message: stepUser }, {});
  bridge.hooks.event({ event: responseEvent({ ...responseInfo(), id: "msg_reply_1" }) });
  await bridge.idle();
  await step("msg_reply_2", "second step system");
  bridge.hooks.event({ event: responseEvent({ ...responseInfo(), id: "msg_reply_2" }) });
  await bridge.idle();
  const responses = facts.filter((fact) => fact.kind === "provider_response");
  assert.equal(responses.length, 2, "the title request's model dropped a main reply's usage fact");
  assert(facts.every((fact) => fact.model.modelID === "probe"), "a host fact carried the title request's model");
  assert(responses.every((fact) => fact.contextWindow === 32000));
  assert.deepEqual(facts.filter((fact) => fact.kind === "system_prompt").map((fact) => fact.system), [["first step system"], ["second step system"]]);
});

test("system facts flow on every step once no title request is possible", async (t) => {
  const { bridge, facts } = await materialBridge(t);
  bridge.hooks.event({ event: { type: "session.updated", properties: { info: { id: "ses_test", title: "Named by the user" } } } });
  bridge.hooks["chat.message"]({ sessionID: "ses_test", agent: "build" }, {});
  await bridge.hooks["experimental.chat.system.transform"]({ sessionID: "ses_test", model: requestModel }, { system: ["step system"] });
  await bridge.hooks["experimental.chat.messages.transform"]({}, stepHistory());
  await bridge.hooks["chat.params"]({ sessionID: "ses_test", agent: "build", model: requestModel, provider: {}, message: stepUser }, {});
  await bridge.idle();
  assert.deepEqual(facts.filter((fact) => fact.kind === "system_prompt").map((fact) => fact.system), [["step system"]]);
});

const deletedEvent = (id, extra = {}) => ({ event: { type: "session.deleted", properties: { info: { id, ...extra } } } });

test("deleting a bridged OpenCode parent calls MC once and skips unbridged hidden children", async (t) => {
  const module = await service(t);
  const deleted = [];
  let disposed = 0;
  const bridge = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    onSessionDeleted: async (id) => { deleted.push(id); }, dispose: async () => { disposed++; },
  }) });
  await transform(bridge);
  bridge.hooks.event(deletedEvent("historian-child", { parentID: "ses_test", title: "thalamus-historian:run:1" }));
  bridge.hooks.event(deletedEvent("dreamer-child", { parentID: "ses_test", title: "thalamus-dreamer:entry" }));
  bridge.hooks.event(deletedEvent("ses_test"));
  bridge.hooks.event(deletedEvent("ses_test"));
  await bridge.idle();
  assert.deepEqual(deleted, ["ses_test"], "the parent must be deleted once through its own MC binding");
  assert.equal(disposed, 1);
  assert.equal(bridge.stats().sessions, 0);
});

test("deleting a non-bridged OpenCode session never calls MC for another binding", async (t) => {
  const module = await service(t);
  const deleted = [];
  const bridge = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    onSessionDeleted: async (id) => { deleted.push(id); },
  }) });
  await transform(bridge);
  bridge.hooks.event(deletedEvent("ses_not_bridged"));
  await bridge.idle();
  assert.deepEqual(deleted, [], "a non-bridged session must not delete through another session's lane");
  assert.equal(bridge.stats().sessions, 1);
});

test("OpenCode deletion is fire-and-forget and reports a fixed reason on MC failure", async (t) => {
  const module = await service(t);
  const reports = [];
  let enter, finish;
  const entered = new Promise((resolve) => { enter = resolve; });
  const held = new Promise((resolve) => { finish = resolve; });
  t.after(() => finish());
  let disposed = false;
  const bridge = createBridge({ env: envFor(module.url), report: (entry) => reports.push(entry), loadMagicContext: async () => adapter({
    async onSessionDeleted() { enter(); await held; throw new Error("secret upstream detail"); },
    async dispose() { disposed = true; },
  }) });
  await transform(bridge);
  assert.equal(bridge.hooks.event(deletedEvent("ses_test")), undefined);
  await entered;
  assert.equal(disposed, false);
  finish();
  await bridge.idle();
  assert.equal(disposed, true);
  assert.equal(bridge.stats().sessions, 0);
  assert.equal(reports.filter((r) => r.code === "THALAMUS_MC_DELETE_FAILED").length, 1);
  assert.equal(reports.find((r) => r.code === "THALAMUS_MC_DELETE_FAILED").reason, "delete_failed");
  assert.ok(!JSON.stringify(reports).includes("secret upstream detail"));
});
