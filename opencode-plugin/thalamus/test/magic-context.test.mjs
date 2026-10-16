import test from "node:test";
import assert from "node:assert/strict";
import { createBridge } from "../bridge.mjs";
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
    run: async ({ messages }) => ({ messages: structuredClone(messages), kind: "ordinary" }),
    isFallbackAdmissible: () => ({ admissible: false, reason: "fit_unproven" }),
    recordProviderUsage: () => {},
    ...overrides,
  };
}
async function service(t) {
  const module = await fakeModule((req) => req.url === "/bridge/v2/admit" ? { decision: "prepare", magic_context: binding } : {});
  t.after(() => module.close());
  return module;
}
const transform = (bridge, output = history()) => bridge.hooks["experimental.chat.messages.transform"]({}, output);

test("Magic Context off never loads the adapter and preserves today's history", async (t) => {
  const module = await fakeModule();
  t.after(() => module.close());
  const b = createBridge({ env: envFor(module.url), loadMagicContext: () => { throw Error("must not load"); } });
  const output = history();
  const expected = structuredClone(output);
  await transform(b, output);
  assert.deepEqual(output, expected);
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
    return { options, run() {}, isFallbackAdmissible() {}, recordProviderUsage() {}, onOutcome() {}, dispose() {} };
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
      isFallbackAdmissible() { return {admissible:false}; }, recordProviderUsage() {}, onOutcome() {}, dispose() {} };
  }`);
  const service = await relayService(t, (_call, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.end('{"source":"relay","code":"relay_unavailable"}');
  });
  const loaded = await loadPinnedAdapter({ ...binding, host_runner: file }, { settings: service.settings });
  await assert.rejects(loaded.run(), { source: "relay", code: "relay_unavailable" });
  assert.equal(service.calls.length, 1);
});
