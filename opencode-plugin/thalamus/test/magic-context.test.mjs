import test from "node:test";
import assert from "node:assert/strict";
import { createBridge } from "../bridge.mjs";
import { magicContextLane, loadPinnedAdapter, STEP_WATCHDOG_MS } from "../magic-context.mjs";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fakeModule, envFor, history } from "./helpers.mjs";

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
  const loaded = await loadPinnedAdapter({ ...binding, host_runner: file }, { openCodeClient: client });
  assert.deepEqual(loaded.options, {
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
