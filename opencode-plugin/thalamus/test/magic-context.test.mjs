import test from "node:test";
import assert from "node:assert/strict";
import { createBridge } from "../bridge.mjs";
import { magicContextLane, ORDINARY_STEP_MS, REBUILD_STEP_MS } from "../magic-context.mjs";
import { fakeModule, envFor, history } from "./helpers.mjs";

const binding = {
  enabled: true, session: "ses_test", harness: "opencode", project_root: "/scratch/project",
  host_runner: "/scratch/host-runner.js", storage_dir: "/scratch/mc", config_path: "/scratch/mc.jsonc",
  subc: { connection_file: "/scratch/subc-connection.json" },
  serializer_profile: "opencode-aisdk", observation: "answer",
};
function adapter(overrides = {}) {
  return {
    run: async ({ messages }) => structuredClone(messages),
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
      return view;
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

test("committed transform reaches the outgoing view only after run resolves", async (t) => {
  const module = await service(t);
  let commit;
  const held = new Promise((resolve) => { commit = resolve; });
  let durable = false;
  const b = createBridge({ env: envFor(module.url), report: () => {}, loadMagicContext: async () => adapter({
    async run({ messages }) {
      await held;
      durable = true;
      const view = structuredClone(messages);
      view[0].parts[0].text = "MC_TRANSFORM";
      return view;
    },
  }) });
  const output = history();
  const pending = transform(b, output);
  assert.equal(output.messages[0].parts[0].text, "PRIVATE_HISTORY");
  commit();
  await pending;
  assert.equal(durable, true);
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

test("ordinary and rebuild budgets expire through fallback without accepting a late view", async () => {
  assert.equal(ORDINARY_STEP_MS, 5_000);
  assert.equal(REBUILD_STEP_MS, 30_000);
  for (const kind of ["ordinary", "bootstrap", "rebuild"]) {
    const budget = kind === "ordinary" ? ORDINARY_STEP_MS : REBUILD_STEP_MS;
    let calls = 0;
    let fallback = 0;
    const lane = magicContextLane(adapter({
      run: async ({ signal }) => { assert.equal(signal.aborted, false); return new Promise(() => {}); },
      isFallbackAdmissible: () => { fallback++; return { admissible: false, reason: "fit_unproven" }; },
    }), { now: () => calls++ === 0 ? 0 : budget });
    await assert.rejects(lane.transform({ kind }), { code: "magic_context_fallback_refused" });
    assert.equal(fallback, 1);
  }
});

test("usage evidence is passed to MC with the exact sent prefix model and envelope", () => {
  const evidence = { view: history().messages, model: "probe/probe", envelope: { system: ["system"], tools: ["tool"] }, usage: { input: 42, cache_read: 3, cache_write: 2 } };
  let received;
  const lane = magicContextLane(adapter({ recordProviderUsage: (value) => { received = value; } }));
  lane.recordProviderUsage(evidence);
  assert.strictEqual(received, evidence);
});
