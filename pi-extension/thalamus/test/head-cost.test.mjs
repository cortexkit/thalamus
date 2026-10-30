import assert from "node:assert/strict";
import test from "node:test";
import { buildSessionProjection, convertToLlm, sessionEntryToContextMessages } from "@earendil-works/pi-coding-agent";
import { createStepCost, assertStepCost } from "../head/cost.mjs";
import { createWindow, registerWindow } from "../head/window.mjs";
import { createRenderer } from "../head/render.mjs";
import { FakeSessionManager, message } from "./fake-pi.mjs";

test("pi_step_counters_do_not_depend_on_session_length", async (t) => {
  async function run(n) {
    const entries = Array.from({ length: n }, (_, i) => message(`m${i}`, i ? `m${i - 1}` : null));
    if (n > 1000) entries.push({ type: "compaction", id: "cut", parentId: `m${n - 1}`,
      firstKeptEntryId: `m${n - 1000}`, summary: "bounded window", tokensBefore: n });
    const manager = new FakeSessionManager(entries);
    const cost = createStepCost();
    const handlers = new Map();
    const pi = { on: (name, handler) => handlers.set(name, handler) };
    let ordinal = n;
    const state = { lineage: "cost", first_ordinal: n - 1000, render_tags: true,
      view: { view_version: 0, edits: [] } };
    const session = { connection: {}, initial: state };
    const registered = registerWindow(pi, { head: { session: () => session },
      create: () => createWindow({ initial: state, renderer: createRenderer({
        entryToMessages: sessionEntryToContextMessages, project: cost.projection(buildSessionProjection), convertToLlm }),
      client: cost.client({ async batch(batch) {
        return { accepted: true, assigned: batch.messages.map(({ mid }) => ({ mid, ordinal: ordinal++ })) };
      } }) }) });
    const ctx = { sessionManager: cost.manager(manager) };
    handlers.get("context")({ messages: [] }, ctx);
    const active = registered.window(manager.sessionID);
    t.after(() => active.queue.close());
    await active.queue.idle();
    const result = [];
    for (let i = 0; i < 12; i++) {
      const delta = i % 3 + 1;
      for (let d = 0; d < delta; d++) manager.append(message(`new-${i}-${d}`, manager.getLeafId()));
      const measured = cost.hook(() => {
        if (process.env.THALAMUS_PI_COST_RED_GET_BRANCH === "1") ctx.sessionManager.getBranch();
        return handlers.get("context")({ messages: [] }, ctx);
      });
      await active.queue.idle();
      assertStepCost(measured.counters, delta, 0);
      assert.equal(measured.counters.getEntry, delta + 1);
      result.push(measured.counters);
    }
    return result;
  }
  assert.deepEqual(await run(1000), await run(20_000));
});

test("cost instrumentation observes serialization, traversal, projection and synchronous module calls", () => {
  const cost = createStepCost();
  const row = message("m");
  const manager = cost.manager(new FakeSessionManager([row]));
  const client = cost.client({ batch() {} });
  const measured = cost.hook(() => {
    manager.getBranch();
    manager.getEntries();
    cost.projection(() => {})();
    JSON.stringify({ messages: [row] });
    client.batch();
    return Promise.resolve();
  });
  assert.equal(measured.counters.getBranch, 1);
  assert.ok(measured.counters.getEntry >= 1, "nested manager lookups must also be observed");
  assert.equal(measured.counters.getEntries, 1);
  assert.equal(measured.counters.buildSessionProjection, 1);
  assert.equal(measured.counters.serializedMessages, 1);
  assert.equal(measured.counters.moduleCallsInHook, 1);
  assert.equal(measured.counters.asyncHooks, 1);
  assert.throws(() => assertStepCost(measured.counters, 0, 0));
  assert.throws(() => assertStepCost({ ...measured.counters, getEntry: 0, getBranch: 0,
    getEntries: 0, buildSessionProjection: 0, serializedMessages: 0, moduleCallsInHook: 0, asyncHooks: 0 }, 1, 6));
});
