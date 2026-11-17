import assert from "node:assert/strict";
import test from "node:test";
import type { TestContext } from "node:test";
import { OUTAGE_MS } from "../head/connect.ts";
import { createStep } from "../head/step.ts";
import type { StepAnswer, StepRefusedBody } from "../wire.ts";
import { within } from "../shim/deadline.ts";

// A module with a pending step, an outage the test controls, and the connection's
// outage budget. The clock advances only when the test ticks it.
function pendingStep(t: TestContext) {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 0 });
  let answer!: (value: StepAnswer) => void;
  const requested = new Promise<StepAnswer>((resolve) => { answer = resolve; });
  let since: number | undefined;
  let count = 0;
  let endedAt = 0;
  let returned!: () => void;
  let returning: Promise<void>;
  const refusals: StepRefusedBody[] = [];
  const connection = {
    step: async () => requested,
    stepRefused: async (payload: StepRefusedBody) => { refusals.push(payload); },
    stepRendered: async () => {},
    renderFailed: async () => ({}),
    available: async () => {
      if (since !== undefined) await within(returning, since + OUTAGE_MS, Date.now).catch(() => {
        throw Object.assign(new Error("thalamus_unavailable"), { code: "thalamus_unavailable" });
      });
    },
    inOutage: () => since !== undefined,
    outageRecovery: () => ({ count, elapsedMs: Date.now() - endedAt }),
  };
  const step = createStep({ connection, helpers: { toMessages: () => [] } });
  const rendered = step.render({}, { getLeafId: () => null, getEntry: () => undefined });
  let settled = false;
  void rendered.then(() => { settled = true; }, () => { settled = true; });
  return {
    rendered, refusals, settled: () => settled,
    away() {
      assert.equal(since, undefined);
      since = Date.now();
      returning = new Promise<void>((resolve) => { returned = resolve; });
    },
    back() {
      assert.notEqual(since, undefined);
      since = undefined;
      count += 1;
      endedAt = Date.now();
      returned();
    },
    answer: () => answer({}),
    async tick(ms: number) {
      t.mock.timers.tick(ms);
      // Let the deadline races, renderer and refusal report settle before inspecting them.
      for (let i = 0; i < 20; i += 1) await Promise.resolve();
    },
  };
}

test("a step gets a full answer window after an outage from second 5 to second 25", async (t) => {
  const module = pendingStep(t);
  await module.tick(0);
  await module.tick(5_000);
  module.away();
  await module.tick(20_000);
  module.back();
  await module.tick(5_000);
  await module.tick(7_000);
  module.answer();
  await assert.doesNotReject(module.rendered);
  assert.deepEqual(module.refusals, []);
});

test("a reachable module taking 31 seconds still ends the step as deadline", async (t) => {
  const module = pendingStep(t);
  await module.tick(0);
  await module.tick(29_999);
  assert.equal(module.settled(), false);
  await module.tick(1);
  await assert.rejects(module.rendered, { code: "deadline" });
  await module.tick(1_000);
  module.answer();
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["deadline"]);
});

test("a recovered module taking 31 seconds ends the step exactly 30 seconds after recovery", async (t) => {
  const module = pendingStep(t);
  await module.tick(0);
  await module.tick(5_000);
  module.away();
  await module.tick(20_000);
  module.back();
  await module.tick(5_000);
  await module.tick(24_999);
  assert.equal(module.settled(), false);
  await module.tick(1);
  await assert.rejects(module.rendered, { code: "deadline" });
  await module.tick(1_000);
  module.answer();
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["deadline"]);
});

test("two outages each restart the same step's answer window", async (t) => {
  const module = pendingStep(t);
  await module.tick(0);
  await module.tick(5_000);
  module.away();
  await module.tick(20_000);
  module.back();
  await module.tick(5_000);
  await module.tick(10_000);
  module.away();
  await module.tick(10_000);
  module.back();
  await module.tick(5_000);
  await module.tick(21_000);
  module.answer();
  await assert.doesNotReject(module.rendered);
  assert.deepEqual(module.refusals, []);
});

test("an outage spanning the old step window still gets a full window when it ends", async (t) => {
  const module = pendingStep(t);
  await module.tick(0);
  await module.tick(5_000);
  module.away();
  await module.tick(25_000);
  assert.equal(module.settled(), false);
  await module.tick(15_000);
  module.back();
  await module.tick(0);
  await module.tick(29_999);
  assert.equal(module.settled(), false);
  await module.tick(1);
  await assert.rejects(module.rendered, { code: "deadline" });
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["deadline"]);
});

test("a module that never returns still ends the step at the outage's own budget", async (t) => {
  const module = pendingStep(t);
  await module.tick(0);
  await module.tick(5_000);
  module.away();
  await module.tick(25_000);
  await module.tick(OUTAGE_MS - 25_000 - 1);
  assert.equal(module.settled(), false);
  await module.tick(1);
  await assert.rejects(module.rendered, { code: "thalamus_unavailable" });
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["thalamus_unavailable"]);
});

test("recoveries every 20 seconds cannot extend a step past one outage budget plus one answer window", async (t) => {
  const module = pendingStep(t);
  await module.tick(0);
  for (let endedAt = 20_000; endedAt <= 320_000; endedAt += 20_000) {
    await module.tick(15_000);
    module.away();
    await module.tick(5_000);
    module.back();
    await module.tick(0);
    assert.equal(module.settled(), false, `the step ended at recovery ${endedAt}`);
  }
  await module.tick(9_999);
  assert.equal(module.settled(), false, "the recovery at second 300 still gets its full window");
  await module.tick(1);
  assert.equal(Date.now(), OUTAGE_MS + 30_000);
  assert.equal(module.settled(), true, "the step outlived the outage budget plus one answer window");
  await assert.rejects(module.rendered, { code: "deadline" });
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["deadline"]);
});
