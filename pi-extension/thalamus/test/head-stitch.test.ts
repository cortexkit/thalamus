// Joining a request from the one before it (head/stitch.ts): what the renderer reports
// about each request once it has gone out. The full render is what goes out in every
// case; these tests read only the comparison.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createStep } from "../head/step.ts";
import type { EntryReader, StepOptions } from "../head/step.ts";
import type { ToMessages } from "../head/plan.ts";
import type { StepRenderedBody } from "../wire.ts";
import type { TestEntry } from "./fake-pi.ts";
import { fake } from "./fakes.ts";

const message = (id: string, parentId: string | null, role: string, text: string): TestEntry =>
  ({ type: "message", id, parentId, message: { role, content: [{ type: "text", text }] } });
const call = (id: string, parentId: string | null, callId: string): TestEntry => ({ type: "message", id, parentId,
  message: { role: "assistant", content: [{ type: "toolCall", id: callId, name: "read", arguments: {} }] } });
const result = (id: string, parentId: string | null, callId: string, text: string): TestEntry => ({ type: "message", id, parentId,
  message: { role: "toolResult", toolCallId: callId, content: [{ type: "text", text }] } });
function manager(entries: readonly TestEntry[]) {
  const byId = new Map(entries.map((entry) => [entry.id, entry]));
  return fake<EntryReader>({ getLeafId: () => entries.at(-1)?.id ?? null, getEntry: (id: string) => byId.get(id) });
}
const toMessages: ToMessages = (entry) => (entry.type === "message" ? [entry.message] : []);
const clean = async () => (text: string) => text;
// A plan part numbered `tag`, as the module plans a text part or a tool call.
const part = (id: string, tag: number, more: object = {}) => ({ id, tag, prefix: true, ...more });
const entry = (mid: string, ...parts: object[]) => ({ item: "entry", mid, parts });

// A session's renderer over a stand-in module. `request(entries, answer)` renders one
// request and answers what the renderer reported about joining it.
function session() {
  let answer: unknown;
  let reported: (report: StepRenderedBody) => void = () => {};
  const step = createStep(fake<StepOptions>({ helpers: { toMessages }, clean, connection: {
    step: async () => answer, stepRefused: async () => ({}),
    stepRendered: async (report: StepRenderedBody) => { reported(report); return {}; },
    available: async () => {}, inOutage: () => false, outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
  } }));
  return async (entries: readonly TestEntry[], next: unknown) => {
    answer = next;
    const messages = await step.render(fake({}), manager(entries));
    const report = new Promise<StepRenderedBody>((resolve) => { reported = resolve; });
    step.rendered({ elapsed_ms: 0, wait_ms: 0, entries: 0, view_version: null, cached: false });
    return { messages, joined: (await report).joined };
  };
}

const first = [message("a", null, "user", "one"), message("b", "a", "assistant", "two")];
const planOf = (through: string, last: number, ...items: object[]) => ({ items, through, last_tag: last });
const firstPlan = planOf("b", 2, entry("a", part("0", 1)), entry("b", part("0", 2)));

test("a request is the last one plus the new entries, numbered by counting on", async () => {
  const request = session();
  assert.deepEqual((await request(first, { view_version: 3, plan: firstPlan })).joined, { not: "nothing_kept" });
  // Two more entries, which the module numbers 3 and 4, as counting on from 2 does.
  const second = [...first, message("c", "b", "user", "three"), message("d", "c", "assistant", "four")];
  const plan = planOf("d", 4, ...firstPlan.items, entry("c", part("0", 3)), entry("d", part("0", 4)));
  const { messages, joined } = await request(second, { view_version: 3, plan });
  assert.deepEqual(joined, { tail: 2 });
  assert.equal(JSON.stringify(messages).includes("\u00a74\u00a7 four"), true, "the full render is what went out");
  // A tool call and its result arrive together and follow the kept messages.
  const third = [...second, call("e", "d", "call-1"), result("f", "e", "call-1", "read it")];
  const withCall = planOf("f", 5, ...plan.items, entry("e", part("call-1", 5)));
  assert.deepEqual((await request(third, { view_version: 3, plan: withCall })).joined, { tail: 2 });
});

test("another view, or rendering rules, are named and nothing is compared", async () => {
  const request = session();
  await request(first, { view_version: 3, plan: firstPlan });
  assert.deepEqual((await request(first, { view_version: 4, plan: firstPlan })).joined, { not: "view" });
  assert.deepEqual((await request(first, { view_version: 4, plan: firstPlan, render_epoch: 3 })).joined, { not: "epoch" });
  assert.deepEqual((await request(first, { view_version: 4, plan: firstPlan, render_epoch: 3 })).joined, { tail: 0 });
});

test("a request with no plan forgets what was kept", async () => {
  const request = session();
  await request(first, { view_version: 3, plan: firstPlan });
  assert.equal((await request(first, { view_version: null })).joined, undefined, "nothing to compare without a plan");
  assert.deepEqual((await request(first, { view_version: 3, plan: firstPlan })).joined, { not: "nothing_kept" });
});

test("a difference is placed in the part already sent or in the appended part", async () => {
  const more = [...first, message("c", "b", "user", "three")];
  // The module gives the new entry a number counting on would not.
  let request = session();
  await request(first, { view_version: 3, plan: firstPlan });
  const odd = planOf("c", 9, ...firstPlan.items, entry("c", part("0", 9)));
  assert.deepEqual((await request(more, { view_version: 3, plan: odd })).joined, { tail: 1, differ: { at: 2, in: "appended" } });
  // The same view now renders an entry already sent another way.
  request = session();
  await request(first, { view_version: 3, plan: firstPlan });
  const changed = planOf("c", 3, entry("a", part("0", 1, { replace: [{ field: "text", value: "changed" }] })), entry("b", part("0", 2)), entry("c", part("0", 3)));
  assert.deepEqual((await request(more, { view_version: 3, plan: changed })).joined, { tail: 1, differ: { at: 0, in: "sent" } });
});

test("what can't follow the kept messages is named", async () => {
  // A result stored after the request that sent its call goes right after that call.
  let request = session();
  const called = [...first, call("c", "b", "call-1")];
  await request(called, { view_version: 3, plan: planOf("c", 3, ...firstPlan.items, entry("c", part("call-1", 3))) });
  const answered = [...called, result("d", "c", "call-1", "late")];
  const plan = planOf("d", 3, ...firstPlan.items, entry("c", part("call-1", 3)));
  assert.deepEqual((await request(answered, { view_version: 3, plan })).joined, { not: "result_for_sent_call" });
  // Pi's path moved to a branch that doesn't hold the last entry sent.
  request = session();
  await request(first, { view_version: 3, plan: firstPlan });
  const branch = [first[0]!, message("x", "a", "assistant", "another way")];
  const branched = planOf("x", 2, entry("a", part("0", 1)), entry("x", part("0", 2)));
  assert.deepEqual((await request(branch, { view_version: 3, plan: branched })).joined, { not: "end_gone" });
});
