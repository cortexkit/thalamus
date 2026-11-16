// Whether a Pi model request has anything to ask the module for (head/asks.ts), and what
// a step reports about it (head/step.ts). The extension still asks every time; these
// check what it would have done and what it says it would have missed.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createAsks, factsOf, followsToolResult } from "../head/asks.ts";
import { createStep } from "../head/step.ts";
import type { EntryReader, StepOptions, Timing } from "../head/step.ts";
import type { ToMessages } from "../head/plan.ts";
import type { StepHeld } from "../wire.ts";
import type { TestEntry } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import { answering } from "./replay.ts";

const said = (role: string) => ({ role, content: [{ type: "text", text: "x" }] });
const loop = [said("assistant"), said("toolResult")];
const prompt = [said("assistant"), said("user")];
const M = "claude-opus-5-5";
const F = factsOf({ generation: 3, view_version: 7 });

test("a request follows a tool result when it appends a reply and its results, and nothing else", () => {
  assert.ok(followsToolResult(loop));
  assert.ok(followsToolResult([said("assistant"), said("toolResult"), said("toolResult")]));
  assert.ok(!followsToolResult(prompt));
  assert.ok(!followsToolResult([said("assistant")]));
  assert.ok(!followsToolResult([said("user"), said("toolResult")]));
  // An entry of the module's own (a custom message) is no part of a tool loop.
  assert.ok(!followsToolResult([said("assistant"), said("toolResult"), { type: "custom_message" }]));
  assert.ok(!followsToolResult([]));
});

test("a request asks until the module has said what it can check alone, and at every run's start", () => {
  const asks = createAsks();
  assert.equal(asks.decide("s", loop, true, M).must, "no_facts");
  asks.sent("s", asks.decide("s", loop, true, M), {}, M, F);
  assert.equal(asks.decide("s", loop, true, M).must, undefined);
  assert.equal(asks.decide("s", prompt, true, M).must, "run_start");
  assert.equal(asks.decide("s", loop, false, M).must, "nothing_to_join");
  assert.equal(asks.decide("s", loop, true, "gpt-6").must, "model");
  // An answer that says nothing (a module built before this) leaves the session asking.
  asks.sent("s", asks.decide("s", prompt, true, M), undefined, M, F);
  assert.equal(asks.decide("s", loop, true, M).must, "no_facts");
});

test("a run's start says whether its first request asks, and that is used up by one request", () => {
  const asks = createAsks();
  asks.sent("s", asks.decide("s", prompt, true, M), {}, M, F);
  asks.runStarted("s", { asks: null });
  const first = asks.decide("s", prompt, true, M);
  assert.equal(first.must, undefined);
  asks.sent("s", first, {}, M, F);
  assert.equal(asks.decide("s", prompt, true, M).must, "run_start", "used up by the run's first request");
  asks.runStarted("s", { asks: "setup" });
  assert.equal(asks.decide("s", prompt, true, M).must, "waits:run:setup");
  // A surface that couldn't be read, or says nothing, leaves the request asking.
  asks.sent("s", asks.decide("s", prompt, true, M), {}, M, F);
  asks.runStarted("s", undefined);
  assert.equal(asks.decide("s", prompt, true, M).must, "run_start");
});

test("what a tool call's answer says waits makes the next request ask, and a call with no answer does too", () => {
  const asks = createAsks();
  asks.sent("s", asks.decide("s", prompt, true, M), {}, M, F);
  asks.toolSettled("s", undefined);
  assert.equal(asks.decide("s", loop, true, M).must, undefined);
  asks.toolSettled("s", "send");
  asks.toolSettled("s", undefined);
  const decided = asks.decide("s", loop, true, M);
  assert.equal(decided.must, "waits:send");
  asks.sent("s", decided, {}, M, F);
  asks.toolSettled("s", "tool_answer_unknown");
  assert.equal(asks.decide("s", loop, true, M).must, "waits:tool_answer_unknown");
});

test("requests that did not ask use up the room the last answer gave, by the bytes they append", () => {
  const asks = createAsks();
  const bytes = Buffer.byteLength(JSON.stringify(loop));
  asks.sent("s", asks.decide("s", prompt, true, M), { room_bytes: bytes * 2 + 1 }, M, F);
  for (const _ of [1, 2]) {
    const decided = asks.decide("s", loop, true, M);
    assert.deepEqual(decided, { must: undefined, bytes });
    asks.sent("s", decided, { room_bytes: 5 }, M, F);
  }
  assert.equal(asks.decide("s", loop, true, M).must, "room");
});

// A session's step over a stand-in module that answers `held` beside the full plan.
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
const part = (id: string, tag: number, more: object = {}) => ({ id, tag, prefix: true, ...more });
const entry = (mid: string, ...parts: object[]) => ({ item: "entry", mid, parts });
const planOf = (through: string, last: number, ...items: object[]) => ({ items, through, last_tag: last });
const answerOf = (plan: object, more: object = {}) => ({ generation: 1, view_version: 3, render_epoch: 1, plan, asks: {}, ...more });

function session() {
  const asks = createAsks();
  let answer: unknown;
  const step = createStep(fake<StepOptions>({ helpers: { toMessages }, clean: async () => (text: string) => text,
    asks, session: "s", connection: {
      step: async (body: { held?: StepHeld }) => answering(answer, body, "beside"),
      stepRefused: async () => ({}), stepRendered: async () => ({}),
      available: async () => {}, inOutage: () => false, outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
    } }));
  const request = async (entries: readonly TestEntry[], next: unknown) => {
    answer = next;
    const timing: Timing = {};
    await step.render(fake({}), manager(entries), timing, M);
    return timing.asked;
  };
  return { asks, request };
}

const first = [message("a", null, "user", "one"), message("b", "a", "assistant", "two")];
const firstPlan = planOf("b", 2, entry("a", part("0", 1)), entry("b", part("0", 2)));
const looped = [...first, call("c", "b", "call-1"), result("d", "c", "call-1", "read it")];
const loopedPlan = planOf("d", 3, ...firstPlan.items, entry("c", part("call-1", 3)));

test("a step reports whether its request had to ask, and what an unasked one would have missed", async () => {
  const { asks, request } = session();
  const opened = await request(first, answerOf(firstPlan));
  assert.equal(opened?.must, "no_facts", "the session's first request knows nothing yet");
  // The call settled and its answer named nothing waiting: the next request needn't ask,
  // and the answer held nothing it would have missed.
  asks.toolSettled("s", undefined);
  const after = await request(looped, answerOf(loopedPlan));
  assert.equal(after?.must, undefined);
  assert.equal(after?.missed, undefined);
  assert.ok((after?.bytes ?? 0) > 0);
});

test("an unasked request names a send it would have missed, and a view applied since", async () => {
  const ride = { sender: "core", text: "a notice", text_bytes: 8 };
  const withRide = planOf("d", 3, ...firstPlan.items, entry("c", part("call-1", 3, { rides: [ride] })));
  const riding = session();
  await riding.request(first, answerOf(firstPlan));
  riding.asks.toolSettled("s", undefined);
  assert.equal((await riding.request(looped, answerOf(withRide)))?.missed, "ride");
  const viewed = session();
  await viewed.request(first, answerOf(firstPlan));
  viewed.asks.toolSettled("s", undefined);
  const missed = (await viewed.request(looped, answerOf(loopedPlan, { view_version: 4 })))?.missed ?? "";
  assert.ok(missed.startsWith("held:"), missed);
  assert.ok(missed.includes("changed:view_version"), missed);
});
