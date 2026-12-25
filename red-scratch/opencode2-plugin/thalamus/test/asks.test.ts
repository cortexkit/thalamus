// Whether a request has anything to ask the module for (asks.ts).
import assert from "node:assert/strict";
import { test } from "node:test";
import { createAsks, followsToolResult } from "../asks.ts";
import type { Message } from "../render.ts";
import { fake } from "./fakes.ts";

const message = (role: string, text = "x") => fake<Message>({ role, content: [{ type: "text", text }] });
const loop = [message("assistant"), message("tool")];
const M = "anthropic/claude-opus-5-5";
const prompt = [message("assistant"), message("user")];

test("a request follows a tool result when it appends a reply and its results, and nothing else", () => {
  assert.ok(followsToolResult(loop));
  assert.ok(followsToolResult([message("assistant"), message("tool"), message("tool")]));
  assert.ok(!followsToolResult(prompt));
  assert.ok(!followsToolResult([message("assistant")]));
  assert.ok(!followsToolResult([message("user"), message("tool")]));
  assert.ok(!followsToolResult([]));
});

test("a request asks until the module has said what it can check alone, and at every run's start", () => {
  const asks = createAsks();
  assert.equal(asks.decide("ses", loop, true, M).must, "no_facts");
  asks.sent("ses", asks.decide("ses", loop, true, M), {}, M);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  assert.equal(asks.decide("ses", prompt, true, M).must, "run_start");
  assert.equal(asks.decide("ses", loop, false, M).must, "nothing_to_join");
  // Another session knows nothing of this one's answer.
  assert.equal(asks.decide("other", loop, true, M).must, "no_facts");
  // An answer that says nothing (a module built before this) leaves the session asking.
  asks.sent("ses", asks.decide("ses", prompt, true, M), undefined, M);
  assert.equal(asks.decide("ses", loop, true, M).must, "no_facts");
});

test("a run's first request need not ask once the prompt's admission said nothing waits, and that is used up by one request", () => {
  const asks = createAsks();
  // A session the plugin knows nothing of keeps asking, whatever an admission says.
  asks.admitted("ses", { asks: null });
  assert.equal(asks.decide("ses", prompt, true, M).must, "no_facts");
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M);
  // The next run: its prompt's admission said nothing waits.
  asks.admitted("ses", { asks: null });
  const first = asks.decide("ses", prompt, true, M);
  assert.equal(first.must, undefined);
  asks.sent("ses", first, undefined, M);
  // Used up: a later prompt whose admission said nothing (OpenCode continuing a reply
  // by itself has no admission at all) asks as before.
  assert.equal(asks.decide("ses", prompt, true, M).must, "run_start");
  // An admission that names a reason makes the run's first request ask, with the reason.
  asks.admitted("ses", { asks: "plan" });
  assert.equal(asks.decide("ses", prompt, true, M).must, "waits:run:plan");
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M);
  // An answer without the member (a module built before this) changes nothing.
  asks.admitted("ses", undefined);
  assert.equal(asks.decide("ses", prompt, true, M).must, "run_start");
  asks.admitted("ses", {});
  assert.equal(asks.decide("ses", prompt, true, M).must, "run_start");
  // A plan generation or tools other than the kept request's make the run's first
  // request ask, even when the admission names nothing waiting; a reason it names comes
  // first.
  asks.admitted("ses", { asks: null }, "plan_changed");
  assert.equal(asks.decide("ses", prompt, true, M).must, "waits:run:plan_changed");
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M);
  asks.admitted("ses", { asks: null }, "tools_changed");
  assert.equal(asks.decide("ses", prompt, true, M).must, "waits:run:tools_changed");
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M);
  asks.admitted("ses", { asks: "setup" }, "plan_changed");
  assert.equal(asks.decide("ses", prompt, true, M).must, "waits:run:setup");
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M);
  // Another model, a limit and the room still make such a request ask.
  asks.admitted("ses", { asks: null });
  assert.equal(asks.decide("ses", prompt, true, "openai/gpt-6").must, "model");
});

test("a run with a limit asks at every request", () => {
  const asks = createAsks();
  asks.sent("ses", asks.decide("ses", prompt, true, M), { every_step: true }, M);
  assert.equal(asks.decide("ses", loop, true, M).must, "limit");
});

test("what a tool call's answer says waits makes the next request ask, and only an asked request clears it", () => {
  const asks = createAsks();
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M);
  asks.toolSettled("ses", undefined);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  asks.toolSettled("ses", "view");
  // A later call of the same reply that names nothing doesn't take it back.
  asks.toolSettled("ses", undefined);
  const decided = asks.decide("ses", loop, true, M);
  assert.equal(decided.must, "waits:view");
  // It is said even of a request that couldn't be joined anyway.
  assert.equal(asks.decide("ses", loop, false, M).must, "waits:view");
  asks.sent("ses", decided, {}, M);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
});

test("requests that did not ask use up the room the last answer gave, by the bytes they append", () => {
  const asks = createAsks();
  const bytes = Buffer.byteLength(JSON.stringify(loop));
  asks.sent("ses", asks.decide("ses", prompt, true, M), { room_bytes: bytes * 2 + 1 }, M);
  // Two requests fit under the room; the third would reach it.
  for (const _ of [1, 2]) {
    const decided = asks.decide("ses", loop, true, M);
    assert.deepEqual(decided, { must: undefined, bytes });
    asks.sent("ses", decided, { room_bytes: 5 }, M);
  }
  const third = asks.decide("ses", loop, true, M);
  assert.equal(third.must, "room");
  // Having asked, it starts again from the new answer.
  asks.sent("ses", third, { room_bytes: bytes + 1 }, M);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  // Bytes, not characters: a character of several bytes counts as that many.
  const wide = [message("assistant", "é".repeat(100)), message("tool")];
  assert.ok(asks.decide("ses", wide, true, M).bytes >= JSON.stringify(wide).length + 100);
});

test("a request to another model than the last asked one asks", () => {
  const asks = createAsks();
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  assert.equal(asks.decide("ses", loop, true, "openai/gpt-6").must, "model");
});

// Runner contract §14.7: a reply cut off at its output limit mid-call leaves a result
// OpenCode wrote itself, for a call the module never answered. The module counts such
// replies in a row and ends the run at the third, so that request asks.
test("a request carrying the result of a call the module never answered asks", () => {
  const result = (id: string) => fake<Message>({ role: "tool", content: [{ type: "tool-result", id, result: { type: "text", value: "x" } }] });
  const call = fake<Message>({ role: "assistant", content: [{ type: "tool-call", id: "c1", name: "read", input: {} }] });
  const asks = createAsks();
  asks.sent("ses", asks.decide("ses", loop, true, M), {}, M);
  asks.toolSettled("ses", undefined, "c1");
  assert.equal(asks.decide("ses", [call, result("c1")], true, M).must, undefined);
  assert.equal(asks.decide("ses", [call, result("c1"), result("c2")], true, M).must, "unanswered_call");
  // Answers count only for the request that follows them.
  asks.sent("ses", asks.decide("ses", [call, result("c1")], true, M), {}, M);
  assert.equal(asks.decide("ses", [call, result("c1")], true, M).must, "unanswered_call");
});
