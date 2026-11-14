// Whether a request has anything to ask the module for (asks.ts).
import assert from "node:assert/strict";
import { test } from "node:test";
import { createAsks, factsOf, followsToolResult } from "../asks.ts";
import type { Message } from "../render.ts";
import { fake } from "./fakes.ts";

const message = (role: string, text = "x") => fake<Message>({ role, content: [{ type: "text", text }] });
const loop = [message("assistant"), message("tool")];
const M = "anthropic/claude-opus-5-5";
const F = factsOf({ generation: 3, view_version: 7 });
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
  asks.sent("ses", asks.decide("ses", loop, true, M), {}, M, F);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  assert.equal(asks.decide("ses", prompt, true, M).must, "run_start");
  assert.equal(asks.decide("ses", loop, false, M).must, "nothing_to_join");
  // Another session knows nothing of this one's answer.
  assert.equal(asks.decide("other", loop, true, M).must, "no_facts");
  // An answer that says nothing (a module built before this) leaves the session asking.
  asks.sent("ses", asks.decide("ses", prompt, true, M), undefined, M, F);
  assert.equal(asks.decide("ses", loop, true, M).must, "no_facts");
});

test("a run with a limit asks at every request", () => {
  const asks = createAsks();
  asks.sent("ses", asks.decide("ses", prompt, true, M), { every_step: true }, M, F);
  assert.equal(asks.decide("ses", loop, true, M).must, "limit");
});

test("what a tool call's answer says waits makes the next request ask, and only an asked request clears it", () => {
  const asks = createAsks();
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M, F);
  asks.toolSettled("ses", undefined);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  asks.toolSettled("ses", "view");
  // A later call of the same reply that names nothing doesn't take it back.
  asks.toolSettled("ses", undefined);
  const decided = asks.decide("ses", loop, true, M);
  assert.equal(decided.must, "waits:view");
  // It is said even of a request that couldn't be joined anyway.
  assert.equal(asks.decide("ses", loop, false, M).must, "waits:view");
  asks.sent("ses", decided, {}, M, F);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
});

test("requests that did not ask use up the room the last answer gave, by the bytes they append", () => {
  const asks = createAsks();
  const bytes = Buffer.byteLength(JSON.stringify(loop));
  asks.sent("ses", asks.decide("ses", prompt, true, M), { room_bytes: bytes * 2 + 1 }, M, F);
  // Two requests fit under the room; the third would reach it.
  for (const _ of [1, 2]) {
    const decided = asks.decide("ses", loop, true, M);
    assert.deepEqual(decided, { must: undefined, bytes });
    asks.sent("ses", decided, { room_bytes: 5 }, M, F);
  }
  const third = asks.decide("ses", loop, true, M);
  assert.equal(third.must, "room");
  // Having asked, it starts again from the new answer.
  asks.sent("ses", third, { room_bytes: bytes + 1 }, M, F);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  // Bytes, not characters: a character of several bytes counts as that many.
  const wide = [message("assistant", "é".repeat(100)), message("tool")];
  assert.ok(asks.decide("ses", wide, true, M).bytes >= JSON.stringify(wide).length + 100);
});

test("a request to another model than the last asked one asks", () => {
  const asks = createAsks();
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M, F);
  assert.equal(asks.decide("ses", loop, true, M).must, undefined);
  assert.equal(asks.decide("ses", loop, true, "openai/gpt-6").must, "model");
});

test("an answer's members that differ from the last asked step's are named once", () => {
  const asks = createAsks();
  assert.deepEqual(asks.changed("ses", F), [], "a session that keeps nothing compares nothing");
  asks.sent("ses", asks.decide("ses", prompt, true, M), {}, M, factsOf({ generation: 3, view_version: 7, turn_notes: [{ id: "n1" }], report: { run_id: "run_1" } }));
  const same = factsOf({ generation: 3, view_version: 7, turn_notes: [{ id: "n1" }], report: { run_id: "run_1" } });
  assert.deepEqual(asks.changed("ses", same), []);
  // A member that appears, one that goes, and one whose value changes.
  const later = factsOf({ generation: 3, view_version: 8, cache: { keep_warm: "auto" }, report: { run_id: "run_1" } });
  assert.deepEqual(asks.changed("ses", later), ["view_version", "turn_notes", "cache"]);
  assert.deepEqual(asks.changed("ses", later), []);
});
