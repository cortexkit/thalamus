import assert from "node:assert/strict";
import { test } from "node:test";
import { renderWithPlan, trace } from "../render.mjs";

// Stored rows as OpenCode 2's API serves them, and the request messages OpenCode builds
// from them (`to-llm-message.ts`): a user prompt, an assistant step with a reasoning
// item, an empty text item, text and a tool whose result is its own message, and a
// newer prompt the plan doesn't cover yet.
const rows = [
  { id: "u1", type: "user", text: "Please look at the repo.", files: [] },
  {
    id: "a1",
    type: "assistant",
    content: [
      { type: "reasoning", text: "thinking" },
      { type: "text", text: "" },
      { type: "text", text: "\u00a79\u00a7 Looking now." },
      { type: "tool", id: "call_1", name: "read", state: { status: "completed", input: { path: "a" }, content: [] } },
    ],
  },
  { id: "u2", type: "user", text: "Thanks.", files: [] },
];
const messages = [
  { id: "u1", role: "user", content: [{ type: "text", text: "Please look at the repo." }] },
  {
    id: "a1",
    role: "assistant",
    content: [
      { type: "reasoning", text: "thinking", providerMetadata: { anthropic: { signature: "sig" } } },
      { type: "text", text: "\u00a79\u00a7 Looking now." },
      { type: "tool-call", id: "call_1", name: "read", input: { path: "a" } },
    ],
  },
  { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "read", result: { type: "text", value: "file a" } }] },
  { id: "u2", role: "user", content: [{ type: "text", text: "Thanks." }] },
];
const clean = (text) => text.replace(/^\u00a7\d+\u00a7 /, "");

test("each request message is traced to its row and parts", () => {
  const traced = trace(messages, rows);
  assert.deepEqual(traced.map(({ owner, ids }) => [owner, ids]), [
    ["u1", ["text"]],
    ["a1", ["0", "2", "3"]],
    ["a1", ["3"]],
    ["u2", ["text"]],
  ]);
});

test("the plan's inserts, drops, replaces and numbers are applied to OpenCode's own messages", () => {
  const plan = {
    items: [
      { id: "head", item: "insert", role: "user", texts: ["What came before."] },
      { item: "entry", mid: "a1", parts: [
        { id: "0", prefix: false },
        { id: "2", prefix: true, tag: 7 },
        { id: "3", prefix: true, tag: 8, replace: [{ field: "output", value: "[dropped]" }] },
      ] },
    ],
    drop: {},
    through: "a1",
    last_tag: 8,
  };
  const out = renderWithPlan(messages, rows, plan, clean);
  assert.deepEqual(out.map((message) => message.id ?? message.role), ["user", "a1", "tool", "u2"]);
  assert.deepEqual(out[0].content, [{ type: "text", text: "What came before." }]);
  // The reasoning part goes out as OpenCode built it, signature and all.
  assert.equal(out[1].content[0], messages[1].content[0]);
  assert.equal(out[1].content[1].text, "\u00a77\u00a7 Looking now.");
  assert.deepEqual(out[2].content[0].result, { type: "text", value: "\u00a78\u00a7 [dropped]" });
  // Newer than the plan: as OpenCode built it.
  assert.equal(out[3], messages[3]);
});

test("a dropped tool part leaves out its call and its result", () => {
  const plan = {
    items: [{ item: "entry", mid: "a1", parts: [{ id: "0", prefix: false }, { id: "2", prefix: false }] }],
    drop: { a1: ["3"] },
    through: "u2",
    last_tag: 0,
  };
  const out = renderWithPlan(messages, rows, plan, clean);
  assert.deepEqual(out.map((message) => message.id ?? message.role), ["a1"]);
  assert.deepEqual(out[0].content.map((part) => part.type), ["reasoning", "text"]);
});

test("a plan naming a message the request didn't load is refused", () => {
  const plan = { items: [{ item: "entry", mid: "gone", parts: [] }], drop: {}, through: "a1", last_tag: 0 };
  assert.throws(() => renderWithPlan(messages, rows, plan, clean), { code: "plan_stale" });
});

test("a request part no row accounts for is refused", () => {
  const changed = structuredClone(messages);
  changed[1].content[1].text = "something OpenCode never stored";
  assert.throws(() => trace(changed, rows), { code: "plan_stale" });
});
