import assert from "node:assert/strict";
import { test } from "node:test";
import { renderWithPlan, trace, withRides } from "../render.mjs";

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

test("a replaced input field changes the call's input and leaves its result alone", () => {
  const plan = {
    items: [{ item: "entry", mid: "a1", parts: [
      { id: "0", prefix: false },
      { id: "2", prefix: false },
      { id: "3", prefix: false, replace: [{ field: "input.path", value: "[trimmed]" }] },
    ] }],
    drop: {},
    through: "a1",
    last_tag: 0,
  };
  const out = renderWithPlan(messages, rows, plan, clean);
  assert.deepEqual(out.map((message) => message.id ?? message.role), ["a1", "tool", "u2"]);
  assert.deepEqual(out[0].content[2].input, { path: "[trimmed]" });
  assert.deepEqual(out[1].content[0].result, { type: "text", value: "file a" });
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

test("an effort marker goes with the model switch row it comes from", () => {
  // A model switch that changes only the effort (a moved head switched to its launch
  // variant): OpenCode stores agent and model switch rows, and sends the model switch as
  // a system message holding one effort item, with no id.
  const switched = [
    ...rows.slice(0, 2),
    { id: "as1", type: "agent-switched", agent: "build" },
    { id: "ms1", type: "model-switched", model: { providerID: "anthropic", id: "opus", variant: "high" } },
    rows[2],
  ];
  const effort = { role: "system", content: [{ type: "effort", effort: "high", previous: "max" }] };
  const request = [...messages.slice(0, 3), effort, messages[3]];
  const traced = trace(request, switched);
  assert.deepEqual(traced.map(({ owner }) => owner), ["u1", "a1", "a1", "ms1", "u2"]);
  assert.deepEqual(traced[3].ids, [null]);

  // Newer than the plan, it goes out as OpenCode built it, in its place.
  const plan = {
    items: [{ item: "entry", mid: "a1", parts: [{ id: "0", prefix: false }, { id: "2", prefix: false }, { id: "3", prefix: false }] }],
    drop: {},
    through: "a1",
    last_tag: 0,
  };
  const out = renderWithPlan(request, switched, plan, clean);
  assert.deepEqual(out.map((message) => message.id ?? message.role), ["a1", "tool", "system", "u2"]);
  assert.equal(out[2], effort);

  // Without a model switch row to come from, it is refused.
  assert.throws(() => trace(request, rows), { code: "plan_stale" });
});

test("a request part no row accounts for is refused", () => {
  const changed = structuredClone(messages);
  changed[1].content[1].text = "something OpenCode never stored";
  assert.throws(() => trace(changed, rows), { code: "plan_stale" });
});

test("a ride's text follows its call's result, and only that call's", () => {
  const rows = [
    { id: "msg_u", type: "user", text: "go" },
    { id: "msg_a", type: "assistant", finish: "tool-calls", content: [
      { type: "tool", id: "call_1" }, { type: "tool", id: "call_2" }, { type: "tool", id: "call_3" },
    ] },
  ];
  const messages = [
    { role: "user", content: "go" },
    { role: "assistant", content: [{ type: "tool-call", id: "call_1" }, { type: "tool-call", id: "call_2" }, { type: "tool-call", id: "call_3" }] },
    { role: "tool", content: [
      { type: "tool-result", id: "call_1", result: { type: "text", value: "one" } },
      { type: "tool-result", id: "call_2", result: { type: "content", value: [{ type: "text", text: "two" }] } },
      { type: "tool-result", id: "call_3", result: { type: "error-text", error: "three" } },
    ] },
  ];
  const rides = [
    { call_key: "msg_a/call_1", text: "\n\nfirst" },
    { call_key: "msg_a/call_1", text: "\n\nsecond" },
    { call_key: "msg_a/call_2", text: "\n\nnote" },
    { call_key: "msg_a/call_3", text: "\n\nafter error" },
    { call_key: "msg_gone/call_9", text: "\n\nnot in this request" },
  ];
  const out = withRides(messages, rows, rides);
  const results = out[2].content.map((part) => part.result);
  assert.deepEqual(results[0], { type: "text", value: "one\n\nfirst\n\nsecond" });
  assert.deepEqual(results[1], { type: "content", value: [{ type: "text", text: "two\n\nnote" }] });
  assert.deepEqual(results[2], { type: "error-text", error: "three\n\nafter error" });
  assert.equal(out[0], messages[0], "messages without a ride are the same objects");
  assert.equal(out[1], messages[1]);
  assert.deepEqual(withRides(messages, rows, []), messages);
});

