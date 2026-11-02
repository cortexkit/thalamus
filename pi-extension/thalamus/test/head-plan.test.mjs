import { test } from "node:test";
import assert from "node:assert/strict";

import { renderWithPlan } from "../head/plan.mjs";

const S = "\u00a7";
// Stand-ins: the library's `clean_reply` drops a leading number, and an entry's context
// messages are its stored message. The real ones are the library's and Pi's own.
const clean = (text) => text.replace(new RegExp(`^${S}\\d+${S}\\s*`), "").trim();
const toMessages = (entry) => (entry.type === "message" ? [entry.message] : []);
const options = { clean, toMessages };

const row = (id, message) => ({ id, entry: { type: "message", id, message } });
const entry = (mid, parts) => ({ item: "entry", ordinal: 0, mid, parts });
const keep = (id, tag, extra = {}) => ({ id, tag, prefix: tag != null, ...extra });

const signed = { type: "thinking", thinking: "plan", thinkingSignature: "sig" };
const rows = () => [
  row("u1", { role: "user", content: "question" }),
  row("a1", { role: "assistant", content: [
    signed,
    { type: "text", text: `${S}9${S} running` },
    { type: "toolCall", id: "call_1", name: "bash", arguments: { command: "ls" } },
    { type: "toolCall", id: "call_2", name: "read", arguments: { path: "a" } },
  ] }),
  row("r1", { role: "toolResult", toolCallId: "call_1", content: [{ type: "text", text: "a" }, { type: "text", text: "b" }] }),
  row("r2", { role: "toolResult", toolCallId: "call_2", content: [{ type: "image", data: "AAAA", mimeType: "image/png" }] }),
];

test("a_kept_call_takes_its_result_with_the_calls_prefix", () => {
  const plan = {
    items: [
      { item: "insert", id: "head", role: "user", texts: ["what came before"] },
      entry("u1", [keep("0", 11)]),
      entry("a1", [keep("0", null), keep("1", 12), keep("call_1", 13), keep("call_2", 14, { empty_result_label: "[image]" })]),
    ],
    drop: {},
    through: "r2",
    last_tag: 14,
  };
  const { messages, sources } = renderWithPlan(rows(), plan, options);
  assert.deepEqual(sources, ["head", "u1", "a1", "r1", "r2"]);
  assert.equal(messages[1].content, `${S}11${S} question`);
  assert.equal(messages[2].content[0], signed, "thinking goes out as the same stored block");
  assert.equal(messages[2].content[1].text, `${S}12${S} running`);
  assert.deepEqual(messages[3].content.map((block) => block.text), [`${S}13${S} a`, "b"]);
  assert.deepEqual(messages[4].content[0], { type: "text", text: `${S}14${S} [image]` });
  assert.equal(messages[4].content[1].type, "image");
});

test("a_dropped_call_takes_its_result_with_it_and_replaces_are_final", () => {
  const plan = {
    items: [entry("a1", [
      keep("1", 12),
      { id: "call_1", tag: 13, prefix: false, replace: [{ field: "output", value: `[dropped ${S}13${S}]` }, { field: "input.command", value: "[cut]" }] },
    ])],
    drop: { a1: ["0", "call_2"] },
    through: "r2",
    last_tag: 14,
  };
  const { messages, sources } = renderWithPlan(rows(), plan, options);
  assert.deepEqual(sources, ["a1", "r1"], "the question is left out, and the dropped call's result with its call");
  assert.deepEqual(messages[0].content.map((block) => block.type), ["text", "toolCall"]);
  assert.deepEqual(messages[0].content[1].arguments, { command: "[cut]" });
  assert.deepEqual(messages[1].content, [{ type: "text", text: `[dropped ${S}13${S}]` }]);
});

test("newer_entries_are_numbered_after_the_plan", () => {
  const plan = { items: [entry("u1", [keep("0", 1)])], drop: {}, through: "u1", last_tag: 1 };
  const { messages, sources } = renderWithPlan(rows(), plan, options);
  assert.deepEqual(sources, ["u1", "a1", "r1", "r2"]);
  assert.equal(messages[1].content[1].text, `${S}2${S} running`);
  assert.equal(messages[2].content[0].text, `${S}3${S} a`);
  assert.equal(messages[3].content[0].text, `${S}4${S} [image]`);
});

test("a_plan_naming_what_the_rows_lack_is_refused", () => {
  assert.throws(() => renderWithPlan(rows(), { items: [entry("gone", [])], drop: {}, through: "u1", last_tag: 0 }, options),
    { code: "plan_stale" });
  assert.throws(() => renderWithPlan(rows(), { items: [], drop: {}, through: "gone", last_tag: 0 }, options),
    { code: "plan_stale" });
});
