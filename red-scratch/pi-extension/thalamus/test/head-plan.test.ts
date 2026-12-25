import { test } from "node:test";
import assert from "node:assert/strict";

import { renderWithPlan } from "../head/plan.ts";
import type { Row } from "../head/plan.ts";
import type { SessionEntry } from "../host.ts";
import type { HostPlan, PlanEntry, PlanPart } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// A render as these tests read it back: the messages, field by field, and their sources.
type Rendered = { messages: Observed[]; sources: string[] };

const S = "\u00a7";
// Stand-ins: the library's `clean_reply` drops a leading number, and an entry's context
// messages are its stored message. The real ones are the library's and Pi's own.
const clean = (text: string) => text.replace(new RegExp(`^${S}\\d+${S}\\s*`), "").trim();
const toMessages = (entry: SessionEntry) => (entry.type === "message" ? [entry.message] : []);
const options = { clean, toMessages };

const row = (id: string, message: unknown): Row => ({ id, entry: fake<SessionEntry>({ type: "message", id, message }) });
const entry = (mid: string, parts: PlanPart[]): PlanEntry => ({ item: "entry", ordinal: 0, mid, parts });
const keep = (id: string, tag: number | null, extra: Partial<PlanPart> = {}): PlanPart => ({ id, tag, prefix: tag != null, ...extra });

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
  const plan: HostPlan = {
    items: [
      { item: "insert", id: "head", role: "user", texts: ["what came before"] },
      entry("u1", [keep("0", 11)]),
      entry("a1", [keep("0", null), keep("1", 12), keep("call_1", 13), keep("call_2", 14, { empty_result_label: "[image]" })]),
    ],
    drop: {},
    through: "r2",
    last_tag: 14,
  };
  const { messages, sources }: Rendered = renderWithPlan(rows(), plan, options);
  assert.deepEqual(sources, ["head", "u1", "a1", "r1", "r2"]);
  assert.equal(messages[1].content, `${S}11${S} question`);
  assert.equal(messages[2].content[0], signed, "thinking goes out as the same stored block");
  assert.equal(messages[2].content[1].text, `${S}12${S} running`);
  assert.deepEqual(messages[3].content.map((block: Observed) => block.text), [`${S}13${S} a`, "b"]);
  assert.deepEqual(messages[4].content[0], { type: "text", text: `${S}14${S} [image]` });
  assert.equal(messages[4].content[1].type, "image");
});

test("a_dropped_call_takes_its_result_with_it_and_replaces_are_final", () => {
  const plan: HostPlan = {
    items: [entry("a1", [
      keep("1", 12),
      { id: "call_1", tag: 13, prefix: false, replace: [{ field: "output", value: `[dropped ${S}13${S}]` }, { field: "input.command", value: "[cut]" }] },
    ])],
    drop: { a1: ["0", "call_2"] },
    through: "r2",
    last_tag: 14,
  };
  const { messages, sources }: Rendered = renderWithPlan(rows(), plan, options);
  assert.deepEqual(sources, ["a1", "r1"], "the question is left out, and the dropped call's result with its call");
  assert.deepEqual(messages[0].content.map((block: Observed) => block.type), ["text", "toolCall"]);
  assert.deepEqual(messages[0].content[1].arguments, { command: "[cut]" });
  assert.deepEqual(messages[1].content, [{ type: "text", text: `[dropped ${S}13${S}]` }]);
});

test("newer_entries_are_numbered_after_the_plan", () => {
  const plan: HostPlan = { items: [entry("u1", [keep("0", 1)])], drop: {}, through: "u1", last_tag: 1 };
  const { messages, sources }: Rendered = renderWithPlan(rows(), plan, options);
  assert.deepEqual(sources, ["u1", "a1", "r1", "r2"]);
  assert.equal(messages[1].content[1].text, `${S}2${S} running`);
  assert.equal(messages[2].content[0].text, `${S}3${S} a`);
  assert.equal(messages[3].content[0].text, `${S}4${S} [image]`);
});

// Two steps whose calls share an id, as a model may reuse one: each call's result is the
// one Pi stored after that call, wherever the plan or the newer rows render it.
test("a_reused_call_id_renders_each_call_with_its_own_result", () => {
  const call = (id: string, text: string) => row(id, { role: "assistant", content: [{ type: "toolCall", id: "call_0", name: "read", arguments: { text } }] });
  const answer = (id: string, text: string) => row(id, { role: "toolResult", toolCallId: "call_0", content: [{ type: "text", text }] });
  const reused = [call("a0", "first"), answer("r0", "first result"), call("a1", "second"), answer("r1", "second result")];
  const results = ({ messages, sources }: Rendered) => messages.flatMap((message, index) =>
    message.role === "toolResult" ? [`${sources[index]}: ${message.content[0].text}`] : []);
  const planned: HostPlan = { items: [entry("a0", [keep("call_0", null)]), entry("a1", [keep("call_0", null)])], drop: {}, through: "r1", last_tag: 0 };
  assert.deepEqual(results(renderWithPlan(reused, planned, options)), ["r0: first result", "r1: second result"]);
  // The second step newer than the plan's cut, numbered locally.
  const newer: HostPlan = { items: [entry("a0", [keep("call_0", null)])], drop: {}, through: "r0", last_tag: 0 };
  assert.deepEqual(results(renderWithPlan(reused, newer, options)), ["r0: first result", `r1: ${S}1${S} second result`]);
});

test("a_plan_naming_what_the_rows_lack_is_refused", () => {
  assert.throws(() => renderWithPlan(rows(), { items: [entry("gone", [])], drop: {}, through: "u1", last_tag: 0 }, options),
    { code: "plan_stale" });
  assert.throws(() => renderWithPlan(rows(), { items: [], drop: {}, through: "gone", last_tag: 0 }, options),
    { code: "plan_stale" });
});
