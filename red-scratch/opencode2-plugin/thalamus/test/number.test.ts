// The plugin's own numbering of appended messages (number.ts) against the module's.
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import type { StoredRow } from "../host.ts";
import { compareWithPlan, numberMessage } from "../number.ts";
import type { OpenCalls } from "../number.ts";
import { trace } from "../render.ts";
import type { Message } from "../render.ts";
import type { HostPlan } from "../wire.ts";
import { fake } from "./fakes.ts";
import { recordedSessions } from "./replay.ts";

const message = (value: object) => fake<Message>(value);
// Number `messages` in order from `next`, as a request numbers what it appends.
function numberAll(messages: Message[], next: number, marker: string | null = null) {
  const calls: OpenCalls = new Map();
  const shown: (number | null)[][] = [];
  for (const each of messages) {
    const numbers = numberMessage(each, next, calls, marker);
    assert.ok(numbers, "every message can be numbered");
    shown.push(numbers.shown);
    next = numbers.next;
  }
  return { shown, next };
}

test("a user message's texts take numbers in order; media and the line naming a file take none", () => {
  const { shown, next } = numberAll([message({
    id: "msg_u", role: "user", content: [
      { type: "text", text: "a skill's text" },
      { type: "text", text: "look at these" },
      // A text attachment is sent as text.
      { type: "text", text: "\n\nAttached file: notes.txt\n\nhello" },
      // An image with a location on disk: the line naming it, then the image.
      { type: "text", text: "Attached file: /tmp/a.png" },
      { type: "media", media: {} },
      // An image without one.
      { type: "media", media: {} },
    ],
  })], 41);
  assert.deepEqual(shown, [[41, 42, 43, null, null, null]]);
  assert.equal(next, 44);
});

test("text that merely starts like a naming line is numbered unless a file follows it", () => {
  const { shown } = numberAll([
    message({ id: "msg_1", role: "user", content: [{ type: "text", text: "Attached file: is how OpenCode names one" }] }),
    message({ id: "msg_2", role: "user", content: [{ type: "text", text: "Attached file: a.png" }, { type: "text", text: "second" }] }),
  ], 1);
  assert.deepEqual(shown, [[1], [2, 3]]);
});

test("a message sent as one string is one text part, and an empty one takes no number", () => {
  const { shown, next } = numberAll([
    message({ id: "msg_s", role: "user", content: "The working directory has been changed to /tmp." }),
    message({ id: "msg_e", role: "user", content: "" }),
  ], 7);
  assert.deepEqual(shown, [[7], [null]]);
  assert.equal(next, 8);
});

test("an assistant's text and tool calls take numbers in stored order, and each result shows its call's", () => {
  const { shown, next } = numberAll([
    message({
      id: "msg_a", role: "assistant", content: [
        { type: "reasoning", text: "thinking" },
        { type: "text", text: "I'll read both." },
        { type: "tool-call", id: "call_1", name: "read", input: {} },
        { type: "text", text: "and the other" },
        { type: "tool-call", id: "call_2", name: "read", input: {} },
      ],
    }),
    // OpenCode sends each result as its own tool message, in the calls' order.
    message({ role: "tool", content: [{ type: "tool-result", id: "call_1", name: "read", result: { type: "text", value: "one" } }] }),
    message({ role: "tool", content: [{ type: "tool-result", id: "call_2", name: "read", result: { type: "text", value: "two" } }] }),
  ], 100);
  assert.deepEqual(shown, [[null, 100, null, 102, null], [101], [103]]);
  assert.equal(next, 104);
});

test("a tool the provider ran itself takes no number, for its call or its result", () => {
  const { shown, next } = numberAll([message({
    id: "msg_a", role: "assistant", content: [
      { type: "tool-call", id: "srv_1", name: "web_search", input: {}, providerExecuted: true },
      { type: "tool-result", id: "srv_1", name: "web_search", result: { type: "text", value: "found" }, providerExecuted: true },
      { type: "text", text: "Here it is." },
    ],
  })], 5);
  assert.deepEqual(shown, [[null, null, 5]]);
  assert.equal(next, 6);
});

test("a message without an id and the compaction marker take no numbers", () => {
  const { shown, next } = numberAll([
    message({ id: "msg_mk", role: "user", content: "<conversation-checkpoint>...</conversation-checkpoint>" }),
    message({ role: "system", content: [{ type: "text", text: "a stored system message" }] }),
    message({ role: "system", content: [{ type: "effort", effort: "high" }] }),
    message({ role: "user", content: [{ type: "text", text: "a note OpenCode adds" }] }),
    message({ id: "msg_u", role: "user", content: [{ type: "text", text: "hi" }] }),
  ], 9, "msg_mk");
  assert.deepEqual(shown, [[null], [null], [null], [null], [9]]);
  assert.equal(next, 10);
});

test("a call id used again in a later reply gives its result the later number", () => {
  const reply = (id: string) => message({ id, role: "assistant", content: [{ type: "tool-call", id: "call_1", name: "read", input: {} }] });
  const result = () => message({ role: "tool", content: [{ type: "tool-result", id: "call_1", name: "read", result: { type: "text", value: "x" } }] });
  const { shown } = numberAll([reply("msg_a"), result(), reply("msg_b"), result()], 1);
  assert.deepEqual(shown, [[null], [1], [null], [2]]);
});

test("a result whose call was never numbered can't be numbered", () => {
  const orphan = message({ role: "tool", content: [{ type: "tool-result", id: "call_9", name: "read", result: { type: "text", value: "x" } }] });
  assert.equal(numberMessage(orphan, 1, new Map()), undefined);
});

// Every recorded request that has a compaction plan carries the module's numbers: the
// plan names each kept part of each stored message with its number. The same request's
// messages, numbered here from the request alone, must show the same numbers on the same
// parts. Only the first number is taken from the plan, since a request doesn't say where
// its window's numbers start.
const committed = join(import.meta.dirname, "step-records");
const local = process.env.THALAMUS_STEP_RECORDS;
for (const [where, dir] of [["committed", committed], ["local", local]] as const) {
  if (dir === undefined || !existsSync(dir)) continue;
  test(`${where} step records: counting on gives every part the number the module gave it`, () => {
    let requests = 0;
    let compared = 0;
    const different: string[] = [];
    for (const session of recordedSessions(dir)) {
      for (const record of session.records) {
        const surface = record.surface as { plan?: HostPlan; fork?: unknown };
        if (!surface.plan || surface.fork) continue;
        const rows = (record.rows ?? []) as StoredRow[];
        const input = JSON.parse(record.input) as { messages: Message[] };
        const numbers = new Map<string, number | null>();
        const planned = new Set<string>();
        for (const item of surface.plan.items) {
          if (item.item !== "entry") continue;
          planned.add(item.mid);
          for (const part of item.parts) numbers.set(`${item.mid}\u0000${part.id}`, part.tag ?? null);
        }
        const marker = rows[0]?.type === "compaction" ? rows[0].id : null;
        const calls: OpenCalls = new Map();
        let next = 0;
        let offset: number | undefined;
        let why: string | undefined;
        for (const traced of trace(input.messages, rows)) {
          const mine = numberMessage(traced.message, next, calls, marker);
          if (!mine) { why = `a result under ${traced.owner} has no numbered call`; break; }
          next = mine.next;
          // A message the view no longer keeps has no numbers to compare with; it still
          // counts, so the numbers after it stay comparable.
          if (traced.owner === null || !planned.has(traced.owner)) continue;
          const content = typeof traced.message.content === "string" ? [{ type: "text" }] : traced.message.content;
          content.forEach((part, index) => {
            if (why) return;
            const id = traced.ids[index];
            // The plan gives a call's number to its tool part; a request shows it on the result.
            const theirs = id === null || part.type === "tool-call" ? null : numbers.get(`${traced.owner}\u0000${id}`) ?? null;
            const ours = mine.shown[index];
            compared++;
            if (theirs === null || ours === null) {
              if (theirs !== ours) why = `${traced.owner} part ${index} (${part.type}): the module gives ${theirs}, counting gives ${ours === null ? "none" : "a number"}`;
              return;
            }
            offset ??= theirs - ours;
            if (ours + offset !== theirs) why = `${traced.owner} part ${index} (${part.type}): the module gives ${theirs}, counting gives ${ours + offset}`;
          });
          if (why) break;
        }
        requests++;
        if (why) different.push(`${session.name} #${record.n}: ${why}`);
      }
    }
    assert.deepEqual(different.slice(0, 5), [], `${different.length} of ${requests} recorded requests are numbered differently`);
    assert.ok(requests > 0 && compared > 0);
  });
}

test("a part the plan leaves out of a kept message uses its number and is not a difference", () => {
  // One reply with two tool calls; the view drops the first call and keeps the second.
  const traced = [
    { message: message({ role: "user", id: "msg_1", content: [{ type: "text", text: "go" }] }), owner: "msg_1", ids: ["0"] },
    {
      message: message({ role: "assistant", id: "msg_2", content: [
        { type: "tool-call", id: "call_a", name: "ask", input: {} }, { type: "tool-call", id: "call_b", name: "board", input: {} },
      ] }),
      owner: "msg_2", ids: ["0", "1"],
    },
    {
      message: message({ role: "tool", content: [
        { type: "tool-result", id: "call_a", name: "ask", result: { type: "text", value: "a" } },
        { type: "tool-result", id: "call_b", name: "board", result: { type: "text", value: "b" } },
      ] }),
      owner: "msg_2", ids: ["0", "1"],
    },
    { message: message({ role: "user", id: "msg_3", content: [{ type: "text", text: "more" }] }), owner: "msg_3", ids: ["0"] },
  ];
  const plan = (second: number, third: number): HostPlan => ({
    items: [
      { item: "entry", ordinal: 1, mid: "msg_1", parts: [{ id: "0", tag: 40, prefix: true }] },
      { item: "entry", ordinal: 2, mid: "msg_2", parts: [{ id: "1", tag: second, prefix: true }] },
      { item: "entry", ordinal: 3, mid: "msg_3", parts: [{ id: "0", tag: third, prefix: true }] },
    ],
    drop: { msg_2: ["0"] },
    through: "msg_3",
    last_tag: third,
  });
  // The dropped call keeps number 41, so the kept one is 42 and the next message 43. The
  // dropped call and its result are not compared; the other four parts are.
  assert.deepEqual(compareWithPlan(traced, plan(42, 43), null), { compared: 4 });
  // Had the module given the dropped call's number away, the kept call would differ.
  assert.deepEqual(compareWithPlan(traced, plan(41, 42), null).differ, { mid: "msg_2", part: 1, kind: "tool-result", module: 41, counted: 42 });
});
