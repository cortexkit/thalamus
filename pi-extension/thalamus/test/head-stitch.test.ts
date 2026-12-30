// Joining a request from the one before it (head/stitch.ts). Before it asks, the renderer
// names what it holds; a stand-in module answers that with the module's own rule
// (test/replay.ts `heldAnswer`). With short answers off or beside, the full render goes
// out and these tests read the comparison; with them on, the joined request goes out.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createStep } from "../head/step.ts";
import type { EntryReader, StepOptions } from "../head/step.ts";
import type { Clean, ToMessages } from "../head/plan.ts";
import type { StepHeld, StepRenderedBody } from "../wire.ts";
import type { TestEntry } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import { answering } from "./replay.ts";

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
// A step answer rendered from `plan`, under plan generation 1 and view 3 unless `more`
// says otherwise.
const answerOf = (plan: object, more: object = {}) => ({ generation: 1, view_version: 3, render_epoch: 1, plan, ...more });

// A session's renderer over a stand-in module that answers `held` by the module's rule,
// or with `full` answers every request in full, as a recorded session is.
// `request(entries, answer)` renders one request and answers its messages, what the
// renderer reported about joining it, and the `held` the request named.
function session(full = false, cleaned: () => Promise<Clean> = clean) {
  let answer: unknown;
  let held: StepHeld | undefined;
  let reported: (report: StepRenderedBody) => void = () => {};
  const step = createStep(fake<StepOptions>({ helpers: { toMessages }, clean: cleaned, connection: {
    step: async (body: { held?: StepHeld }) => { held = body.held; return full ? answer : answering(answer, body); },
    stepRefused: async () => ({}),
    stepRendered: async (report: StepRenderedBody) => { reported(report); return {}; },
    available: async () => {}, inOutage: () => false, outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
  } }));
  return async (entries: readonly TestEntry[], next: unknown) => {
    answer = next;
    held = undefined;
    const messages = await step.render(fake({}), manager(entries));
    const report = new Promise<StepRenderedBody>((resolve) => { reported = resolve; });
    step.rendered({ elapsed_ms: 0, wait_ms: 0, entries: 0, view_version: null, cached: false });
    return { messages, joined: (await report).joined, held };
  };
}

const first = [message("a", null, "user", "one"), message("b", "a", "assistant", "two")];
const planOf = (through: string, last: number, ...items: object[]) => ({ items, through, last_tag: last });
const firstPlan = planOf("b", 2, entry("a", part("0", 1)), entry("b", part("0", 2)));
const second = [...first, message("c", "b", "user", "three"), message("d", "c", "assistant", "four")];
const secondPlan = planOf("d", 4, ...firstPlan.items, entry("c", part("0", 3)), entry("d", part("0", 4)));
const third = [...second, call("e", "d", "call-1"), result("f", "e", "call-1", "read it")];
const thirdPlan = planOf("f", 5, ...secondPlan.items, entry("e", part("call-1", 5)));

test("a request names what it holds: the new entries, numbered by counting on", async () => {
  const request = session();
  const opened = await request(first, answerOf(firstPlan));
  assert.equal(opened.held, undefined, "the first request holds nothing");
  assert.deepEqual(opened.joined, { not: "nothing_kept" });
  const { messages, joined, held } = await request(second, answerOf(secondPlan));
  assert.deepEqual(held, { generation: 1, view: 3, epoch: 1, through: "b", leaf: "d",
    tail: [{ mid: "c", tags: [3] }, { mid: "d", tags: [4] }], next: 5 });
  assert.deepEqual(joined, { short: true, tail: 2 });
  assert.equal(JSON.stringify(messages).includes("\u00a74\u00a7 four"), true, "the new entries go out numbered");
  // A tool call and its result arrive together and follow the kept messages.
  assert.deepEqual((await request(third, answerOf(thirdPlan))).joined, { short: true, tail: 2 });
});

test("the joined request that goes out is the full render's bytes", async () => {
  const full = session(true);
  const short = session();
  for (const [entries, plan] of [[first, firstPlan], [second, secondPlan], [third, thirdPlan]] as const) {
    const expected = await full(entries, answerOf(plan));
    const sent = await short(entries, answerOf(plan));
    assert.equal(JSON.stringify(sent.messages), JSON.stringify(expected.messages));
    if (entries !== first) assert.deepEqual(sent.joined, { short: true, tail: 2 });
  }
});

test("user images stay byte-identical in full, joined and compacted requests", async () => {
  const image = { type: "image", data: "YWJj", mimeType: "image/png" };
  const photo = { type: "message", id: "photo", parentId: "b",
    message: { role: "user", content: [{ type: "text", text: "Look." }, image] } } satisfies TestEntry;
  const rows = [...first, photo];
  const photoPlan = planOf("photo", 3, ...firstPlan.items, entry("photo", part("0", 3), { id: "1" }));
  const full = session(true);
  const short = session();
  for (const request of [full, short]) await request(first, answerOf(firstPlan));
  const rendered = await full(rows, answerOf(photoPlan));
  const joined = await short(rows, answerOf(photoPlan));
  assert.deepEqual(joined.joined, { short: true, tail: 1 });
  assert.equal(JSON.stringify(joined.messages), JSON.stringify(rendered.messages));
  const expected = { role: "user", content: [{ type: "text", text: "\u00a73\u00a7 Look." }, image] };
  assert.deepEqual(joined.messages?.at(-1), expected);
  // A new view keeps the photo but replaces its caption. It must not convert the
  // image to text or attach a part-number prefix to the base64 payload.
  const compacted = planOf("photo", 3, entry("photo",
    part("0", 3, { replace: [{ field: "text", value: "Caption." }] }), { id: "1" }));
  const viewed = await short(rows, answerOf(compacted, { view_version: 4 }));
  assert.deepEqual(viewed.joined, { not: "view_changed" });
  assert.deepEqual(viewed.messages, [{ role: "user", content: [{ type: "text", text: "\u00a73\u00a7 Caption." }, image] }]);
  assert.deepEqual(photo.message?.content, [{ type: "text", text: "Look." }, image]);
});

test("a message delivered with a new tool result is among the appended messages", async () => {
  const ride = { sender: "core", text: "a notice", text_bytes: 8 };
  const withRide = planOf("f", 5, ...secondPlan.items, entry("e", part("call-1", 5, { rides: [ride] })));
  const full = session(true);
  const short = session();
  for (const [entries, plan] of [[first, firstPlan], [second, secondPlan], [third, withRide]] as const) {
    const expected = await full(entries, answerOf(plan));
    const sent = await short(entries, answerOf(plan));
    assert.equal(JSON.stringify(sent.messages), JSON.stringify(expected.messages));
  }
  assert.equal(JSON.stringify((await full(third, answerOf(withRide))).messages).includes("a notice"), true);
});

test("another plan generation, view or rendering rules is answered in full", async () => {
  for (const [more, why] of [[{ generation: 2 }, "plan_changed"], [{ view_version: 4 }, "view_changed"], [{ render_epoch: 3 }, "epoch_changed"],
    [{ plan: { ...secondPlan, signs_above: 2 } }, "epoch_changed"]] as const) {
    const request = session();
    await request(first, answerOf(firstPlan));
    const { joined, messages } = await request(second, answerOf(secondPlan, more));
    assert.deepEqual(joined, { not: why });
    assert.equal(JSON.stringify(messages).includes("\u00a74\u00a7 four"), true, "the full render goes out");
  }
});

test("an appended reply keeps its section signs as the kept request's plan says", async () => {
  const written = [...first, message("c", "b", "user", "three"), message("d", "c", "assistant", "\u00a7 433 BGB")];
  for (const [signs, shown] of [[{}, "\u00a74\u00a7  433 BGB"], [{ signs_above: 2 }, "\u00a74\u00a7 \u00a7 433 BGB"]] as const) {
    const sent = [];
    for (const full of [true, false]) {
      const request = session(full, async () => (text, keepsSigns) => (keepsSigns ? text : text.replaceAll("\u00a7", "")));
      await request(first, answerOf({ ...firstPlan, ...signs }));
      sent.push(JSON.stringify((await request(written, answerOf({ ...secondPlan, ...signs }))).messages));
    }
    assert.equal(sent[0]!.includes(JSON.stringify(shown)), true, sent[0]);
    assert.equal(sent[1], sent[0], "joined or in full, the bytes are the same");
  }
});

test("a request with no plan forgets what was kept", async () => {
  const request = session();
  await request(first, answerOf(firstPlan));
  assert.equal((await request(first, { view_version: null })).joined, undefined, "nothing to compare without a plan");
  const after = await request(first, answerOf(firstPlan));
  assert.equal(after.held, undefined);
  assert.deepEqual(after.joined, { not: "nothing_kept" });
});

test("numbers the module gives differently, or an entry it hasn't read, are answered in full", async () => {
  const more = [...first, message("c", "b", "user", "three")];
  // The module gives the new entry a number counting on would not.
  let request = session();
  await request(first, answerOf(firstPlan));
  const odd = planOf("c", 9, ...firstPlan.items, entry("c", part("0", 9)));
  let answered = await request(more, answerOf(odd));
  assert.deepEqual(answered.joined, { not: "numbers_differ" });
  assert.equal(JSON.stringify(answered.messages).includes("\u00a79\u00a7 three"), true, "the module's numbers go out");
  // Pi stored an entry the module's plan doesn't reach yet.
  request = session();
  await request(first, answerOf(firstPlan));
  const unread = planOf("b", 2, ...firstPlan.items);
  answered = await request(more, answerOf(unread));
  assert.deepEqual(answered.joined, { not: "leaf_unread" });
});

test("what can't follow the kept messages is named, and nothing is held", async () => {
  // A result stored after the request that sent its call goes right after that call.
  let request = session();
  const called = [...first, call("c", "b", "call-1")];
  await request(called, answerOf(planOf("c", 3, ...firstPlan.items, entry("c", part("call-1", 3)))));
  const answered = [...called, result("d", "c", "call-1", "late")];
  let found = await request(answered, answerOf(planOf("d", 3, ...firstPlan.items, entry("c", part("call-1", 3)))));
  assert.equal(found.held, undefined);
  assert.deepEqual(found.joined, { not: "not_held" });
  // Pi's path moved to a branch that doesn't hold the last entry sent.
  request = session();
  await request(first, answerOf(firstPlan));
  const branch = [first[0]!, message("x", "a", "assistant", "another way")];
  found = await request(branch, answerOf(planOf("x", 2, entry("a", part("0", 1)), entry("x", part("0", 2)))));
  assert.equal(found.held, undefined);
  assert.deepEqual(found.joined, { not: "not_held" });
  // An edit of an entry already sent.
  request = session();
  await request(first, answerOf(firstPlan));
  const edited = [...first, { type: "context_edit", id: "e1", parentId: "b", targetId: "a", replacement: null } as unknown as TestEntry,
    message("c", "e1", "user", "three")];
  found = await request(edited, answerOf(planOf("c", 3, entry("b", part("0", 2)), entry("c", part("0", 3)))));
  assert.equal(found.held, undefined);
  assert.deepEqual(found.joined, { not: "not_held" });
});

test("a branch that leaves an edit behind is answered in full", async () => {
  // The request was read with an edit hiding the reply `b` as Pi's leaf. Pi then goes on
  // from `b` itself, leaving the edit behind, so `b` shows again: what was sent without
  // it no longer stands.
  const request = session();
  const hidden = { type: "context_edit", id: "e1", parentId: "b", targetId: "b", replacement: null } as unknown as TestEntry;
  await request([...first, hidden], answerOf(planOf("a", 1, entry("a", part("0", 1)))));
  const found = await request([...first, hidden, message("c", "b", "user", "three")],
    answerOf(planOf("c", 3, ...firstPlan.items, entry("c", part("0", 3)))));
  assert.equal(found.held, undefined);
  assert.deepEqual(found.joined, { not: "not_held" });
});
