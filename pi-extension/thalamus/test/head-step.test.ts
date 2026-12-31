import assert from "node:assert/strict";
import test from "node:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import type { TestContext } from "node:test";
import { join } from "node:path";
import type { HeadConnection } from "../head/connect.ts";
import { activeRows, createStep, loadPiHelpers, resumeTrigger, servedEntry } from "../head/step.ts";
import type { EntryReader, StepOptions } from "../head/step.ts";
import { createMarker, MARKER_DETAIL } from "../head/marker.ts";
import { renderWithPlan } from "../head/plan.ts";
import { createPlanNotes } from "../head/plan-notes.ts";
import type { ToMessages } from "../head/plan.ts";
import type { BoundaryDraft, EntryOf, SessionEntry } from "../host.ts";
import type { HostPlan, TurnNote } from "../wire.ts";
import type { TestEntry } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";
import { TESTED_VERSIONS } from "./pi-versions.ts";

// A session manager over a list of entries, each naming its parent.
function manager(entries: readonly TestEntry[], leaf: string | null = entries.at(-1)?.id ?? null) {
  const byId = new Map(entries.map((entry) => [entry.id, entry]));
  return fake<EntryReader>({ getLeafId: () => leaf, getEntry: (id: string) => byId.get(id) });
}
const message = (id: string, parentId: string | null, role: string, text: string): TestEntry =>
  ({ type: "message", id, parentId, message: { role, content: [{ type: "text", text }] } });
const toMessages: ToMessages = (entry) => (entry.type === "message" ? [entry.message] : []);
const clean = async () => (text: string) => text.replace(/^\s*\d+\s*/, "");

// A step as these tests make it: with a stand-in module that answers only what a test
// needs, and plans and events written by hand.
type TestStepOptions = Omit<StepOptions, "connection"> & { connection: object };
// The renderer as these tests call it, reading back what it rendered field by field.
type TestStep = { render(event: unknown, manager: EntryReader, timing?: unknown, model?: string): Observed };
const makeStep = (options: TestStepOptions) => createStep(fake<StepOptions>(options)) as unknown as TestStep;
// A stored entry served under an edit, read back field by field.
const served = (entry: TestEntry, edit: object): Observed => servedEntry(fake<SessionEntry>(entry), fake<EntryOf<"context_edit">>(edit));

test("the active path's entries reach the plan in order, under their last edit, without control entries", () => {
  const entries: TestEntry[] = [
    message("a", null, "user", "first"),
    message("b", "a", "assistant", "reply"),
    message("x", "b", "user", "abandoned branch"),
    { type: "model_change", id: "m", parentId: "b", provider: "p", modelId: "q" },
    { type: "compaction", id: "c", parentId: "m", summary: "s", firstKeptEntryId: "b" },
    { type: "context_edit", id: "e1", parentId: "c", targetId: "a", replacement: { content: "older edit" } },
    { type: "context_edit", id: "e2", parentId: "e1", targetId: "a", replacement: { content: "edited" } },
    { type: "custom_message", id: "n", parentId: "e2", customType: "cortexkit:note", content: "note" },
  ];
  const rows = activeRows(manager(entries));
  assert.deepEqual(rows.map((row) => row.id), ["a", "b", "n"]);
  assert.equal((rows[0]!.entry as Observed).message.content, "edited", "the path's last edit wins");
  assert.deepEqual(rows[1]!.entry, entries[1], "an unedited entry is served as stored");
});

test("a removed entry keeps no content, as the module serves it", () => {
  const entry = message("a", null, "assistant", "gone");
  assert.deepEqual(served(entry, { replacement: null }).message.content, []);
  assert.deepEqual(served(entry, { replacement: { content: "kept" } }).message.content, [{ type: "text", text: "kept" }]);
  assert.deepEqual((entry.message as Observed).content, [{ type: "text", text: "gone" }], "the stored entry is untouched");
});

// A stand-in module answering each step with `answer` (or what calling it gives), and
// recording each step and refusal it receives. It is always reachable.
function connection({ answer, refusals = [] }: { answer?: unknown; refusals?: Observed[] } = {}) {
  const calls: Observed[] = [];
  return {
    calls, refusals,
    step: async (payload: unknown) => { calls.push(payload); return typeof answer === "function" ? answer() : answer; },
    stepRefused: async (payload: unknown) => { refusals.push(payload); return {}; },
    available: async () => {},
    inOutage: () => false,
    outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
  };
}

test("a request renders from the module's plan", async () => {
  const entries = [message("a", null, "user", "first"), message("b", "a", "assistant", " 3 reply"), message("c", "b", "user", "second")];
  // The provider's summary stands in for `a`; `b` is kept; `c` is newer than the view
  // and numbered locally after the plan's last number.
  const plan = {
    items: [
      { item: "insert", id: "summary", role: "user", texts: ["summary of a"] },
      { item: "keep", mid: "b", parts: [] },
    ],
    through: "b",
    last_tag: 3,
  };
  const module = connection({ answer: { plan, view_version: 1 } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean, now: () => 1234 });
  const messages = await step.render({}, manager(entries));
  assert.deepEqual(module.calls, [{ own_signs: true, at_ms: 1234 }]);
  assert.ok(Array.isArray(messages) && messages.length === 3);
  assert.notEqual(JSON.stringify(messages).indexOf("summary of a"), -1);
  assert.equal(JSON.stringify(messages).indexOf("first"), -1, "the summarised message is left out");
});

// A session manager over `entries` that records the id of every entry it is asked for.
function counting(entries: readonly TestEntry[], leaf?: string) {
  const looked: string[] = [];
  const inner = leaf === undefined ? manager(entries) : manager(entries, leaf);
  return { looked, getLeafId: inner.getLeafId, getEntry: (id: string) => { looked.push(id); return inner.getEntry(id); } };
}
const call = (id: string, parentId: string | null, callId: string): TestEntry => ({ type: "message", id, parentId,
  message: { role: "assistant", content: [{ type: "text", text: `calling ${callId}` }, { type: "toolCall", id: callId, name: "read", arguments: {} }] } });
const result = (id: string, parentId: string | null, callId: string, text: string): TestEntry => ({ type: "message", id, parentId,
  message: { role: "toolResult", toolCallId: callId, content: [{ type: "text", text }] } });
const edit = (id: string, parentId: string | null, targetId: string, content: unknown): TestEntry => ({ type: "context_edit", id, parentId, targetId, replacement: { content } });

test("a planned request reads only the plan's window and the entries after it, and renders as the whole path does", async () => {
  const entries: TestEntry[] = [];
  const add = (make: (parent: string | null) => TestEntry) => entries.push(make(entries.at(-1)?.id ?? null));
  // A long history the provider's view summarises, with its own calls and results, an
  // edit of one of its entries, and Pi's compaction entry ahead of the window.
  for (let i = 0; i < 5000; i++) {
    add((parent) => message(`o${i}u`, parent, "user", `old question ${i}`));
    add((parent) => call(`o${i}a`, parent, `call_o${i}`));
    add((parent) => result(`o${i}r`, parent, `call_o${i}`, `old result ${i}`));
  }
  add((parent) => edit("old_edit", parent, "o0u", "old question, edited"));
  add((parent) => ({ type: "compaction", id: "cut", parentId: parent, summary: "older history", firstKeptEntryId: "w0" }));
  // The plan's window: what it keeps, a message the view leaves out, a control entry and
  // an edit of a kept entry, up to its `through`.
  add((parent) => message("w0", parent, "user", "task"));
  add((parent) => call("w1", parent, "call_w1"));
  add((parent) => result("w2", parent, "call_w1", "w1's result"));
  add((parent) => message("w3", parent, "user", "left out by the view"));
  add((parent) => edit("w0_edit", parent, "w0", "task, edited in the window"));
  add((parent) => ({ type: "model_change", id: "w4", parentId: parent, provider: "p", modelId: "q" }));
  add((parent) => call("w5", parent, "call_w5"));
  // Newer than the plan: the result of a call the plan keeps, later edits of kept entries
  // (the last one of `w0` wins), and a new question.
  add((parent) => result("n0", parent, "call_w5", "w5's result, after the cut"));
  add((parent) => edit("n1", parent, "w1",
    [{ type: "text", text: "w1's text, edited later" }, { type: "toolCall", id: "call_w1", name: "read", arguments: {} }]));
  add((parent) => edit("n2", parent, "w0", "task, edited last"));
  add((parent) => message("n3", parent, "user", "new question"));
  const window = ["w0", "w1", "w2", "w3", "w0_edit", "w4", "w5"];
  const newer = ["n0", "n1", "n2", "n3"];
  const keep = (mid: string) => ({ item: "keep", mid, parts: [] });
  const plan = {
    items: [{ item: "insert", id: "summary", role: "user", texts: ["summary of the old history"] }, keep("w0"), keep("w1"), keep("w5")],
    drop: {},
    through: "w5",
    last_tag: 7,
  };
  const module = connection({ answer: { plan, view_version: 1 } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  const journal = counting(entries);
  const messages = await step.render({}, journal);

  const allowed = new Set([...window, ...newer]);
  assert.deepEqual(journal.looked.filter((id) => !allowed.has(id)), [], "no entry outside the plan's window or after it is read");
  assert.ok(journal.looked.length <= allowed.size, `${journal.looked.length} lookups for ${allowed.size} entries`);
  const whole = renderWithPlan(activeRows(manager(entries)), fake<HostPlan>(plan), { clean: await clean(), toMessages }).messages;
  assert.deepEqual(messages, whole, "the request is what rendering from the whole path gives");
  const text = JSON.stringify(messages);
  for (const shown of ["summary of the old history", "task, edited last", "w1's text, edited later", "w1's result", "w5's result, after the cut", "new question"]) {
    assert.notEqual(text.indexOf(shown), -1, shown);
  }
  for (const hidden of ["old question", "old result", "left out by the view", "edited in the window"]) {
    assert.equal(text.indexOf(hidden), -1, hidden);
  }
});

test("a plan naming an entry off the active path is refused as stale", async () => {
  const entries = [message("a", null, "user", "first"), message("b", "a", "assistant", "reply"),
    message("x", "b", "user", "abandoned branch"), message("c", "b", "user", "second")];
  const plan = { items: [{ item: "keep", mid: "x", parts: [] }, { item: "keep", mid: "c", parts: [] }], drop: {}, through: "c", last_tag: 0 };
  const module = connection({ answer: { plan } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  await assert.rejects(step.render({}, manager(entries)), { code: "plan_stale" });
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["plan_stale"]);
});

test("a view edit the request can't render is reported, and the request is rendered again under the plan the module then serves", async () => {
  const entries = [message("a", null, "user", "first"), call("b", "a", "call_b"), result("r", "b", "call_b", "b's result")];
  const keep = (mid: string, parts: object[] = []) => ({ item: "keep", mid, parts });
  const planOf = (items: object[]) => ({ plan: { items, drop: {}, through: "r", last_tag: 0 }, view_version: 4, render_epoch: 3 });
  const plain = planOf([keep("a"), keep("b")]);
  // Keeps an attachment the result never held: Pi can't render it.
  const unrenderable = planOf([keep("a"), keep("b", [{ id: "call_b", replace: [{ field: "attachments", value: ["7"] }] }])]);
  // Renders one request whose first answer is `first` and every later one the plain plan,
  // with the module answering the report with `retry`.
  const run = async (first: object, retry: boolean) => {
    const answers = [first];
    const reports: Observed[] = [];
    const module = {
      ...connection({ answer: () => answers.shift() ?? plain }),
      renderFailed: async (payload: unknown) => { reports.push(payload); return { accepted: true, retry }; },
    };
    const step = makeStep({ connection: module, helpers: { toMessages }, clean });
    const outcome = await step.render({}, manager(entries)).then(() => "sent", (error: { code?: string }) => error.code);
    return { outcome, module, reports };
  };
  const again = await run(unrenderable, true);
  assert.equal(again.outcome, "sent");
  assert.deepEqual(again.reports, [{ view_version: 4, edit: { mid: "b", part: "call_b", field: "attachments" } }]);
  assert.equal(again.module.calls.length, 2);
  assert.deepEqual(again.module.refusals, []);
  // A module that serves the view as before leaves the request refused, as it always was.
  const kept = await run(unrenderable, false);
  assert.equal(kept.outcome, "plan_stale");
  assert.equal(kept.module.calls.length, 1);
  assert.deepEqual(kept.module.refusals.map((refusal) => refusal.reason), ["plan_stale"]);
  // An entry Pi doesn't hold is no edit's fault: nothing is reported.
  const untraced = await run(planOf([keep("gone")]), true);
  assert.equal(untraced.outcome, "plan_stale");
  assert.deepEqual(untraced.reports, []);
});

// A plan cut at an entry Pi's path has left (a branch the person moved away from) is
// refused without walking the session back to its first entry.
test("a plan cut at an entry off the active path is refused without walking the whole path", async () => {
  const entries = Array.from({ length: 200 }, (_, n) => message(`e${n}`, n ? `e${n - 1}` : null, n % 2 ? "assistant" : "user", `${n}`));
  entries.push(message("x", "e150", "user", "abandoned branch"));
  const plan = { items: [{ item: "keep", mid: "e100", parts: [] }], drop: {}, through: "x", last_tag: 0 };
  const module = connection({ answer: { plan } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  const journal = counting(entries, "e199");
  await assert.rejects(step.render({}, journal), { code: "plan_stale" });
  const deepest = Math.min(...journal.looked.filter((id) => id !== "x").map((id) => Number(id.slice(1))));
  assert.ok(deepest >= 100, `the walk looked as far back as e${deepest}`);
});

// Every request asks, even after the module answered that the run needn't: the answer
// renders the request as Pi built it, so asking changes none of its bytes, and a request
// never reaches the model without the module.
test("every request asks the module, per_request false included, and goes out as Pi built it", async () => {
  const module = connection({ answer: { per_request: false } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  assert.equal(await step.render({}, manager([message("a", null, "user", "hi")])), undefined);
  const later = step.render({}, manager([]));
  assert.ok(later instanceof Promise, "a later request waits on the module too");
  assert.equal(await later, undefined);
  assert.equal(module.calls.length, 2, "each request asked");
});

// A plan change applies only at a run's start, and may give a session that never
// compacted a compaction provider: the next request asks and renders from the plan the
// module now answers.
test("a provider added between runs renders its plan on the next request", async () => {
  const entries = [message("a", null, "user", "first"), message("b", "a", "assistant", "reply"), message("c", "b", "user", "second")];
  const plan = { items: [{ item: "insert", id: "summary", role: "user", texts: ["summary of a"] }, { item: "keep", mid: "b", parts: [] }],
    through: "b", last_tag: 1 };
  let answer: object = { per_request: false };
  const module = connection({ answer: () => answer });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  assert.equal(await step.render({}, manager(entries)), undefined);
  answer = { per_request: true, plan, view_version: 1 };
  const messages = await step.render({}, manager(entries));
  assert.equal(module.calls.length, 2);
  assert.notEqual(JSON.stringify(messages).indexOf("summary of a"), -1, "it renders from the module's plan");
  assert.equal(JSON.stringify(messages).indexOf("first"), -1, "the summarised message is left out");
});

test("a request names its model, and each answer's turn notes are handed on", async () => {
  const notes = [{ after_tool_use_id: "toolu_1", text: "Reduce your context." }];
  let answer: object = { per_request: true, turn_notes: notes };
  const module = connection({ answer: () => answer });
  const handed: (TurnNote[] | undefined)[] = [];
  const step = makeStep({ connection: module, helpers: { toMessages }, clean, now: () => 5,
    onTurnNotes: (listed) => handed.push(listed) });
  const pi = [{ role: "user", content: "go" }];
  assert.equal(await step.render({ messages: pi }, manager([]), {}, "claude-opus-5-5"), undefined,
    "a note never changes Pi's messages");
  assert.deepEqual(module.calls, [{ own_signs: true, at_ms: 5, model: "claude-opus-5-5" }]);
  answer = { per_request: true, refused: "compaction_unavailable" };
  await assert.rejects(step.render({ messages: pi }, manager([])));
  answer = { per_request: true };
  await step.render({ messages: pi }, manager([]));
  assert.deepEqual(module.calls[2], { own_signs: true, at_ms: 5 }, "a request whose model Pi doesn't name sends none");
  assert.deepEqual(handed, [notes, undefined], "a refused request hands nothing on");
});

// A ride as a plan lists it on its tool part: its place in the part's `delivered` list and
// that list's item. A ride the module landed since it records ride forms names its send.
const ride = (index: number, text: string, send_id: string | null = `send-${index}`) => ({
  index, sender: "notifier", text, text_bytes: text.length,
  ...(send_id === null ? {} : { send_id, forms: ["tool_result"] }),
});
// Plan items holding one entry `mid` whose tool call `callId` carries `rides`.
const carrying = (mid: string, callId: string, rides: unknown[], extra = {}) => [{ item: "entry", ordinal: 2, mid, parts: [{ id: callId, prefix: false, ...extra, rides }] }];

test("a send delivered with a tool result follows that result, on Pi's own messages too", async () => {
  const pi = [
    { role: "user", content: "go" },
    { role: "assistant", content: [{ type: "toolCall", id: "toolu_1", name: "read", arguments: {} }] },
    { role: "toolResult", toolCallId: "toolu_1", content: [{ type: "text", text: "file text" }] },
  ];
  const before = structuredClone(pi);
  const ride_plan = { items: carrying("b", "toolu_1", [ride(0, "reminder one"), ride(1, "reminder two")]) };
  const module = connection({ answer: { per_request: true, ride_plan } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  const messages = await step.render({ messages: pi }, manager([message("a", null, "user", "go")]));
  assert.deepEqual(messages[2].content, [{ type: "text", text: "file text\n\nreminder one\n\nreminder two" }]);
  assert.deepEqual(messages.slice(0, 2), pi.slice(0, 2));
  assert.deepEqual(pi, before, "Pi's own messages are not changed");
  await step.render({ messages: pi }, manager([]));
  assert.equal(module.calls.length, 2, "a session carrying rides keeps asking");
});

test("a session without a plan leaves out the signed reasoning its signed floor's drop names", async () => {
  const thinking = (text: string, sig: string) => ({ type: "thinking", thinking: text, thinkingSignature: sig });
  const entries: TestEntry[] = [
    message("u", null, "user", "go"),
    { type: "message", id: "a", parentId: "u", message: { role: "assistant",
      content: [thinking("old", "SIG_OLD"), { type: "toolCall", id: "toolu_1", name: "read", arguments: {} }] } },
    result("r", "a", "toolu_1", "file text"),
    { type: "message", id: "b", parentId: "r", message: { role: "assistant", content: [thinking("lone", "SIG_LONE")] } },
    message("u2", "b", "user", "more"),
    { type: "message", id: "c", parentId: "u2", message: { role: "assistant",
      content: [thinking("new", "SIG_NEW"), { type: "text", text: "done" }] } },
  ];
  // Pi hands the context hook copies of its messages, in path order.
  const pi = entries.map((entry) => structuredClone((entry as Observed).message));
  const before = structuredClone(pi);
  const ride_plan = { items: [], drop: { a: ["0"], b: ["0"] } };
  const module = connection({ answer: { per_request: true, ride_plan } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  const messages = await step.render({ messages: pi }, manager(entries));
  // `a` keeps its call; `b`, left with nothing, isn't sent; `c` is newer than the floor.
  assert.deepEqual(messages.map((m: Observed) => m.role), ["user", "assistant", "toolResult", "user", "assistant"]);
  assert.deepEqual(messages[1].content, [{ type: "toolCall", id: "toolu_1", name: "read", arguments: {} }]);
  assert.deepEqual(messages[4], pi[5]);
  const sent = JSON.stringify(messages);
  assert.equal(sent.includes("SIG_OLD") || sent.includes("SIG_LONE"), false);
  assert.equal(sent.includes("SIG_NEW"), true);
  assert.deepEqual(pi, before, "Pi's own messages are not changed");
  // The same entries and drop give the same request again.
  assert.deepEqual(await step.render({ messages: pi }, manager(entries)), messages);
});

// A restart left behind the reply a stopped Pi was writing (`a`, with its call's result)
// and the trigger that started the run again (`t`): no request carries either, so the
// request that resumes the run is the one the restart cut.
test("what a restart left behind reaches no request, planned or Pi's own", async () => {
  const entries: TestEntry[] = [
    message("u", null, "user", "go"),
    { type: "message", id: "a", parentId: "u", message: { role: "assistant", timestamp: 100,
      content: [{ type: "text", text: "half" }, { type: "toolCall", id: "toolu_1", name: "read", arguments: {} }] } },
    result("r", "a", "toolu_1", "aborted"),
    fake<TestEntry>({ type: "custom_message", id: "t", parentId: "r", customType: "thalamus_resume", content: "", display: false }),
  ];
  const pi = [
    { role: "user", content: [{ type: "text", text: "go" }] },
    structuredClone((entries[1] as Observed).message),
    structuredClone((entries[2] as Observed).message),
    { role: "custom", customType: "thalamus_resume", content: "", display: false, timestamp: 101, details: { trigger: "cut-step" } },
  ];
  let answer: object = { per_request: true, excluded_message_ids: ["a"] };
  const module = connection({ answer: () => answer });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  assert.deepEqual(await step.render({ messages: pi }, manager(entries)), [pi[0]]);
  assert.equal(module.calls[0]?.restart_trigger, "cut-step");
  // A trigger is left out by its type, before the module lists anything.
  answer = { per_request: true };
  assert.deepEqual(await step.render({ messages: pi }, manager(entries)), pi.slice(0, 3));
  assert.equal(module.calls[1]?.restart_trigger, undefined);
  // Nothing left behind: the request goes out as Pi built it.
  assert.equal(await step.render({ messages: pi.slice(0, 1) }, manager(entries.slice(0, 1))), undefined);
  // A planned request renders from the entries without them.
  answer = { per_request: true, excluded_message_ids: ["a"], view_version: 1,
    plan: { items: [{ item: "keep", mid: "u", parts: [] }], drop: {}, through: "u", last_tag: 0 } };
  const planned = await step.render({ messages: pi }, manager(entries));
  assert.deepEqual(planned.map((m: Observed) => m.role), ["user"]);
});

// A step stopped at a spending limit goes out again once a person allows the cost. The plan names
// the hidden message that starts it, or the failed reply before that, as the newest entry, with
// no item of its own. Every such turn in a chat with a view ended with `plan_stale`.
test("a plan whose newest entry is left out ends at the one before it", async () => {
  const entries: TestEntry[] = [
    message("u", null, "user", "go"),
    call("a", "u", "toolu_1"),
    result("r", "a", "toolu_1", "file text"),
    { type: "message", id: "failed", parentId: "r", message: { role: "assistant", timestamp: 100, stopReason: "error", content: [] } },
    fake<TestEntry>({ type: "custom_message", id: "t", parentId: "failed", customType: "thalamus_resume", content: "", display: false }),
  ];
  const plan = { items: [{ item: "entry", ordinal: 1, mid: "u", parts: [{ id: "0", tag: 1, prefix: true }] },
    { item: "entry", ordinal: 2, mid: "a", parts: [{ id: "0", tag: 2, prefix: true }, { id: "toolu_1", tag: 3, prefix: true }] }],
  drop: {}, last_tag: 3 };
  const render = async (through: string, rows: TestEntry[], more: object = {}) => {
    const step = makeStep({ connection: connection({ answer: { plan: { ...plan, through }, ...more } }), helpers: { toMessages }, clean });
    return step.render({}, manager(rows));
  };
  const stopped = await render("r", entries.slice(0, 3));
  assert.deepEqual(await render("failed", entries, { excluded_message_ids: ["failed"] }), stopped);
  assert.deepEqual(await render("t", entries, { excluded_message_ids: ["failed", "t"] }), stopped);
  assert.deepEqual(await render("t", entries.toSpliced(3, 1, { ...entries[4]!, parentId: "r" }).slice(0, 4)), stopped);
  // An entry that Pi doesn't hold at all is refused as before.
  await assert.rejects(render("gone", entries, { excluded_message_ids: ["gone"] }), { code: "plan_stale" });
});

test("a planned request carries exactly the rides its plan lists", async () => {
  const entries = [
    message("u", null, "user", "go"),
    call("a", "u", "toolu_1"),
    result("r", "a", "toolu_1", "file text"),
  ];
  const plan = (rides: unknown[] | undefined) => ({
    items: [{ item: "entry", ordinal: 1, mid: "u", parts: [{ id: "0", prefix: false }] },
      { item: "entry", ordinal: 2, mid: "a", parts: [{ id: "0", prefix: false }, { id: "toolu_1", prefix: false, ...(rides ? { rides } : {}) }] }],
    drop: {}, through: "r", last_tag: 0,
  });
  const render = async (answer: object) => {
    const step = makeStep({ connection: connection({ answer }), helpers: { toMessages }, clean });
    const messages = await step.render({}, manager(entries));
    return messages.find((m: Observed) => m.role === "toolResult").content;
  };
  assert.deepEqual(await render({ plan: plan([ride(0, "reminder")]) }), [{ type: "text", text: "file text\n\nreminder" }]);
  // A view that drops the ride, or replaces the result without naming it, leaves the
  // plan's part without rides: the result goes out alone.
  assert.deepEqual(await render({ plan: plan(undefined) }), [{ type: "text", text: "file text" }]);
});

// Two steps whose calls share an id, as a model may reuse one: each send follows the
// result of the call it was delivered with, on a planned request and on Pi's own
// messages alike.
test("a ride follows the call it rode when a later step reuses that call's id", async () => {
  const entries = [
    message("u", null, "user", "go"),
    call("a0", "u", "call_0"), result("r0", "a0", "call_0", "first result"),
    call("a1", "r0", "call_0"), result("r1", "a1", "call_0", "second result"),
  ];
  const items = [
    { item: "entry", ordinal: 2, mid: "a0", parts: [{ id: "0", prefix: false }, { id: "call_0", prefix: false, rides: [ride(0, "first reminder")] }] },
    { item: "entry", ordinal: 4, mid: "a1", parts: [{ id: "0", prefix: false }, { id: "call_0", prefix: false, rides: [ride(1, "second reminder")] }] },
  ];
  const results = (messages: Observed[]) => messages.filter((message) => message.role === "toolResult")
    .map((message) => message.content.map((block: Observed) => block.text).join(""));
  const expected = ["first result\n\nfirst reminder", "second result\n\nsecond reminder"];
  const planned = makeStep({ connection: connection({ answer: { plan: { items, drop: {}, through: "r1", last_tag: 0 } } }), helpers: { toMessages }, clean });
  assert.deepEqual(results(await planned.render({}, manager(entries))), expected);
  // Pi hands a context handler copies of its messages, so only their order ties them to
  // the entries that store them.
  const pi = structuredClone(entries.map((entry) => entry.message));
  const ridesOnly = makeStep({ connection: connection({ answer: { per_request: true, ride_plan: { items } } }), helpers: { toMessages }, clean });
  assert.deepEqual(results(await ridesOnly.render({ messages: pi }, manager(entries))), expected);
});

test("a ride landed before the module recorded ride forms keeps Pi's old place, a newer one takes the helper's", async () => {
  const pi = [
    { role: "assistant", content: [{ type: "toolCall", id: "toolu_1", name: "read", arguments: {} }] },
    { role: "toolResult", toolCallId: "toolu_1", content: [{ type: "text", text: "Read image file" }, { type: "image", data: "AAAA", mimeType: "image/png" }] },
  ];
  const render = async (rides: unknown[]) => {
    const step = makeStep({ connection: connection({ answer: { per_request: true, ride_plan: { items: carrying("a", "toolu_1", rides) } } }), helpers: { toMessages }, clean });
    return (await step.render({ messages: pi }, manager([])))[1].content;
  };
  const image = pi[1]!.content[1];
  // Today's bytes: after the last text block, before the image.
  assert.deepEqual(await render([ride(0, "reminder", null)]), [{ type: "text", text: "Read image file\n\nreminder" }, image]);
  // The shared helper's: a text block of its own after the image.
  assert.deepEqual(await render([ride(0, "reminder")]), [{ type: "text", text: "Read image file" }, image, { type: "text", text: "\n\nreminder" }]);
});

test("a module refusal refuses the request, and isn't reported back", async () => {
  const module = connection({ answer: { refused: "compaction_unavailable" } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  await assert.rejects(step.render({}, manager([message("a", null, "user", "hi")])), { code: "compaction_unavailable" });
  assert.deepEqual(module.refusals, []);
});

test("a plan the extension can't render refuses the request and ends its run with the reason", async () => {
  const plan = { items: [{ item: "keep", mid: "missing", parts: [] }], through: null };
  const module = connection({ answer: { plan } });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean });
  await assert.rejects(step.render({}, manager([message("a", null, "user", "hi")])));
  assert.equal(module.refusals.length, 1);
  assert.match(module.refusals[0].reason, /^[a-z][a-z0-9_]*$/);
});

test("a module that doesn't answer in time refuses the request", async () => {
  const module = connection({ answer: () => new Promise(() => {}) });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean, deadlineMs: 20 });
  await assert.rejects(step.render({}, manager([message("a", null, "user", "hi")])), { code: "deadline" });
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["deadline"]);
});

test("a marker the module asked for is added at the turn boundary, keeping the entries after its cut", async () => {
  const entries = [message("a", null, "user", "one"), message("b", "a", "assistant", "two"),
    { type: "model_change", id: "m", parentId: "b" }, message("c", "m", "user", "three")];
  const marker = { id: "mk1", summary: "Earlier messages are summarised.", checkpoint: { checkpoint: 2, through: "b" } };
  const marking = markerOf(async () => marker);
  marking.install({ marker: "mk1" });
  const other = fake<BoundaryDraft>({ type: "custom", customType: "other-extension" });
  const appended = await marking.boundary({ entries: [other] }, manager(entries));
  assert.deepEqual(appended!.entries![0], other, "other extensions' entries stay first");
  assert.deepEqual(appended!.entries![1], {
    type: "compaction", summary: marker.summary, firstKeptEntryId: "c", tokensBefore: 0,
    details: { cortexkit_checkpoint: marker.checkpoint, [MARKER_DETAIL]: "mk1" },
  });
  assert.equal(await marking.boundary({}, manager(entries)), undefined, "it is added once");
});

// A marker whose stand-in module answers each marker question with what `marker` gives.
function markerOf(marker: () => Promise<unknown>) {
  return createMarker({ connection: fake<Pick<HeadConnection, "marker">>({ marker }) });
}

test("no marker is added when the module no longer waits for one, or none was asked for", async () => {
  const entries = [message("a", null, "user", "one")];
  const idle = markerOf(async () => assert.fail("not asked"));
  assert.equal(await idle.boundary({}, manager(entries)), undefined);
  const withdrawn = markerOf(async () => ({}));
  withdrawn.install({ marker: "mk1" });
  assert.equal(await withdrawn.boundary({}, manager(entries)), undefined);
  // A marker already written after its cut, by an earlier boundary, isn't written again,
  // and isn't asked for again.
  let asked = 0;
  const written = markerOf(async () => {
    asked++;
    return { id: "mk1", summary: "s", checkpoint: { checkpoint: 1, through: "a" } };
  });
  written.install({ marker: "mk1" });
  const withMarker = [...entries, { type: "compaction", id: "k", parentId: "a", details: { [MARKER_DETAIL]: "mk1" } }];
  assert.equal(await written.boundary({}, manager(withMarker)), undefined);
  assert.equal(await written.boundary({}, manager(withMarker)), undefined);
  assert.equal(asked, 1);
});

// A marker's check walks back from Pi's leaf only to the marker's cut, however long the
// session before it.
test("a marker looks only at the entries after its cut", async () => {
  const entries = Array.from({ length: 50 }, (_, n) => message(`e${n}`, n ? `e${n - 1}` : null, n % 2 ? "assistant" : "user", `${n}`));
  const marker = { id: "mk1", summary: "s", checkpoint: { checkpoint: 40, through: "e40" } };
  const marking = markerOf(async () => marker);
  marking.install({ marker: "mk1" });
  const looked: string[] = [];
  const byId = new Map(entries.map((entry) => [entry.id, entry]));
  const reader = fake<EntryReader>({ getLeafId: () => "e49", getEntry: (id: string) => { looked.push(id); return byId.get(id); } });
  const appended = await marking.boundary({}, reader);
  assert.equal((appended!.entries![0] as Observed).firstKeptEntryId, "e41");
  assert.deepEqual(looked.filter((id) => Number(id.slice(1)) < 40), [], "the walk went past the cut");
});

// A fake Pi package at `version`, as `readPiPackage` finds one: `dist/cli.js` beside
// `dist/index.js`, which exports what `loadPiHelpers` takes from Pi.
async function fakePiPackage(t: TestContext, version: string) {
  const root = await mkdtemp(join(tmpdir(), "thalamus-fake-pi-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(join(root, "dist"));
  await writeFile(join(root, "package.json"), JSON.stringify({ name: "@earendil-works/pi-coding-agent", version }));
  await writeFile(join(root, "dist", "cli.js"), "");
  await writeFile(join(root, "dist", "index.js"),
    `export const VERSION = ${JSON.stringify(version)};\nexport function sessionEntryToContextMessages() { return []; }\n`);
  return join(root, "dist", "cli.js");
}

// Attaching and loading Pi's helpers check the same versions: a version the bootstrap
// attaches from but the helpers refuse leaves every session unmanaged, with Pi's own
// prompt and tools.
test("pi_helpers_load_on_every_version_a_head_attaches_from", async (t) => {
  for (const version of [...TESTED_VERSIONS, "1.12.1"]) {
    const helpers = await loadPiHelpers({ entry: await fakePiPackage(t, version) });
    assert.equal(typeof helpers.toMessages, "function", version);
  }
  await assert.rejects(loadPiHelpers({ entry: await fakePiPackage(t, "1.5.1") }));
});

// A module that has gone away and comes back when the test says: while it is away the
// connection is in an outage, and a step waits.
function away(answer: unknown) {
  const order: string[] = [];
  let back!: () => void;
  const returned = new Promise<void>((resolve) => { back = resolve; });
  let gone = true;
  const module = {
    ...connection({ answer }),
    available: async () => { order.push("available"); await returned; },
    inOutage: () => gone,
  };
  const step = module.step;
  module.step = async (payload: unknown) => { order.push("step"); await returned; return step(payload); };
  return { module, order, returned: () => { gone = false; back(); } };
}

// The module is checked before the request asks it for anything: while the module is
// away, an ask alone would refuse the request on the step's own bound.
test("a request checks the module before it asks for its step", async () => {
  const outage = away({ per_request: false });
  const step = makeStep({ connection: outage.module, helpers: { toMessages }, clean, deadlineMs: 20 });
  const rendered = step.render({}, manager([message("a", null, "user", "hi")]));
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.deepEqual(outage.order, ["available"], "the request waits on the module, not yet on its step");
  outage.returned();
  assert.equal(await rendered, undefined);
  assert.deepEqual(outage.order, ["available", "step"]);
  assert.deepEqual(outage.module.refusals, [], "nothing was refused while the module was away");
});

// The wait for the module's answer keeps the step's own bound while the module answers,
// but an outage that starts during it gets the outage's deadline instead.
test("the wait for the step's answer is bounded by the step's deadline only while the module answers", async () => {
  const stuck = { ...connection({ answer: {} }), step: () => new Promise<never>(() => {}) };
  const step = makeStep({ connection: stuck, helpers: { toMessages }, clean, deadlineMs: 20 });
  await assert.rejects(step.render({}, manager([])), { code: "deadline" });
  let gone = true;
  let back!: () => void;
  const returned = new Promise<void>((resolve) => { back = resolve; });
  let answered = false;
  let recoveries = 0;
  let recoveredAt = 0;
  const base = connection({ answer: {} });
  const waits = makeStep({
    connection: { ...base,
      step: async (payload: unknown) => { await returned; answered = true; return base.step(payload); },
      available: async () => { if (gone) await returned; }, inOutage: () => gone,
      outageRecovery: () => ({ count: recoveries, elapsedMs: Date.now() - recoveredAt }) },
    helpers: { toMessages }, clean, deadlineMs: 20,
  });
  gone = false;
  const rendered = waits.render({}, manager([]));
  await new Promise((resolve) => setTimeout(resolve, 5));
  gone = true;
  await new Promise((resolve) => setTimeout(resolve, 100));
  gone = false;
  recoveries += 1;
  recoveredAt = Date.now();
  back();
  assert.equal(await rendered, undefined);
  assert.ok(answered);
});

// A request rendered after waiting out the module's absence is the very request it would
// have been without the wait: the wait changes when it goes out, never its bytes.
test("a request rendered after a wait for the module is byte-identical to one rendered without it", async () => {
  const entries = [message("a", null, "user", "first"), message("b", "a", "assistant", " 3 reply"),
    call("c", "b", "toolu_1"), result("d", "c", "toolu_1", "a result"), message("e", "d", "user", "second")];
  const plan = {
    items: [{ item: "insert", id: "summary", role: "user", texts: ["summary of a"] },
      { item: "keep", mid: "b", parts: [] }, { item: "keep", mid: "c", parts: [] }],
    through: "c", last_tag: 3,
  };
  const pi = [{ role: "user", content: "as Pi built it" }];
  for (const answer of [{ plan, view_version: 1 }, { per_request: false }, { per_request: true }]) {
    const direct = makeStep({ connection: connection({ answer }), helpers: { toMessages }, clean, now: () => 7 });
    const without = await direct.render({ messages: pi }, manager(entries), {}, "probe");
    const outage = away(answer);
    const waited = makeStep({ connection: outage.module, helpers: { toMessages }, clean, now: () => 7 });
    const rendering = waited.render({ messages: pi }, manager(entries), {}, "probe");
    setTimeout(outage.returned, 50);
    const after = await rendering;
    assert.equal(JSON.stringify(after), JSON.stringify(without), `the wait changed the request (${JSON.stringify(answer)})`);
    assert.deepEqual(outage.module.calls, [{ own_signs: true, at_ms: 7, model: "probe" }]);
  }
});


test("a step forwards the stored view render epoch and an absent epoch keeps Pi's old bytes", async () => {
  const image = { type: "image", mimeType: "image/png", data: "AAAA" };
  const entries: TestEntry[] = [
    { type: "message", id: "a", parentId: null, message: { role: "assistant", content: [{ type: "toolCall", id: "call", name: "read", arguments: {} }] } },
    { type: "message", id: "r", parentId: "a", message: { role: "toolResult", toolCallId: "call", content: [{ type: "text", text: "first" }, image, { type: "text", text: "last" }, image] } },
  ];
  const plan = { items: carrying("a", "call", [], { replace: [{ field: "output", value: "summary" }, { field: "attachments", value: ["3"] }] }), through: "r", last_tag: 0 };
  const render = async (extra: object) => {
    const step = makeStep({ connection: connection({ answer: { plan, ...extra } }), helpers: { toMessages }, clean });
    return (await step.render({}, manager(entries)))[1].content;
  };
  assert.deepEqual(await render({}), [{ type: "text", text: "summary" }]);
  assert.deepEqual(await render({ render_epoch: 2 }), [{ type: "text", text: "summary" }]);
  assert.deepEqual(await render({ render_epoch: 3 }), [{ type: "text", text: "summary" }, image]);
});

test("a step with a newer render epoch uses the newest known rules", async () => {
  const image = { type: "image", mimeType: "image/png", data: "AAAA" };
  const entries: TestEntry[] = [
    { type: "message", id: "a", parentId: null, message: { role: "assistant", content: [{ type: "toolCall", id: "call", name: "read", arguments: {} }] } },
    { type: "message", id: "r", parentId: "a", message: { role: "toolResult", toolCallId: "call", content: [{ type: "text", text: "first" }, image, { type: "text", text: "last" }, image] } },
  ];
  const plan = { items: carrying("a", "call", [], { replace: [{ field: "output", value: "summary" }, { field: "attachments", value: ["3"] }] }), through: "r", last_tag: 0 };
  const render = async (render_epoch: number) => {
    const module = connection({ answer: { plan, render_epoch } });
    const step = makeStep({ connection: module, helpers: { toMessages }, clean });
    const messages = await step.render({}, manager(entries));
    assert.deepEqual(module.refusals, []);
    return messages[1].content;
  };
  const newest = await render(3);
  assert.notDeepEqual(newest, await render(2));
  assert.deepEqual(await render(4), newest);
});

// The plan notes a module answer lists, keyed by the Pi entry each one follows, are held
// by that message's timestamp for the auth plugin. A request that leaves the anchor out,
// or an anchor that names no stored user message, is reported as missing.
test("a step holds its answer's plan notes by their anchor's timestamp and reports anchors a request leaves out", async () => {
  const stamped = (id: string, parentId: string | null, role: string, text: string, timestamp: number): TestEntry =>
    ({ type: "message", id, parentId, message: { role, content: [{ type: "text", text }], timestamp } });
  const entries = [stamped("u1", null, "user", "first", 1001), stamped("a1", "u1", "assistant", "reply", 1002)];
  const notes = createPlanNotes();
  let answer: object = { per_request: true, plan_notes: [{ after: "u1", texts: ["Your tools changed."] }, { after: "gone", texts: ["x"] }] };
  const module = connection({ answer: () => answer });
  const step = makeStep({ connection: module, helpers: { toMessages }, clean, planNotes: notes });
  const carrying = [{ role: "user", content: "first", timestamp: 1001 }];
  const timing: { plan_notes_missing?: string[] } = {};
  await step.render({ messages: carrying }, manager(entries), timing);
  assert.deepEqual(notes.held(), [{ after: "u1", after_user_timestamp: 1001, texts: ["Your tools changed."] }]);
  assert.deepEqual(timing.plan_notes_missing, ["gone"], "an anchor naming no stored entry is reported");
  // The next request no longer carries the anchor message: the note ends and is reported.
  answer = { per_request: true, plan_notes: [{ after: "u1", texts: ["Your tools changed."] }] };
  const later: { plan_notes_missing?: string[] } = {};
  await step.render({ messages: [{ role: "user", content: "summary", timestamp: 9 }] }, manager(entries), later);
  assert.deepEqual(later.plan_notes_missing, ["u1"]);
  assert.deepEqual(notes.held(), []);
});

// The resume trigger is read from the request's tail only: the newest resume message after
// the last assistant reply, with steers after it allowed, and none once a reply follows it.
test("the resume trigger is found after the last reply and never behind it", () => {
  const resume = (trigger: string) => ({ role: "custom", customType: "thalamus_resume", details: { trigger } });
  const user = { role: "user", content: "steer" };
  const reply = { role: "assistant", content: [] };
  const messages = (...list: unknown[]) => list as Parameters<typeof resumeTrigger>[0];
  assert.equal(resumeTrigger(messages(reply, resume("t1"), user)), "t1");
  assert.equal(resumeTrigger(messages(resume("old"), reply, user)), undefined);
  assert.equal(resumeTrigger(messages(reply, resume("t1"), resume("t2"))), "t2");
  assert.equal(resumeTrigger(undefined), undefined);
});
