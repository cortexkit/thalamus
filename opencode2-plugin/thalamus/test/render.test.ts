import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { libraryClean } from "../clean.ts";
import type { StoredRow } from "../host.ts";
import { leavesOutHostNotes, numberedReply, renderNumbered, RENDER_EPOCH_EFFORT_MARKERS, RENDER_EPOCH_ERROR_RESULTS, RENDER_EPOCH_HOST_NOTES, RENDER_EPOCH_OWN_BYTES, renderWithPlan, trace, UNRECORDED_RENDER_EPOCH, withoutHostNotes, withoutMessages, withoutParts, withoutUnsignedReasoning, withRides } from "../render.ts";
import type { Message, Part, ResultValue } from "../render.ts";
import { load } from "../vendor/compaction-view/index.mjs";
import type { HostPlan, PlanItem, PlanPart, Ride } from "../wire.ts";
import { fake } from "./fakes.ts";

// Part `index` of `message`, for reading back what a render left there.
const partOf = (message: Message | undefined, index: number) =>
  (message!.content as readonly Part[])[index] as unknown as Record<string, unknown>;

// Stored rows as OpenCode 2's API serves them, and the request messages OpenCode builds
// from them (`to-llm-message.ts`): a user prompt, an assistant step with a reasoning
// item, an empty text item, text and a tool whose result is its own message, and a
// newer prompt the plan doesn't cover yet.
const rows = fake<StoredRow[]>([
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
]);
const messages = fake<Message[]>([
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
]);
const clean = (text: string) => text.replace(/^\u00a7\d+\u00a7 /, "");

test("each request message is traced to its row and parts", () => {
  const traced = trace(messages, rows);
  assert.deepEqual(traced.map(({ owner, ids }) => [owner, ids]), [
    ["u1", ["text"]],
    ["a1", ["0", "2", "3"]],
    ["a1", ["3"]],
    ["u2", ["text"]],
  ]);
});

test("messages a restart left behind are left out, with the cut reply's tool results", () => {
  // a1 is the reply a stopped harness was writing, u2 the prompt the module stored to
  // resume: the request goes out as u1 alone, OpenCode's own object.
  const out = withoutMessages(messages, new Set(["a1", "u2"]));
  assert.equal(out.length, 1);
  assert.equal(out[0], messages[0]);
  // Only the named reply's results go with it: a later reply's stay.
  const later = fake<Message[]>([
    ...messages,
    { id: "a2", role: "assistant", content: [{ type: "tool-call", id: "call_2", name: "read", input: { path: "b" } }] },
    { role: "tool", content: [{ type: "tool-result", id: "call_2", name: "read", result: { type: "text", value: "file b" } }] },
  ]);
  assert.deepEqual(withoutMessages(later, new Set(["a1"])), [later[0], later[3], later[4], later[5]]);
  // Nothing listed: the messages as handed.
  assert.equal(withoutMessages(messages, undefined), messages);
  assert.equal(withoutMessages(messages, new Set()), messages);
  assert.deepEqual(withoutMessages(messages, new Set(["gone"])), messages);
});

test("OpenCode's own notes are left out; effort markers and stored messages stay", () => {
  const note = { role: "system", content: [{ type: "text", text: "The Code Mode tool catalog has changed." }] };
  const updatedNote = { role: "system", content: [{ type: "text", text: "Code Mode catalog updated. This catalog replaces the previous one:\n\n## Execute" }] };
  const effort = { role: "system", content: [{ type: "effort", effort: "high", previous: "low" }] };
  const tail = { id: "u2", role: "user", content: [{ type: "text", text: "again" }] };
  const messages = fake<Message[]>([
    { id: "u1", role: "user", content: [{ type: "text", text: "hi" }] },
    effort,
    note,
    updatedNote,
    tail,
  ]);
  assert.deepEqual(withoutHostNotes(messages), [messages[0], effort, tail]);
  const clean = withoutHostNotes(messages);
  assert.equal(withoutHostNotes(clean), clean);
});

test("OpenCode 2.7 gives both the catalog note and effort marker an id", () => {
  const messages = fake<Message[]>([
    { id: "note", role: "system", content: "Code Mode catalog updated. This catalog replaces the previous one:" },
    { id: "switch", role: "system", content: [{ type: "effort", effort: "high", previous: "low" }] },
    { id: "user", role: "user", content: "Code Mode catalog updated." },
  ]);
  const kept = withoutHostNotes(messages);
  assert.deepEqual(kept, messages.slice(1));
  assert.deepEqual(trace(kept.slice(0, 1), fake<StoredRow[]>([{ id: "switch", type: "model-switched" }])),
    [{ owner: "switch", ids: [null], message: messages[1] }]);
});

test("notes are left out from the host-notes epoch on, and always without a compaction plan", () => {
  assert.equal(leavesOutHostNotes(true, RENDER_EPOCH_EFFORT_MARKERS), false);
  assert.equal(leavesOutHostNotes(true, UNRECORDED_RENDER_EPOCH), false);
  assert.equal(leavesOutHostNotes(true, RENDER_EPOCH_HOST_NOTES), true);
  assert.equal(leavesOutHostNotes(true, RENDER_EPOCH_HOST_NOTES + 1), true);
  assert.equal(leavesOutHostNotes(false, UNRECORDED_RENDER_EPOCH), true);
});

test("a signed floor's drop takes only the named parts out of OpenCode's own messages", () => {
  // The reasoning item of a1 (part "0") is signed reasoning the floor retired.
  const out = withoutParts(messages, rows, { a1: ["0"] });
  assert.equal(out.length, messages.length);
  assert.deepEqual(out[1]!.content, (messages[1]!.content as readonly Part[]).slice(1));
  // Every other message is OpenCode's own object, unchanged.
  for (const index of [0, 2, 3]) assert.equal(out[index], messages[index]);
  // No drop, or one naming nothing the request carries: the messages as built.
  assert.equal(withoutParts(messages, rows, undefined), messages);
  assert.equal(withoutParts(messages, rows, {}), messages);
  assert.deepEqual(withoutParts(messages, rows, { gone: ["0"] }), messages);
  // A message left with no part isn't sent at all.
  const only = fake<StoredRow[]>([{ id: "a9", type: "assistant", content: [{ type: "reasoning", text: "alone" }] }]);
  const alone = fake<Message[]>([
    { id: "a9", role: "assistant", content: [{ type: "reasoning", text: "alone", providerMetadata: { anthropic: { signature: "s" } } }] },
  ]);
  assert.deepEqual(withoutParts(alone, only, { a9: ["0"] }), []);
});

test("the plan's inserts, drops, replaces and numbers are applied to OpenCode's own messages", () => {
  const plan: HostPlan = {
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
  assert.deepEqual(out[0]!.content, [{ type: "text", text: "What came before." }]);
  // The reasoning part goes out as OpenCode built it, signature and all.
  assert.equal(partOf(out[1], 0), partOf(messages[1], 0));
  assert.equal(partOf(out[1], 1).text, "\u00a77\u00a7 Looking now.");
  assert.deepEqual(partOf(out[2], 0).result, { type: "text", value: "\u00a78\u00a7 [dropped]" });
  // Newer than the plan: as OpenCode built it.
  assert.equal(out[3], messages[3]);
});

test("a replaced input field changes the call's input and leaves its result alone", () => {
  const plan: HostPlan = {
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
  assert.deepEqual(partOf(out[0], 2).input, { path: "[trimmed]" });
  assert.deepEqual(partOf(out[1], 0).result, { type: "text", value: "file a" });
});

test("a view may replace a result's output and its attachments together, in either order", () => {
  // A screenshot tool's result as OpenCode builds it: its text, then two images.
  const first = { type: "media", mediaType: "image/jpeg", data: "one" };
  const second = { type: "media", mediaType: "image/jpeg", data: "two" };
  const shot = fake<Message[]>(messages.map((message) => (message.role !== "tool" ? message : {
    role: "tool",
    content: [{ type: "tool-result", id: "call_1", name: "read", result: { type: "content", value: [{ type: "text", text: "a screen" }, first, second] } }],
  })));
  const render = (replace: PlanPart["replace"]) => partOf(renderWithPlan(shot, rows, {
    items: [{ item: "entry", mid: "a1", parts: [
      { id: "0", prefix: false },
      { id: "2", prefix: false },
      { id: "3", prefix: true, tag: 8, replace },
    ] }],
    drop: {},
    through: "a1",
    last_tag: 8,
  }, clean)[1], 0).result;
  const output = { field: "output", value: "[a summary]" };
  const none = { field: "attachments", value: [] };
  // The summary with no image: the result is its text alone, whichever edit comes first.
  const text = { type: "text", value: "\u00a78\u00a7 [a summary]" };
  assert.deepEqual(render(fake([output, none])), text);
  assert.deepEqual(render(fake([none, output])), text);
  // The summary with the second image kept: the image follows the replaced text.
  assert.deepEqual(render(fake([output, { field: "attachments", value: ["2"] }])),
    { type: "content", value: [{ type: "text", text: "\u00a78\u00a7 [a summary]" }, second] });
  // Attachments alone are filtered in place, as before.
  assert.deepEqual(render(fake([{ field: "attachments", value: ["1"] }])),
    { type: "content", value: [{ type: "text", text: "\u00a78\u00a7 a screen" }, first] });
  // An attachment the result doesn't hold can't be kept: the step is refused.
  assert.throws(() => render(fake([output, { field: "attachments", value: ["7"] }])), { code: "plan_stale" });
  // A result with no attachment takes an empty list as nothing to do.
  const plain = partOf(renderWithPlan(messages, rows, {
    items: [{ item: "entry", mid: "a1", parts: [
      { id: "0", prefix: false },
      { id: "2", prefix: false },
      { id: "3", prefix: false, replace: fake([none]) },
    ] }],
    drop: {},
    through: "a1",
    last_tag: 0,
  }, clean)[1], 0).result;
  assert.deepEqual(plain, { type: "text", value: "file a" });
});

test("a call whose input a view edited loses its thought signature and keeps other provider state", () => {
  const signed = fake<Message[]>(messages.map((message) => {
    if (message.id !== "a1") return message;
    const content = (message.content as readonly Part[]).map((part) =>
      part.type === "tool-call"
        ? { ...part, providerMetadata: { google: { thoughtSignature: "sig", other: 1 } } }
        : part);
    return { ...message, content };
  }));
  const plan = (replace: PlanPart["replace"]): HostPlan => ({
    items: [{ item: "entry", mid: "a1", parts: [
      { id: "0", prefix: false },
      { id: "2", prefix: false },
      { id: "3", prefix: false, ...(replace ? { replace } : {}) },
    ] }],
    drop: {},
    through: "a1",
    last_tag: 0,
  });
  const edited = renderWithPlan(signed, rows, plan([{ field: "input.path", value: "[trimmed]" }]), clean);
  assert.deepEqual(partOf(edited[0], 2).providerMetadata, { google: { other: 1 } });
  // A call no view edited goes out with its signature, as OpenCode built it.
  const kept = renderWithPlan(signed, rows, plan(undefined), clean);
  assert.deepEqual(partOf(kept[0], 2).providerMetadata, { google: { thoughtSignature: "sig", other: 1 } });
  // A call whose provider state is under OpenCode 2.4.6's `native` key loses it there.
  const native = fake<Message[]>(messages.map((message) => {
    if (message.id !== "a1") return message;
    const content = (message.content as readonly Part[]).map((part) =>
      part.type === "tool-call" ? { ...part, native: { google: { thoughtSignature: "sig", other: 1 } } } : part);
    return { ...message, content };
  }));
  const editedNative = renderWithPlan(native, rows, plan([{ field: "input.path", value: "[trimmed]" }]), clean);
  assert.deepEqual((partOf(editedNative[0], 2) as { native?: unknown }).native, { google: { other: 1 } });
});

test("a dropped tool part leaves out its call and its result", () => {
  const plan: HostPlan = {
    items: [{ item: "entry", mid: "a1", parts: [{ id: "0", prefix: false }, { id: "2", prefix: false }] }],
    drop: { a1: ["3"] },
    through: "u2",
    last_tag: 0,
  };
  const out = renderWithPlan(messages, rows, plan, clean);
  assert.deepEqual(out.map((message) => message.id ?? message.role), ["a1"]);
  assert.deepEqual((out[0]!.content as readonly Part[]).map((part) => part.type), ["reasoning", "text"]);
});

test("a plan naming a message the request didn't load is refused", () => {
  const plan: HostPlan = { items: [{ item: "entry", mid: "gone", parts: [] }], drop: {}, through: "a1", last_tag: 0 };
  assert.throws(() => renderWithPlan(messages, rows, plan, clean), { code: "plan_stale" });
});

test("an effort marker goes with the model switch row it comes from", () => {
  // A model switch that changes only the effort level within one model: OpenCode stores
  // agent and model switch rows, and sends the model switch as a system message holding
  // one effort item, with no id.
  const switched = fake<StoredRow[]>([
    ...rows.slice(0, 2),
    { id: "as1", type: "agent-switched", agent: "build" },
    { id: "ms1", type: "model-switched", model: { providerID: "anthropic", id: "opus", variant: "high" } },
    rows[2],
  ]);
  const effort = fake<Message>({ role: "system", content: [{ type: "effort", effort: "high", previous: "max" }] });
  const request = [...messages.slice(0, 3), effort, messages[3]];
  const traced = trace(request, switched);
  assert.deepEqual(traced.map(({ owner }) => owner), ["u1", "a1", "a1", "ms1", "u2"]);
  assert.deepEqual(traced[3]!.ids, [null]);

  // Newer than the plan, it goes out as OpenCode built it, in its place.
  const plan: HostPlan = {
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

test("an effort marker goes out with the turn it changes when the plan keeps that turn", () => {
  const switched = fake<StoredRow[]>([
    ...rows.slice(0, 2),
    { id: "as1", type: "agent-switched", agent: "build" },
    { id: "ms1", type: "model-switched", model: { providerID: "anthropic", id: "opus", variant: "low" } },
    rows[2],
  ]);
  const effort = fake<Message>({ role: "system", content: [{ type: "effort", effort: "low", previous: "high" }] });
  const request = [...messages.slice(0, 3), effort, messages[3]];
  const u2 = trace(request, switched)[4]!;
  const plan: HostPlan = {
    items: [
      { item: "entry", mid: "a1", parts: [{ id: "0", prefix: false }, { id: "2", prefix: false }, { id: "3", prefix: false }] },
      { item: "entry", mid: "u2", parts: u2.ids.filter((id) => id !== null).map((id) => ({ id: id!, prefix: false })) },
    ],
    drop: {},
    through: "u2",
    last_tag: 0,
  };
  // Under an earlier epoch the plan covers the switch row and names no item for it, so
  // the marker is left out, as every request already sent under such a view left it.
  const before = renderWithPlan(request, switched, plan, clean, RENDER_EPOCH_EFFORT_MARKERS - 1);
  assert.deepEqual(before.map((message) => message.id ?? message.role), ["a1", "tool", "u2"]);
  // From the marker epoch it goes right before the prompt of the turn it changes.
  const after = renderWithPlan(request, switched, plan, clean, RENDER_EPOCH_EFFORT_MARKERS);
  assert.deepEqual(after.map((message) => message.id ?? message.role), ["a1", "tool", "system", "u2"]);
  assert.equal(after[2], effort);
  // A plan that cuts the turn's prompt drops its marker with it.
  const cut: HostPlan = { ...plan, items: [{ id: "head", item: "insert", role: "user", texts: ["What came before."] }] };
  const summarized = renderWithPlan(request, switched, cut, clean, RENDER_EPOCH_EFFORT_MARKERS);
  assert.ok(!summarized.includes(effort));
  // Finding each marker's switch row and turn copies no part of the rows: a window with
  // an effort change on many turns would otherwise copy the rest of the rows per change.
  let copies = 0;
  const counted = Object.assign([...switched], {
    slice(...args: [number?, number?]) { copies++; return Array.prototype.slice.apply(this, args); },
  }) as StoredRow[];
  renderWithPlan(request, counted, plan, clean, RENDER_EPOCH_EFFORT_MARKERS);
  assert.equal(copies, 0);
});

test("a request part no row accounts for is refused", () => {
  const changed = structuredClone(messages);
  partOf(changed[1], 1).text = "something OpenCode never stored";
  assert.throws(() => trace(changed, rows), { code: "plan_stale" });
});

test("a ride's text follows its call's result, and only that call's", () => {
  const rows = fake<StoredRow[]>([
    { id: "msg_u", type: "user", text: "go" },
    { id: "msg_a", type: "assistant", finish: "tool-calls", content: [
      { type: "tool", id: "call_1" }, { type: "tool", id: "call_2" }, { type: "tool", id: "call_3" },
    ] },
  ]);
  const messages = fake<Message[]>([
    { role: "user", content: "go" },
    { role: "assistant", content: [{ type: "tool-call", id: "call_1" }, { type: "tool-call", id: "call_2" }, { type: "tool-call", id: "call_3" }] },
    { role: "tool", content: [
      { type: "tool-result", id: "call_1", result: { type: "text", value: "one" } },
      { type: "tool-result", id: "call_2", result: { type: "content", value: [{ type: "text", text: "two" }] } },
      { type: "tool-result", id: "call_3", result: { type: "error-text", error: "three" } },
    ] },
  ]);
  const ride = (index: number, text: string): Ride => ({ index, sender: "notifier", text, text_bytes: text.length });
  const items: PlanItem[] = [
    { item: "entry", ordinal: 2, mid: "msg_a", parts: [
      { id: "0", prefix: false, rides: [ride(0, "first"), ride(1, "second")] },
      { id: "1", prefix: false, rides: [ride(0, "note")] },
      { id: "2", prefix: false, rides: [ride(0, "after error")] },
    ] },
    { item: "entry", ordinal: 9, mid: "msg_gone", parts: [{ id: "0", prefix: false, rides: [ride(0, "not in this request")] }] },
  ];
  const out = withRides(messages, rows, items);
  const results = (out[2]!.content as readonly Part[]).map((part) => (part as { result?: unknown }).result);
  assert.deepEqual(results[0], { type: "text", value: "one\n\nfirst\n\nsecond" });
  assert.deepEqual(results[1], { type: "content", value: [{ type: "text", text: "two\n\nnote" }] });
  assert.deepEqual(results[2], { type: "error-text", error: "three\n\nafter error" });
  assert.equal(out[0], messages[0], "messages without a ride are the same objects");
  assert.equal(out[1], messages[1]);
  assert.equal(JSON.stringify(out).includes("not in this request"), false);
  assert.deepEqual(withRides(messages, rows, []), messages);
});

// A model may use a call id again in a later step: OpenCode 2 stores both steps' tool
// items under the same id, each in its own assistant row.
const reusedRows = fake<StoredRow[]>([
  { id: "u1", type: "user", text: "go" },
  { id: "a1", type: "assistant", content: [{ type: "tool", id: "call_1", name: "read", state: { status: "completed", input: {}, content: [] } }] },
  { id: "u2", type: "user", text: "again" },
  { id: "a2", type: "assistant", content: [{ type: "tool", id: "call_1", name: "read", state: { status: "completed", input: {}, content: [] } }] },
]);
const reusedMessages = fake<Message[]>([
  { id: "u1", role: "user", content: [{ type: "text", text: "go" }] },
  { id: "a1", role: "assistant", content: [{ type: "tool-call", id: "call_1", name: "read", input: {} }] },
  { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "read", result: { type: "text", value: "first" } }] },
  { id: "u2", role: "user", content: [{ type: "text", text: "again" }] },
  { id: "a2", role: "assistant", content: [{ type: "tool-call", id: "call_1", name: "read", input: {} }] },
  { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "read", result: { type: "text", value: "second" } }] },
]);

test("a call id used again in a later step traces each result to its own step", () => {
  assert.deepEqual(trace(reusedMessages, reusedRows).map(({ owner, ids }) => [owner, ids]), [
    ["u1", ["text"]],
    ["a1", ["0"]],
    ["a1", ["0"]],
    ["u2", ["text"]],
    ["a2", ["0"]],
    ["a2", ["0"]],
  ]);
  // A plan numbering both steps' tool parts numbers each result with its own step's tag,
  // and keeps each result after its own call.
  const plan: HostPlan = {
    items: ["u1", "a1", "u2", "a2"].map((mid, index) => ({ item: "entry" as const, mid, parts: [
      mid.startsWith("u") ? { id: "text", prefix: false } : { id: "0", prefix: true, tag: index + 1 },
    ] })),
    drop: {},
    through: "a2",
    last_tag: 4,
  };
  const out = renderWithPlan(reusedMessages, reusedRows, plan, clean);
  assert.deepEqual(out.map((message) => message.id ?? message.role), ["u1", "a1", "tool", "u2", "a2", "tool"]);
  assert.deepEqual(partOf(out[2], 0).result, { type: "text", value: "\u00a72\u00a7 first" });
  assert.deepEqual(partOf(out[5], 0).result, { type: "text", value: "\u00a74\u00a7 second" });
});

test("a call id used again in a later step takes each step's own rides", () => {
  const ride = (text: string): Ride => ({ index: 0, sender: "notifier", text, text_bytes: text.length });
  const items: PlanItem[] = [
    { item: "entry", ordinal: 2, mid: "a1", parts: [{ id: "0", prefix: false, rides: [ride("early")] }] },
    { item: "entry", ordinal: 4, mid: "a2", parts: [{ id: "0", prefix: false, rides: [ride("late")] }] },
  ];
  const out = withRides(reusedMessages, reusedRows, items);
  assert.deepEqual(partOf(out[2], 0).result, { type: "text", value: "first\n\nearly" });
  assert.deepEqual(partOf(out[5], 0).result, { type: "text", value: "second\n\nlate" });
  // Only the earlier step carries a ride: the later step's result stays as it was.
  const early = withRides(reusedMessages, reusedRows, items.slice(0, 1));
  assert.deepEqual(partOf(early[2], 0).result, { type: "text", value: "first\n\nearly" });
  assert.equal(early[5], reusedMessages[5]);
});

test("a planned request carries exactly the rides its plan lists, and a view may name delivered", () => {
  const ride: Ride = { index: 0, sender: "notifier", send_id: "s", forms: ["tool_result"], text: "reminder", text_bytes: 8 };
  const plan = (part: Partial<PlanPart>): HostPlan => ({ items: [{ item: "entry", mid: "a1", parts: [{ id: "0", prefix: false }, { id: "2", prefix: false }, { id: "3", prefix: false, ...part }] }],
    drop: {}, through: "a1", last_tag: 0 });
  const render = (planned: HostPlan) => partOf(withRides(renderWithPlan(messages, rows, planned, clean), rows, planned.items)[1], 0).result;
  assert.deepEqual(render(plan({ rides: [ride] })), { type: "text", value: "file a\n\nreminder" });
  // A view that replaces the result keeps its rides only where its plan still lists them.
  assert.deepEqual(render(plan({ replace: [{ field: "output", value: "[dropped]" }] })), { type: "text", value: "[dropped]" });
  assert.deepEqual(render(plan({ replace: [{ field: "output", value: "[dropped]" }], rides: [ride] })),
    { type: "text", value: "[dropped]\n\nreminder" });
  // A view that names the delivered list renders, where OpenCode 2 used to refuse it.
  assert.deepEqual(render(plan({ replace: [{ field: "delivered", value: [] }] })), { type: "text", value: "file a" });
});

// A step whose tool call failed, as OpenCode 2.2.3 stores it and builds its request: the
// result is `{type: "error", value: {error, content}}`, which every provider protocol
// sends as the value's JSON text.
const failedRows = fake<StoredRow[]>([
  { id: "u1", type: "user", text: "Write it." },
  { id: "a1", type: "assistant", content: [{ type: "tool", id: "call_1", name: "write",
    state: { status: "error", input: { path: "a" }, error: { type: "unknown", message: "denied" }, content: [] } }] },
]);
const failedResult = { type: "error", value: { error: { type: "unknown", message: "denied" }, content: [] } };
const failedMessages = fake<Message[]>([
  { id: "u1", role: "user", content: [{ type: "text", text: "Write it." }] },
  { id: "a1", role: "assistant", content: [{ type: "tool-call", id: "call_1", name: "write", input: { path: "a" } }] },
  { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "write", result: failedResult }] },
]);
// The failed call's part numbered 3, with a send riding its result.
const failedPlan = (part: Partial<PlanPart>): HostPlan => ({
  items: [
    { item: "entry", mid: "u1", parts: [{ id: "text", prefix: false }] },
    { item: "entry", mid: "a1", parts: [{ id: "0", prefix: true, tag: 3, rides: [
      { index: 0, sender: "notifier", send_id: "s", forms: ["tool_result"], text: "Remember to reduce.", text_bytes: 19 },
    ], ...part }] },
  ],
  drop: {},
  through: "a1",
  last_tag: 3,
});
// The failed call's result as a request rendered by `epoch` sends it.
const failedSent = (plan: HostPlan, epoch?: number) =>
  partOf(withRides(renderWithPlan(failedMessages, failedRows, plan, clean, epoch), failedRows, plan.items, epoch)[2], 0).result;
const replaced = { replace: [{ field: "output", value: "[failed call trimmed]" }] };

test("a view of the current render epoch numbers OpenCode's own failed result, keeps its ride, and replaces its output in its shape", () => {
  // The text a provider is sent for the value, with the number in front and the ride after.
  assert.deepEqual(failedSent(failedPlan({}), RENDER_EPOCH_ERROR_RESULTS), {
    type: "error",
    value: '\u00a73\u00a7 {"error":{"type":"unknown","message":"denied"},"content":[]}\n\nRemember to reduce.',
  });
  assert.deepEqual(failedSent(failedPlan(replaced), RENDER_EPOCH_ERROR_RESULTS),
    { type: "error", value: "\u00a73\u00a7 [failed call trimmed]\n\nRemember to reduce." });
  // With no number to show and nothing riding it, it goes out as OpenCode built it.
  assert.equal(failedSent(failedPlan({ prefix: false, rides: [] }), RENDER_EPOCH_ERROR_RESULTS), failedResult);
  assert.deepEqual(failedResult, { type: "error", value: { error: { type: "unknown", message: "denied" }, content: [] } },
    "OpenCode's own result object is never changed");
});

test("a view of an earlier render epoch renders OpenCode's own failed result as the requests already sent had it", () => {
  // A view served before epochs were recorded, and a session with no view, which names none.
  for (const epoch of [UNRECORDED_RENDER_EPOCH, undefined]) {
    // No number, and its ride left out.
    assert.equal(failedSent(failedPlan({}), epoch), failedResult, `epoch ${epoch}`);
    // A replaced output makes it a text result, which takes the number and the ride.
    assert.deepEqual(failedSent(failedPlan(replaced), epoch),
      { type: "text", value: "\u00a73\u00a7 [failed call trimmed]\n\nRemember to reduce." }, `epoch ${epoch}`);
  }
});


// The module builds each case's plan over OpenCode 2 rows and records the texts the
// view library itself renders for it, each tool result followed by the sends that ride
// it (neutral::plan::tests::the_render_vectors_are_what_the_library_renders).
type RenderVectors = {
  cases: {
    name: string;
    messages: Message[];
    rows: StoredRow[];
    plan: HostPlan;
    expected: unknown;
    version: number;
    entries: unknown;
    edits: unknown;
  }[];
};
type RideVectors = {
  strings: { name: string; output: string; rides: string[]; expected: string }[];
  content: { name: string; input: ContentValue[]; rides: string[]; expected: ContentValue[] }[];
};
// A vector's content item: a text, or anything else standing for a file.
type ContentValue = { text?: unknown };
const renderVectors = JSON.parse(readFileSync(new URL("./vectors/render-plan-opencode2.json", import.meta.url), "utf8")) as RenderVectors;
// The llm-runner contract's own ride vectors, with the bytes its shared `rides` helper
// gives for each, recorded by the same module test.
const rideVectors = JSON.parse(readFileSync(new URL("../../../crates/thalamus-harness-module/src/neutral/vectors/rides.json", import.meta.url), "utf8")) as RideVectors;

const resultText = (result: ResultValue | undefined) => {
  if (result?.type === "text") return result.value;
  if (result && "error" in result) return String(result.error);
  const items = (result as { value?: readonly { type: string; text?: string }[] } | undefined)?.value ?? [];
  return items.filter((item) => item.type === "text").map((item) => item.text).join("\n");
};

// The texts the model sees, one list per row as the library counts them: a tool call's
// result text sits with the message holding the call, at the call's place.
function textsBySource(messages: readonly Message[]) {
  const results = new Map(messages.filter((m) => m.role === "tool")
    .flatMap((m) => (m.content as readonly Part[]).map((part) => { const result = part as { id: string; result: ResultValue }; return [result.id, result.result] as const; })));
  return messages.filter((message) => message.role !== "tool").map((message) => ({
    source: message.id,
    texts: (typeof message.content === "string" ? [{ type: "text", text: message.content } as Part] : message.content).flatMap((part) => {
      if (part.type === "text") return part.text === "" ? [] : [part.text];
      if (part.type === "tool-call" && results.has(part.id)) return [resultText(results.get(part.id))];
      return [];
    }),
  }));
}

test("the plan and its rides render what the library renders", async () => {
  const library = await load();
  const cleaned = (text: string) => {
    const answer = library.call("clean_reply", { text }) as { ok?: { text: string } };
    assert.ok(answer.ok, JSON.stringify(answer));
    return answer.ok.text;
  };
  assert.ok(renderVectors.cases.length > 0);
  for (const vector of renderVectors.cases) {
    const rendered = renderWithPlan(vector.messages, vector.rows, vector.plan, cleaned);
    const sent = withRides(rendered, vector.rows, vector.plan.items);
    assert.deepEqual(textsBySource(sent), vector.expected, vector.name);
    // The WebAssembly build plans the same parts and rides at the same plan version.
    const planned = library.call("plan_at", { version: vector.version, entries: vector.entries, edits: vector.edits }) as { ok?: { items: unknown } };
    assert.ok(planned.ok, JSON.stringify(planned));
    assert.deepEqual(planned.ok.items, vector.plan.items, vector.name);
  }
});

// The vendored library is the view library 0.2 build: a ride delivered as
// `turn_system_cleared` renders cleared only on a route that clears it at the next user
// message and is left out on any other, and every other form renders as before. The
// module applies this rule with the same library before it answers a request's turn notes
// (`runner::turn_notes`), so a cleared note never reaches the plugin as a ride to append.
test("the library renders a cleared ride only on a route that clears it", async () => {
  const library = await load();
  assert.deepEqual(library.call("cleared_ride", { form: "turn_system_cleared", route_clears: true }), { ok: { render: "cleared" } });
  assert.deepEqual(library.call("cleared_ride", { form: "turn_system_cleared", route_clears: false }), { ok: { render: "omit" } });
  for (const form of ["tool_result", "turn_system"]) {
    for (const route_clears of [true, false]) {
      assert.deepEqual(library.call("cleared_ride", { form, route_clears }), { ok: { render: "form", form } });
    }
  }
});

test("rides land where the shared helper puts them, on the helper's own vectors", () => {
  const rows = fake<StoredRow[]>([{ id: "a", type: "assistant", content: [{ type: "tool", id: "call" }] }]);
  // The tool part at position 0 of `a` carries the case's rides.
  const listed = (texts: string[]): PlanItem[] => [{ item: "entry", ordinal: 1, mid: "a", parts: [{ id: "0", prefix: false,
    rides: texts.map((text, index) => ({ index, sender: "notifier", send_id: `send-${index}`, forms: ["tool_result"], text, text_bytes: text.length })) }] }];
  const carried = (result: unknown, texts: string[]) =>
    partOf(withRides(fake<Message[]>([{ role: "tool", content: [{ type: "tool-result", id: "call", result }] }]), rows, listed(texts))[0], 0).result;
  for (const vector of rideVectors.strings) {
    // A result's text and a failed call's error text are each one text item.
    assert.deepEqual(carried({ type: "text", value: vector.output }, vector.rides), { type: "text", value: vector.expected }, vector.name);
    assert.deepEqual(carried({ type: "error-text", error: vector.output }, vector.rides), { type: "error-text", error: vector.expected }, vector.name);
  }
  // A vector's other items stand for files, which OpenCode carries as items of their own.
  const item = (value: ContentValue) => (typeof value.text === "string" ? { type: "text", text: value.text }
    : { type: "media", data: JSON.stringify(value), mediaType: "image/png" });
  assert.ok(rideVectors.content.length > 0 && rideVectors.strings.length > 0);
  for (const vector of rideVectors.content) {
    assert.deepEqual(carried({ type: "content", value: vector.input.map(item) }, vector.rides),
      { type: "content", value: vector.expected.map(item) }, vector.name);
  }
});

// Model reasoning goes back to Anthropic only as a block Anthropic signed itself: another
// model's reasoning, which OpenCode hands on unsigned after a model switch, is left out,
// and so is an assistant message left with nothing.
test("an Anthropic request carries only reasoning Anthropic signed", () => {
  const signed = { type: "reasoning", text: "mine", providerMetadata: { anthropic: { signature: "sig" } } };
  const redacted = { type: "reasoning", text: "", providerMetadata: { anthropic: { redactedData: "opaque" } } };
  const foreign = { type: "reasoning", text: "another model's thought" };
  const emptySignature = { type: "reasoning", text: "x", providerMetadata: { anthropic: { signature: " " } } };
  const messages = fake<Message[]>([
    { role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [signed, redacted, foreign, emptySignature, { type: "text", text: "ok" }] },
    { id: "msg_b", role: "assistant", content: [foreign] },
    { role: "user", content: [{ type: "text", text: "again" }] },
  ]);
  assert.deepEqual(JSON.parse(JSON.stringify(withoutUnsignedReasoning(messages, "anthropic"))), [
    { role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [signed, redacted, { type: "text", text: "ok" }] },
    { role: "user", content: [{ type: "text", text: "again" }] },
  ]);
  // Other providers keep OpenCode's own handling, apart from reasoning recorded with an
  // empty signature; nothing to leave out returns the same array.
  assert.deepEqual(JSON.parse(JSON.stringify(withoutUnsignedReasoning(messages, "openai"))), [
    { role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [signed, redacted, foreign, { type: "text", text: "ok" }] },
    { id: "msg_b", role: "assistant", content: [foreign] },
    { role: "user", content: [{ type: "text", text: "again" }] },
  ]);
  const forOpenai = withoutUnsignedReasoning(messages, "openai");
  assert.equal(withoutUnsignedReasoning(forOpenai, "openai"), forOpenai);
  const clean = withoutUnsignedReasoning(messages, "anthropic");
  assert.equal(withoutUnsignedReasoning(clean, "anthropic"), clean);
  // OpenCode's native driver uses the same signature metadata on the API-key provider.
  assert.deepEqual(withoutUnsignedReasoning(messages, "anthropic-platform"), clean);
  assert.equal(withoutUnsignedReasoning(clean, "anthropic-platform"), clean);
  // OpenCode Go hands its Claude models' requests on to Anthropic; its other models keep
  // reasoning that has no signature of its own.
  assert.deepEqual(withoutUnsignedReasoning(messages, "opencode-go", "claude-haiku-5-5"), clean);
  assert.deepEqual(withoutUnsignedReasoning(messages, "opencode-go", "glm-5.3"), withoutUnsignedReasoning(messages, "openai"));
});

// OpenCode 2.4.5 sends a thinking block that ended unsigned back with an empty signature
// on every provider id its Anthropic adapter serves; 2.4.4 left it out. Such a provider
// gets the 2.4.4 bytes: only reasoning recorded with an empty signature goes. OpenCode
// records it under its API's metadata key (`anthropic`), not the provider id: `ended` is
// the part a real OpenCode 2.4.5 hands the hook for a custom provider id `claude`.
test("another provider leaves out only reasoning recorded with an empty signature", () => {
  const ended = { type: "reasoning", text: "cut short", providerMetadata: { anthropic: { signature: "" } } };
  const endedOwnKey = { type: "reasoning", text: "cut short too", providerMetadata: { claude: { signature: "" } } };
  const signed = { type: "reasoning", text: "kept", providerMetadata: { anthropic: { signature: "sig" } } };
  const redacted = { type: "reasoning", text: "", providerMetadata: { anthropic: { signature: "", redactedData: "r" } } };
  const encrypted = { type: "reasoning", text: "e", encrypted: "blob", providerMetadata: { anthropic: { signature: "" } } };
  const plain = { type: "reasoning", text: "no signature recorded" };
  const messages = fake<Message[]>([
    { role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [ended, endedOwnKey, signed, redacted, encrypted, plain, { type: "text", text: "ok" }] },
    { id: "msg_b", role: "assistant", content: [ended] },
    { role: "user", content: [{ type: "text", text: "again" }] },
  ]);
  assert.deepEqual(JSON.parse(JSON.stringify(withoutUnsignedReasoning(messages, "claude"))), [
    { role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [signed, redacted, encrypted, plain, { type: "text", text: "ok" }] },
    { role: "user", content: [{ type: "text", text: "again" }] },
  ]);
  const clean = withoutUnsignedReasoning(messages, "claude");
  assert.equal(withoutUnsignedReasoning(clean, "claude"), clean);
  assert.equal(withoutUnsignedReasoning(messages, undefined), messages);
});

// OpenCode 2.4.6's own schema names a part's provider state `native` and renames it to
// `providerMetadata` for hooks. A part that reaches the hook under `native` reads the
// same: its signature still counts, and an empty one is still left out.
test("reasoning signed under the native key reads as signed", () => {
  const signed = { type: "reasoning", text: "mine", native: { anthropic: { signature: "sig" } } };
  const redacted = { type: "reasoning", text: "", native: { anthropic: { redactedData: "opaque" } } };
  const ended = { type: "reasoning", text: "cut short", native: { anthropic: { signature: "" } } };
  const messages = fake<Message[]>([
    { role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [signed, redacted, ended, { type: "text", text: "ok" }] },
  ]);
  const expected = [
    { role: "user", content: [{ type: "text", text: "hi" }] },
    { id: "msg_a", role: "assistant", content: [signed, redacted, { type: "text", text: "ok" }] },
  ];
  assert.deepEqual(JSON.parse(JSON.stringify(withoutUnsignedReasoning(messages, "anthropic"))), expected);
  assert.deepEqual(JSON.parse(JSON.stringify(withoutUnsignedReasoning(messages, "claude"))), expected);
});

// The same cases as the module's `a_reply_with_its_own_number_keeps_the_models_white_space`.
test("a reply with its own number keeps the model's white space", async () => {
  const library = await load();
  const clean = (text: string) => (library.call("clean_reply", { text }) as { ok: { text: string } }).ok.text;
  for (const [written, before, now] of [
    ["\u00a75\u00a7", "\u00a75\u00a7 ", "\u00a75\u00a7"],
    ["\u00a75\u00a7 ", "\u00a75\u00a7 ", "\u00a75\u00a7 "],
    ["\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides"],
    ["\u00a75\u00a7 Tides\n", "\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides\n"],
    ["\u00a75\u00a7\n\nTides", "\u00a75\u00a7 Tides", "\u00a75\u00a7\n\nTides"],
    ["\u00a75\u00a7 Tides \u00a73\u00a7", "\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides"],
    ["\u00a75\u00a7 \u00a75\u00a7 Tides", "\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides"],
    ["\u00a76\u00a7 Tides\n", "\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides"],
    ["\u00a755\u00a7 Tides", "\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides"],
    ["Tides\n", "\u00a75\u00a7 Tides", "\u00a75\u00a7 Tides"],
    ["", "\u00a75\u00a7 ", "\u00a75\u00a7 "],
  ] as const) {
    for (const signsAbove of [undefined, 4]) {
      assert.equal(numberedReply(5, written, clean, RENDER_EPOCH_OWN_BYTES - 1, signsAbove), before, JSON.stringify(written));
      assert.equal(numberedReply(5, written, clean, RENDER_EPOCH_OWN_BYTES, signsAbove), now, JSON.stringify(written));
    }
  }
});

// The same case as the module's `a_reply_keeps_its_section_signs_from_one_number_on`.
test("a reply keeps its own section signs from one number on", async () => {
  const clean = await libraryClean();
  const shown = (tag: number, signsAbove?: number) =>
    numberedReply(tag, "\u00a74\u00a7 See \u00a7 433 BGB.", clean, RENDER_EPOCH_OWN_BYTES, signsAbove);
  assert.equal(shown(5), "\u00a75\u00a7 See  433 BGB.");
  assert.equal(shown(5, 5), "\u00a75\u00a7 See  433 BGB.");
  assert.equal(shown(6, 5), "\u00a76\u00a7 See \u00a7 433 BGB.");
});

test("a rendered reply of only its own number goes out as the model wrote it", () => {
  const reply = fake<Message>({ role: "assistant", content: [{ type: "text", text: "\u00a75\u00a7" }] });
  const texts = [RENDER_EPOCH_HOST_NOTES, RENDER_EPOCH_OWN_BYTES].map((epoch) =>
    partOf(renderNumbered(reply, [5], (text) => text.replace("\u00a75\u00a7", "").trim(), epoch), 0).text);
  assert.deepEqual(texts, ["\u00a75\u00a7 ", "\u00a75\u00a7"]);
});
