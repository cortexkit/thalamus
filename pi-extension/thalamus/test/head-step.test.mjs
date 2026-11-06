import assert from "node:assert/strict";
import test from "node:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SUPPORTED_VERSIONS } from "../head/bootstrap.mjs";
import { activeRows, createStep, loadPiHelpers, servedEntry } from "../head/step.mjs";
import { createMarker, MARKER_DETAIL } from "../head/marker.mjs";
import { renderWithPlan } from "../head/plan.mjs";

// A session manager over a list of entries, each naming its parent.
function manager(entries, leaf = entries.at(-1)?.id ?? null) {
  const byId = new Map(entries.map((entry) => [entry.id, entry]));
  return { getLeafId: () => leaf, getEntry: (id) => byId.get(id) };
}
const message = (id, parentId, role, text) => ({ type: "message", id, parentId, message: { role, content: [{ type: "text", text }] } });
const toMessages = (entry) => (entry.type === "message" ? [entry.message] : []);
const clean = async () => (text) => text.replace(/^\s*\d+\s*/, "");

test("the active path's entries reach the plan in order, under their last edit, without control entries", () => {
  const entries = [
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
  assert.equal(rows[0].entry.message.content, "edited", "the path's last edit wins");
  assert.deepEqual(rows[1].entry, entries[1], "an unedited entry is served as stored");
});

test("a removed entry keeps no content, as the module serves it", () => {
  const entry = message("a", null, "assistant", "gone");
  assert.deepEqual(servedEntry(entry, { replacement: null }).message.content, []);
  assert.deepEqual(servedEntry(entry, { replacement: { content: "kept" } }).message.content, [{ type: "text", text: "kept" }]);
  assert.deepEqual(entry.message.content, [{ type: "text", text: "gone" }], "the stored entry is untouched");
});

function connection({ answer, refusals = [] } = {}) {
  const calls = [];
  return {
    calls, refusals,
    step: async (payload) => { calls.push(payload); return typeof answer === "function" ? answer() : answer; },
    stepRefused: async (payload) => { refusals.push(payload); return {}; },
  };
}
const queue = { idle: async () => {} };

test("a request renders from the module's plan, after the queue drains", async () => {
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
  let drained = false;
  const module = connection({ answer: { plan, view_version: 1 } });
  const step = createStep({ queue: { idle: async () => { drained = true; } }, connection: module, helpers: { toMessages }, clean, now: () => 1234 });
  const messages = await step.render({}, manager(entries));
  assert.ok(drained, "the module holds the session's entries before it answers");
  assert.deepEqual(module.calls, [{ at_ms: 1234 }]);
  assert.ok(Array.isArray(messages) && messages.length === 3);
  assert.notEqual(JSON.stringify(messages).indexOf("summary of a"), -1);
  assert.equal(JSON.stringify(messages).indexOf("first"), -1, "the summarised message is left out");
});

// A session manager over `entries` that records the id of every entry it is asked for.
function counting(entries) {
  const looked = [];
  const inner = manager(entries);
  return { looked, getLeafId: inner.getLeafId, getEntry: (id) => { looked.push(id); return inner.getEntry(id); } };
}
const call = (id, parentId, callId) => ({ type: "message", id, parentId,
  message: { role: "assistant", content: [{ type: "text", text: `calling ${callId}` }, { type: "toolCall", id: callId, name: "read", arguments: {} }] } });
const result = (id, parentId, callId, text) => ({ type: "message", id, parentId,
  message: { role: "toolResult", toolCallId: callId, content: [{ type: "text", text }] } });
const edit = (id, parentId, targetId, content) => ({ type: "context_edit", id, parentId, targetId, replacement: { content } });

test("a planned request reads only the plan's window and the entries after it, and renders as the whole path does", async () => {
  const entries = [];
  const add = (make) => entries.push(make(entries.at(-1)?.id ?? null));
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
  const keep = (mid) => ({ item: "keep", mid, parts: [] });
  const plan = {
    items: [{ item: "insert", id: "summary", role: "user", texts: ["summary of the old history"] }, keep("w0"), keep("w1"), keep("w5")],
    drop: {},
    through: "w5",
    last_tag: 7,
  };
  const module = connection({ answer: { plan, view_version: 1 } });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  const journal = counting(entries);
  const messages = await step.render({}, journal);

  const allowed = new Set([...window, ...newer]);
  assert.deepEqual(journal.looked.filter((id) => !allowed.has(id)), [], "no entry outside the plan's window or after it is read");
  assert.ok(journal.looked.length <= allowed.size, `${journal.looked.length} lookups for ${allowed.size} entries`);
  const whole = renderWithPlan(activeRows(manager(entries)), plan, { clean: await clean(), toMessages }).messages;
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
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  await assert.rejects(step.render({}, manager(entries)), { code: "plan_stale" });
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["plan_stale"]);
});

test("a session the module says needn't ask stops asking after the first answer", async () => {
  const module = connection({ answer: { per_request: false } });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  assert.equal(await step.render({}, manager([message("a", null, "user", "hi")])), undefined);
  assert.equal(step.render({}, manager([])), undefined, "later requests don't wait on the module");
  assert.equal(module.calls.length, 1);
});

test("a request names its model, and each answer's turn notes are handed on", async () => {
  const notes = [{ after_tool_use_id: "toolu_1", text: "Reduce your context." }];
  let answer = { per_request: true, turn_notes: notes };
  const module = connection({ answer: () => answer });
  const handed = [];
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean, now: () => 5,
    onTurnNotes: (listed) => handed.push(listed) });
  const pi = [{ role: "user", content: "go" }];
  assert.equal(await step.render({ messages: pi }, manager([]), {}, "claude-opus-5-5"), undefined,
    "a note never changes Pi's messages");
  assert.deepEqual(module.calls, [{ at_ms: 5, model: "claude-opus-5-5" }]);
  answer = { per_request: true, refused: "compaction_unavailable" };
  await assert.rejects(step.render({ messages: pi }, manager([])));
  answer = { per_request: true };
  await step.render({ messages: pi }, manager([]));
  assert.deepEqual(module.calls[2], { at_ms: 5 }, "a request whose model Pi doesn't name sends none");
  assert.deepEqual(handed, [notes, undefined], "a refused request hands nothing on");
});

// A ride as a plan lists it on its tool part: its place in the part's `delivered` list and
// that list's item. A ride the module landed since it records ride forms names its send.
const ride = (index, text, send_id = `send-${index}`) => ({
  index, sender: "notifier", text, text_bytes: text.length,
  ...(send_id === null ? {} : { send_id, forms: ["tool_result"] }),
});
// Plan items holding one entry `mid` whose tool call `callId` carries `rides`.
const carrying = (mid, callId, rides, extra = {}) => [{ item: "entry", ordinal: 2, mid, parts: [{ id: callId, prefix: false, ...extra, rides }] }];

test("a send delivered with a tool result follows that result, on Pi's own messages too", async () => {
  const pi = [
    { role: "user", content: "go" },
    { role: "assistant", content: [{ type: "toolCall", id: "toolu_1", name: "read", arguments: {} }] },
    { role: "toolResult", toolCallId: "toolu_1", content: [{ type: "text", text: "file text" }] },
  ];
  const before = structuredClone(pi);
  const ride_plan = { items: carrying("b", "toolu_1", [ride(0, "reminder one"), ride(1, "reminder two")]) };
  const module = connection({ answer: { per_request: true, ride_plan } });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  const messages = await step.render({ messages: pi }, manager([message("a", null, "user", "go")]));
  assert.deepEqual(messages[2].content, [{ type: "text", text: "file text\n\nreminder one\n\nreminder two" }]);
  assert.deepEqual(messages.slice(0, 2), pi.slice(0, 2));
  assert.deepEqual(pi, before, "Pi's own messages are not changed");
  await step.render({ messages: pi }, manager([]));
  assert.equal(module.calls.length, 2, "a session carrying rides keeps asking");
});

test("a planned request carries exactly the rides its plan lists", async () => {
  const entries = [
    message("u", null, "user", "go"),
    call("a", "u", "toolu_1"),
    result("r", "a", "toolu_1", "file text"),
  ];
  const plan = (rides) => ({
    items: [{ item: "entry", ordinal: 1, mid: "u", parts: [{ id: "0", prefix: false }] },
      { item: "entry", ordinal: 2, mid: "a", parts: [{ id: "0", prefix: false }, { id: "toolu_1", prefix: false, ...(rides ? { rides } : {}) }] }],
    drop: {}, through: "r", last_tag: 0,
  });
  const render = async (answer) => {
    const step = createStep({ queue, connection: connection({ answer }), helpers: { toMessages }, clean });
    const messages = await step.render({}, manager(entries));
    return messages.find((m) => m.role === "toolResult").content;
  };
  assert.deepEqual(await render({ plan: plan([ride(0, "reminder")]) }), [{ type: "text", text: "file text\n\nreminder" }]);
  // A view that drops the ride, or replaces the result without naming it, leaves the
  // plan's part without rides: the result goes out alone.
  assert.deepEqual(await render({ plan: plan(undefined) }), [{ type: "text", text: "file text" }]);
});

test("a ride landed before the module recorded ride forms keeps Pi's old place, a newer one takes the helper's", async () => {
  const pi = [
    { role: "assistant", content: [{ type: "toolCall", id: "toolu_1", name: "read", arguments: {} }] },
    { role: "toolResult", toolCallId: "toolu_1", content: [{ type: "text", text: "Read image file" }, { type: "image", data: "AAAA", mimeType: "image/png" }] },
  ];
  const render = async (rides) => {
    const step = createStep({ queue, connection: connection({ answer: { per_request: true, ride_plan: { items: carrying("a", "toolu_1", rides) } } }), helpers: { toMessages }, clean });
    return (await step.render({ messages: pi }, manager([])))[1].content;
  };
  const image = pi[1].content[1];
  // Today's bytes: after the last text block, before the image.
  assert.deepEqual(await render([ride(0, "reminder", null)]), [{ type: "text", text: "Read image file\n\nreminder" }, image]);
  // The shared helper's: a text block of its own after the image.
  assert.deepEqual(await render([ride(0, "reminder")]), [{ type: "text", text: "Read image file" }, image, { type: "text", text: "\n\nreminder" }]);
});

test("a module refusal refuses the request, and isn't reported back", async () => {
  const module = connection({ answer: { refused: "compaction_unavailable" } });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  await assert.rejects(step.render({}, manager([message("a", null, "user", "hi")])), { code: "compaction_unavailable" });
  assert.deepEqual(module.refusals, []);
});

test("a plan the extension can't render refuses the request and ends its run with the reason", async () => {
  const plan = { items: [{ item: "keep", mid: "missing", parts: [] }], through: null };
  const module = connection({ answer: { plan } });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  await assert.rejects(step.render({}, manager([message("a", null, "user", "hi")])));
  assert.equal(module.refusals.length, 1);
  assert.match(module.refusals[0].reason, /^[a-z][a-z0-9_]*$/);
});

test("a module that doesn't answer in time refuses the request", async () => {
  const module = connection({ answer: () => new Promise(() => {}) });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean, deadlineMs: 20 });
  await assert.rejects(step.render({}, manager([message("a", null, "user", "hi")])), { code: "deadline" });
  assert.deepEqual(module.refusals.map((refusal) => refusal.reason), ["deadline"]);
});

test("a marker the module asked for is added at the turn boundary, keeping the entries after its cut", async () => {
  const entries = [message("a", null, "user", "one"), message("b", "a", "assistant", "two"),
    { type: "model_change", id: "m", parentId: "b" }, message("c", "m", "user", "three")];
  const marker = { id: "mk1", summary: "Earlier messages are summarised.", checkpoint: { checkpoint: 2, through: "b" } };
  const marking = createMarker({ queue, connection: { marker: async () => marker } });
  marking.install({ marker: "mk1" });
  const other = { type: "custom", customType: "other-extension" };
  const appended = await marking.boundary({ entries: [other] }, manager(entries));
  assert.deepEqual(appended.entries[0], other, "other extensions' entries stay first");
  assert.deepEqual(appended.entries[1], {
    type: "compaction", summary: marker.summary, firstKeptEntryId: "c", tokensBefore: 0,
    details: { cortexkit_checkpoint: marker.checkpoint, [MARKER_DETAIL]: "mk1" },
  });
  assert.equal(await marking.boundary({}, manager(entries)), undefined, "it is added once");
});

test("no marker is added when the module no longer waits for one, or none was asked for", async () => {
  const entries = [message("a", null, "user", "one")];
  const idle = createMarker({ queue, connection: { marker: async () => assert.fail("not asked") } });
  assert.equal(await idle.boundary({}, manager(entries)), undefined);
  const withdrawn = createMarker({ queue, connection: { marker: async () => ({}) } });
  withdrawn.install({ marker: "mk1" });
  assert.equal(await withdrawn.boundary({}, manager(entries)), undefined);
  const written = createMarker({ queue, connection: { marker: async () => assert.fail("already written") } });
  written.install({ marker: "mk1" });
  const withMarker = [...entries, { type: "compaction", id: "k", parentId: "a", details: { [MARKER_DETAIL]: "mk1" } }];
  assert.equal(await written.boundary({}, manager(withMarker)), undefined);
});

// A fake Pi package at `version`, as `readPiPackage` finds one: `dist/cli.js` beside
// `dist/index.js`, which exports what `loadPiHelpers` takes from Pi.
async function fakePiPackage(t, version) {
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
  for (const version of SUPPORTED_VERSIONS) {
    const helpers = await loadPiHelpers({ entry: await fakePiPackage(t, version) });
    assert.equal(typeof helpers.toMessages, "function", version);
  }
  await assert.rejects(loadPiHelpers({ entry: await fakePiPackage(t, "1.5.1") }));
});
