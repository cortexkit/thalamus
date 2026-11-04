import assert from "node:assert/strict";
import test from "node:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SUPPORTED_VERSIONS } from "../head/bootstrap.mjs";
import { activeRows, createStep, loadPiHelpers, servedEntry } from "../head/step.mjs";
import { createMarker, MARKER_DETAIL } from "../head/marker.mjs";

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

test("a session the module says needn't ask stops asking after the first answer", async () => {
  const module = connection({ answer: { per_request: false, rides: [] } });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  assert.equal(await step.render({}, manager([message("a", null, "user", "hi")])), undefined);
  assert.equal(step.render({}, manager([])), undefined, "later requests don't wait on the module");
  assert.equal(module.calls.length, 1);
});

test("a send delivered with a tool result follows that result, on Pi's own messages too", async () => {
  const pi = [
    { role: "user", content: "go" },
    { role: "assistant", content: [{ type: "toolCall", id: "toolu_1", name: "read", arguments: {} }] },
    { role: "toolResult", toolCallId: "toolu_1", content: [{ type: "text", text: "file text" }] },
  ];
  const before = structuredClone(pi);
  const rides = [{ call_key: "toolu_1", text: "\n\nreminder one" }, { call_key: "toolu_1", text: "\n\nreminder two" }];
  const module = connection({ answer: { per_request: true, rides } });
  const step = createStep({ queue, connection: module, helpers: { toMessages }, clean });
  const messages = await step.render({ messages: pi }, manager([message("a", null, "user", "go")]));
  assert.deepEqual(messages[2].content, [{ type: "text", text: "file text\n\nreminder one\n\nreminder two" }]);
  assert.deepEqual(messages.slice(0, 2), pi.slice(0, 2));
  assert.deepEqual(pi, before, "Pi's own messages are not changed");
  await step.render({ messages: pi }, manager([]));
  assert.equal(module.calls.length, 2, "a session carrying rides keeps asking");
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
