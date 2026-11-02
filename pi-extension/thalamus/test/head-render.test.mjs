import assert from "node:assert/strict";
import test from "node:test";
import { cp, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { buildSessionProjection, convertToLlm, sessionEntryToContextMessages } from "@earendil-works/pi-coding-agent";
import { createRenderer, loadPiRenderer } from "../head/render.mjs";
import { createWindow, registerWindow } from "../head/window.mjs";
import { createPersistence } from "../shim/persist.mjs";
import { FakeSessionManager, fakePi, message } from "./fake-pi.mjs";

const packageRoot = new URL("../node_modules/@earendil-works/pi-coding-agent/", import.meta.url);
const hostCli = fileURLToPath(new URL("dist/cli.js", packageRoot));
const native = (id, role = "user", content = id, parent = null) => message(id, parent, role, content);
const initial = (extra = {}) => ({ lineage: "line", first_ordinal: 0, render_tags: true,
  view: { view_version: 0, edits: [] }, ...extra });
const replacement = (from, to, messages) => ({ view: { view_version: 1,
  edits: [{ op: "replace", from, to, messages }] } });
const renderer = (options = {}) => createRenderer({ entryToMessages: sessionEntryToContextMessages,
  project: buildSessionProjection, convertToLlm, ...options });

function rig(t, seed = [native("m0")], options = {}) {
  const manager = new FakeSessionManager(seed);
  const assigned = new Map();
  const batches = [];
  const saved = [];
  const state = options.initial ?? initial();
  for (const range of state.ordinals ?? []) range.mids.forEach((mid, i) => assigned.set(mid, range.from + i));
  const window = createWindow({ renderer: renderer(), initial: state, persist: (value) => saved.push(value),
    client: { async batch(batch) {
      batches.push(batch);
      return { accepted: true, assigned: batch.messages.map(({ mid }) => {
        if (!assigned.has(mid)) assigned.set(mid, (Math.max(-1, ...assigned.values()) + 1));
        return { mid, ordinal: assigned.get(mid) };
      }) };
    }, async probe() { return { accepted: true }; } }, ...options });
  t.after(() => window.queue.close());
  return { manager, window, assigned, batches, saved,
    step() { return window.context({ messages: [] }, manager); } };
}

// Outside the extension folder: one test copies the whole extension into its scratch
// folder, and a folder under the extension would be a copy into itself.
async function scratch(t) {
  const root = join(tmpdir(), "thalamus-pi-tests");
  await mkdir(root, { recursive: true });
  const dir = await mkdtemp(`${root}/h8b-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

// Independent full rebuild oracle: number the projected source first, then splice
// final provider-authored bodies. It deliberately does not use either renderer.
function fromScratch(manager, state, assigned) {
  const rows = buildSessionProjection(manager.entries, manager.leafId, manager.byId).entries
    .filter(({ sourceEntry }) => ["message", "custom_message", "branch_summary"].includes(sourceEntry.type));
  let number = state.checkpoint ?? 0;
  const tagged = rows.map(({ sourceEntry, messages }) => ({ mid: sourceEntry.id,
    messages: messages.flatMap((msg) => ["bashExecution", "branchSummary"].includes(msg.role) ? convertToLlm([msg]) : [msg]).map((msg) => {
      if (msg.role === "system") return msg;
      const field = msg.role === "branchSummary" ? "summary" : "content";
      const string = typeof msg[field] === "string";
      const content = string ? [{ type: "text", text: msg[field] }] : msg[field];
      let toolTagged = false;
      const parts = content.map((part) => {
        if (part.type !== "text" || part.text.length === 0 || (msg.role === "toolResult" && toolTagged)) return part;
        toolTagged = true;
        number++;
        return { ...part, text: state.render_tags ? `§${number}§ ${part.text}` : part.text };
      });
      return { ...msg, [field]: string ? parts[0].text : parts };
    }) }));
  const output = [];
  let cursor = 0;
  const boundary = (ordinal) => {
    const found = tagged.findIndex((row) => (assigned.get(row.mid) ?? Infinity) >= ordinal);
    return found < 0 ? tagged.length : found;
  };
  for (const edit of [...state.view.edits].sort((a, b) => a.from - b.from)) {
    const from = boundary(edit.from), to = boundary(edit.to);
    for (; cursor < from; cursor++) output.push(...tagged[cursor].messages);
    if (edit.op === "replace") output.push(...edit.messages.flatMap(sessionEntryToContextMessages));
    cursor = to;
  }
  for (; cursor < tagged.length; cursor++) output.push(...tagged[cursor].messages);
  return output;
}

function randomEntry(index, parent, kind) {
  const id = `m${index}`;
  if (kind === 0) return native(id, "user", `user-${index}`, parent);
  if (kind === 1) return native(id, "assistant", [
    { type: "thinking", thinking: "opaque", thinkingSignature: "signed" },
    { type: "text", text: `assistant-${index}` },
    { type: "toolCall", id: `call-${index}`, name: "echo", arguments: { index } },
  ], parent);
  if (kind === 2) return native(id, "toolResult", [
    { type: "text", text: "" }, { type: "text", text: `tool-${index}` },
    { type: "text", text: `second-${index}` }, { type: "image", mimeType: "image/png", data: "AA==" },
  ], parent);
  if (kind === 3) return { type: "custom_message", id, parentId: parent,
    timestamp: "2026-10-30T00:00:00.000Z", customType: "fixture", content: `custom-${index}`, display: false };
  return native(id, "user", [{ type: "image", mimeType: "image/png", data: "AA==" },
    { type: "text", text: `array-${index}` }], parent);
}

test("1000_random_delta_steps_equal_from_scratch_render", async (t) => {
  const r = rig(t);
  let state = initial();
  let seed = 0x12345678;
  const random = () => { seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0; return seed; };
  let count = 1;
  for (let step = 0; step < 1000; step++) {
    for (let delta = random() % 5; delta > 0; delta--) {
      r.manager.append(randomEntry(count++, r.manager.leafId, random() % 5));
    }
    if (step > 0 && step % 71 === 0) {
      const end = Math.min(count - 1, 1 + random() % count);
      state = { ...state, view: { view_version: step, edits: [
        { op: "replace", from: 0, to: end, messages: [native("head", "user", `view-${step} §900§`)] },
        { op: "drop", from: end, to: Math.min(end + 1, count - 1) },
      ] } };
      r.window.install(state);
    }
    const result = r.step();
    assert.equal(JSON.stringify(result.messages), JSON.stringify(fromScratch(r.manager, state, r.assigned)), `step ${step}`);
    await r.window.queue.idle();
  }
});

test("a_new_view_swaps_at_the_next_step_only", async (t) => {
  const r = rig(t);
  const before = r.step();
  await r.window.queue.idle();
  r.window.install(replacement(0, 1, [native("head", "user", "new view")]));
  assert.equal(before.messages[0].content, "§1§ m0");
  const after = r.step();
  assert.deepEqual(after.messages, [sessionEntryToContextMessages(native("head", "user", "new view"))[0]]);
  assert.equal(before.messages[0].content, "§1§ m0", "install must not mutate a handed-out step");
});

test("prefix_rendered_once_per_view", async (t) => {
  let renders = 0;
  const r = rig(t, [native("m0")], { renderer: renderer({ cost: { prefixRenders: { increment() { renders++; } } } }) });
  r.step();
  await r.window.queue.idle();
  for (let i = 1; i <= 20; i++) {
    r.manager.append(native(`m${i}`, "user", `text-${i}`, r.manager.leafId));
    r.window.turnEnd({}, r.manager);
    r.step();
    await r.window.queue.idle();
  }
  assert.equal(renders, 1, "ordinary deltas must reuse the rendered prefix");
  r.window.install(replacement(0, 1, [native("head")]));
  r.step();
  r.window.install(replacement(0, 1, [native("head")]));
  r.step();
  assert.equal(renders, 2, "one rebuild for the pushed view, not one per step");
});

test("native_message_and_custom_replacements_use_Pis_conversion_and_replace_summary_once", async (t) => {
  const kept = native("kept", "user", "retained");
  const cut = { type: "compaction", id: "cut", parentId: "kept", timestamp: kept.timestamp,
    summary: "Pi native summary", firstKeptEntryId: "kept", tokensBefore: 123 };
  const head = native("view-head", "user", "runner head §77§");
  const custom = { type: "custom_message", id: "custom-head", parentId: null,
    timestamp: kept.timestamp, customType: "cortexkit:head", content: [{ type: "text", text: "custom head" }],
    display: false, details: { retained: true } };
  const r = rig(t, [kept, cut], { initial: initial({ first_ordinal: 7, checkpoint: 9,
    ordinals: [{ from: 7, mids: ["kept"] }], cut: { first_mid: "kept" },
    ...replacement(7, 7, [head, custom]) }), isOwnCompaction: () => true });
  const expectedHead = [head, custom].flatMap(sessionEntryToContextMessages);
  for (let step = 0; step < 2; step++) {
    const result = r.step();
    assert.deepEqual(result.messages.slice(0, 2), expectedHead);
    assert.equal(result.messages.length, 3);
    assert.equal(result.messages[2].content, "§10§ retained");
    assert.equal(result.messages.filter((m) => m.role === "compactionSummary").length, 0);
    await r.window.queue.idle();
  }
  assert.equal(cut.summary, "Pi native summary", "Pi's stored marker is never edited");
});

test("restart_renders_persisted_view_before_open_answers", async (t) => {
  const directory = await scratch(t);
  const persistence = createPersistence(directory, "pi-session");
  const original = rig(t, [native("m0")], { persist: persistence.save });
  original.step();
  await original.window.queue.idle();
  original.window.install(replacement(0, 1, [native("persisted-head", "user", "saved view")]));
  await persistence.flush();
  const restored = await persistence.load();
  assert.deepEqual(restored.ordinals, [{ from: 0, mids: ["m0"] }]);
  let answerOpen;
  let openAnswered = false;
  const opening = new Promise((resolve) => { answerOpen = () => { openAnswered = true; resolve(initial()); }; });
  const restarted = rig(t, [native("m0")], { initial: restored });
  try {
    const result = restarted.step();
    assert.equal(openAnswered, false);
    assert.deepEqual(result.messages, sessionEntryToContextMessages(native("persisted-head", "user", "saved view")));
  } finally { answerOpen(); await opening; }
});

test("post_edit_content_indices_and_omissions_drive_numbering_without_mutating_journal", async (t) => {
  const assistant = native("m0", "assistant", [{ type: "text", text: "original" }]);
  const omitted = native("m1", "user", "omit me", "m0");
  const r = rig(t, [assistant, omitted]);
  r.step();
  await r.window.queue.idle();
  r.manager.append({ type: "context_edit", id: "edit-0", parentId: "m1", timestamp: assistant.timestamp,
    targetId: "m0", replacement: { content: [{ type: "thinking", thinking: "signed", thinkingSignature: "sig" },
      { type: "text", text: "edited" }, { type: "text", text: "second" }] } });
  r.manager.append({ type: "context_edit", id: "edit-1", parentId: "edit-0", timestamp: assistant.timestamp,
    targetId: "m1", replacement: null });
  const result = r.step();
  assert.equal(result.reason, "context_edit");
  assert.equal(result.messages.length, 1);
  assert.deepEqual(result.messages[0].content, [
    { type: "thinking", thinking: "signed", thinkingSignature: "sig" },
    { type: "text", text: "§1§ edited" }, { type: "text", text: "§2§ second" },
  ]);
  await r.window.queue.idle();
  assert.equal(r.step().reason, null, "an already observed edit must not resync again");
  r.manager.append(native("fresh", "user", [{ type: "image", data: "AA==", mimeType: "image/png" },
    { type: "text", text: "" }, { type: "text", text: "after edit" }], "edit-1"));
  const next = r.step();
  await r.window.queue.idle();
  assert.equal(next.messages.at(-1).content[2].text, "§3§ after edit");
  assert.deepEqual(r.batches.flatMap((batch) => batch.messages).find((item) => item.mid === "fresh").tags,
    [{ part_id: "2", n: 3 }]);
  assert.equal(assistant.message.content[0].text, "original");
  assert.equal(omitted.message.content, "omit me");
});

// A kept message's part edits change one block each, keyed by the served content
// index, after numbering: the other blocks keep their numbers, a replaced block is the
// provider's and shows no tag, and the journal itself is never touched.
test("keep_part_edits_drop_and_replace_single_blocks_without_renumbering", async (t) => {
  const call = { type: "toolCall", id: "c1", name: "read", arguments: { path: "a" } };
  const assistant = native("m0", "assistant", [
    { type: "thinking", thinking: "opaque", thinkingSignature: "signed" },
    { type: "text", text: "looking" }, call]);
  const result = native("m1", "toolResult", [{ type: "text", text: "long output" }], "m0");
  const user = native("m2", "user", "next", "m1");
  const r = rig(t, [assistant, result, user]);
  r.step();
  await r.window.queue.idle();
  const slim = { ...call, arguments: {} };
  r.window.install({ ...initial(), view: { view_version: 1, edits: [
    { op: "remove_part", mid: "m0", part: 0 },
    { op: "replace_part", mid: "m0", part: 2, value: slim },
    { op: "replace_text", mid: "m1", part: 0, text: "§2§ [dropped]" },
  ] } });
  const rendered = r.step();
  assert.deepEqual(rendered.messages[0].content, [{ type: "text", text: "§1§ looking" }, slim]);
  assert.deepEqual(rendered.messages[1].content, [{ type: "text", text: "§2§ [dropped]" }]);
  assert.equal(rendered.messages[2].content, "§3§ next");
  assert.deepEqual(assistant.message.content[2], call, "the journal entry was changed");
  // A replacement block must name its Pi block type.
  assert.throws(() => renderer().install({ ...initial(), view: { view_version: 1,
    edits: [{ op: "replace_part", mid: "m0", part: 0, value: {} }] } }), /invalid_view/);
});

test("tool_results_count_once_and_media_only_outputs_get_a_label", async (t) => {
  const image = { type: "image", data: "AA==", mimeType: "image/png" };
  const r = rig(t, [native("tool0", "toolResult", [image]),
    native("tool1", "toolResult", [{ type: "text", text: "" }, { type: "text", text: "first" },
      { type: "text", text: "second" }, image], "tool0"),
    native("user", "user", [image, { type: "text", text: "after" }], "tool1")]);
  const result = r.step();
  assert.deepEqual(result.messages[0].content, [{ type: "text", text: "§1§ [image]" }, image]);
  assert.equal(result.messages[1].content[1].text, "§2§ first");
  assert.equal(result.messages[1].content[2].text, "second");
  assert.equal(result.messages[2].content[1].text, "§3§ after");
});

test("branch_and_bash_context_use_the_published_projection", async (t) => {
  const branch = { type: "branch_summary", id: "branch", parentId: null,
    timestamp: "2026-10-30T00:00:00.000Z", summary: "branch text", fromId: "old" };
  const bash = native("bash", "bashExecution", undefined, "branch");
  Object.assign(bash.message, { command: "echo hi", output: "hi", exitCode: 0, cancelled: false,
    truncated: false, timestamp: 123 });
  const hidden = structuredClone(bash);
  hidden.id = "hidden"; hidden.parentId = "bash"; hidden.message.excludeFromContext = true;
  const r = rig(t, [branch, bash, hidden]);
  const result = r.step();
  assert.equal(result.messages.length, 2);
  const projectedBranch = convertToLlm(sessionEntryToContextMessages(branch))[0];
  assert.deepEqual(result.messages[0], { ...projectedBranch,
    content: [{ ...projectedBranch.content[0], text: `§1§ ${projectedBranch.content[0].text}` }] });
  const projectedBash = convertToLlm(sessionEntryToContextMessages(bash))[0];
  assert.deepEqual(result.messages[1], { ...projectedBash,
    content: [{ ...projectedBash.content[0], text: `§2§ ${projectedBash.content[0].text}` }] });
});

test("pi_save_seam_cleans_only_tagged_writer", async (t) => {
  const r = rig(t);
  const pi = fakePi();
  registerWindow(pi, { head: { session: () => ({ connection: "attached", initial: initial() }) }, create: () => r.window });
  const ctx = { sessionManager: r.manager };
  await pi.emit("agent_start", {}, ctx);
  const [context] = await pi.emit("context", { messages: [] }, ctx);
  assert.equal(context.messages[0].content, "§1§ m0", "registrar returns the rendered context");
  const tagged = { role: "assistant", content: [{ type: "text", text: "§1§ answer §2§" },
    { type: "thinking", thinking: "§1§ signed", thinkingSignature: "sig" },
    { type: "toolCall", name: "echo", id: "call", arguments: { literal: "§1§" } }] };
  await pi.emit("message_start", { message: tagged }, ctx);
  r.window.install({ render_tags: false });
  await pi.emit("context", { messages: [] }, ctx);
  const [saved] = await pi.emit("message_end", { message: tagged }, ctx);
  assert.equal(saved.message.content[0].text, "answer");
  assert.deepEqual(saved.message.content.slice(1), tagged.content.slice(1));
  assert.equal(tagged.content[0].text, "§1§ answer §2§", "replacement must not mutate the event");

  await pi.emit("agent_start", {}, ctx);
  await pi.emit("context", { messages: [] }, ctx);
  const untagged = { role: "assistant", content: [{ type: "text", text: "literal §123§" }] };
  await pi.emit("message_start", { message: untagged }, ctx);
  r.window.install({ render_tags: true });
  await pi.emit("agent_start", {}, ctx);
  await pi.emit("context", { messages: [] }, ctx);
  const [unchanged] = await pi.emit("message_end", { message: untagged }, ctx);
  assert.equal(unchanged, undefined, "a later tagged run must not clean an earlier untagged writer");
  const [user] = await pi.emit("message_end", { message: { role: "user", content: "§123§" } }, ctx);
  assert.equal(user, undefined);
});

test("pi_host_loader_ignores_stale_shadow_package", async (t) => {
  const directory = await scratch(t);
  const copy = `${directory}/extension`;
  await cp(fileURLToPath(new URL("../", import.meta.url)), copy, { recursive: true,
    filter: (path) => !path.split(/[\\/]/).some((part) => part === "node_modules" || part === "test") });
  const shadow = `${copy}/node_modules/@earendil-works/pi-coding-agent`;
  await mkdir(shadow, { recursive: true });
  await writeFile(`${shadow}/package.json`, JSON.stringify({ type: "module", exports: "./index.js" }));
  await writeFile(`${shadow}/index.js`, 'console.error("STALE_PI_SHADOWED_HOST"); throw new Error("STALE_PI_SHADOWED_HOST");');
  await writeFile(`${copy}/test-extension.mjs`, `
    import { loadPiRenderer } from './head/render.mjs';
    export default async function(pi) {
      const renderer = await loadPiRenderer({entry: ${JSON.stringify(hostCli)}});
      pi.registerFlag('actual-host', {type: 'boolean', default: typeof renderer.context === 'function'});
    }`);
  const { loadExtensions, createExtensionRuntime } = await import(new URL("dist/core/extensions/loader.js", packageRoot));
  const { createEventBus } = await import(new URL("dist/core/event-bus.js", packageRoot));
  const loaded = await loadExtensions([`${copy}/test-extension.mjs`], copy, createEventBus(), createExtensionRuntime());
  assert.deepEqual(loaded.errors, [], loaded.errors.map((error) => error.error).join("\n"));
  assert.equal(loaded.extensions[0].flags.get("actual-host").default, true);
});

test("pi_host_loader_refuses_unresolved_and_mismatched_versions_by_name", async (t) => {
  await assert.rejects(loadPiRenderer({ entry: "missing-pi-cli" }), { code: "pi_host_package_unresolved" });
  const directory = await scratch(t);
  await mkdir(`${directory}/dist`);
  await writeFile(`${directory}/package.json`, JSON.stringify({ name: "@earendil-works/pi-coding-agent", version: "1.4.0", type: "module" }));
  await writeFile(`${directory}/dist/cli.js`, "");
  await writeFile(`${directory}/dist/index.js`, 'export const VERSION = "1.3.0";');
  await assert.rejects(loadPiRenderer({ entry: `${directory}/dist/cli.js` }), { code: "pi_host_package_unresolved" });
});

// A view the module promised (`view_pending`) isn't applied until a step's batch stores
// the history it names: the step sends its batch, opens again, and renders that view.
test("a_promised_view_is_awaited_and_rendered_before_the_step_goes_out", async (t) => {
  let opens = 0;
  const r = rig(t, [native("m0", "user", "first prompt")], {
    initial: initial({ view_pending: true }),
    async open() {
      opens += 1;
      if (opens === 1) return { view_pending: true };
      return { view_pending: false, ...replacement(0, 0, [native("head", "user", "MEMORY_HEAD")]) };
    },
    sleep: async () => {},
  });
  const messages = await r.window.settleView(r.step());
  assert.equal(opens, 2, "the step didn't open again until the view applied");
  assert.equal(r.batches.length, 1, "the step's batch wasn't sent before opening");
  const text = JSON.stringify(messages);
  assert.ok(text.includes("MEMORY_HEAD"), `the promised view wasn't rendered: ${text}`);
  assert.ok(text.includes("§1§ first prompt"), `the prompt lost its tag: ${text}`);
});

test("a_view_still_pending_at_the_deadline_refuses_the_step", async (t) => {
  let clock = 0;
  const r = rig(t, [native("m0")], {
    initial: initial({ view_pending: true }),
    async open() { clock += 20_000; return { view_pending: true }; },
    now: () => clock,
    sleep: async () => {},
  });
  await assert.rejects(r.window.settleView(r.step()), /view_due_unapplied/);
});

test("a_step_the_window_cant_render_is_aborted_with_no_history", async () => {
  const pi = fakePi();
  const failed = [];
  registerWindow(pi, {
    head: { session: () => ({ connection: {} }) },
    create: () => ({
      context: () => ({ messages: [] }),
      viewPending: () => true,
      settleView: async () => { throw Object.assign(new Error("view_due_unapplied"), { code: "view_due_unapplied" }); },
      queue: { close() {} },
    }),
    onError: (error) => failed.push(error.message),
  });
  let aborted = 0;
  const notices = [];
  const ctx = { sessionManager: { getSessionId: () => "s" }, abort: () => { aborted += 1; },
    ui: { notify: (text, level) => notices.push([text, level]) } };
  const [result] = await pi.emit("context", { messages: [{ role: "user", content: "raw history" }] }, ctx);
  assert.equal(aborted, 1, "the step wasn't aborted");
  assert.deepEqual(result?.messages, [], "history could still reach the model");
  assert.deepEqual(failed, ["view_due_unapplied"]);
  assert.deepEqual(notices, [["Thalamus refused this model step (view_due_unapplied); nothing was sent to the model.", "error"]]);
});
