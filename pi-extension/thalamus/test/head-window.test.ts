import assert from "node:assert/strict";
import test from "node:test";
import type { TestContext } from "node:test";
import { createWindow, registerWindow } from "../head/window.ts";
import type { WindowOptions } from "../head/window.ts";
import type { HeadSession } from "../head/bootstrap.ts";
import type { HeadConnection } from "../head/connect.ts";
import { createStep } from "../head/step.ts";
import type { SessionEntry } from "../host.ts";
import type { QueueClient } from "../shim/queue.ts";
import type { StepRenderedBody } from "../wire.ts";
import { FakeSessionManager, fakePi, message } from "./fake-pi.ts";
import type { TestEntry } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// A window request as the fake client receives it: the messages it carries (read field
// by field), its resync and steps, and the encoded messages beside it.
type Item = { mid: string; parent_mid?: string | null; message?: unknown; edit?: unknown };
type SentBatch = { messages: Item[]; resync?: Observed; steps?: unknown[]; encoded: string[] };

function chain(size: number) {
  return Array.from({ length: size }, (_, index) => message(`m${index}`, index ? `m${index - 1}` : null));
}

function rig(t: TestContext, seed: (SessionEntry | TestEntry)[] = chain(3), options: Partial<WindowOptions> = {}) {
  const manager = new FakeSessionManager(seed);
  const batches: SentBatch[] = [];
  const saved: Observed[] = [];
  const assigned = new Map<string, number>();
  let serialized = 0;
  const window = createWindow({ initial: { lineage: "line", first_ordinal: 0 },
    persist: (value) => saved.push(value),
    queueOptions: { cost: { serialized: { increment() { serialized++; } } } },
    client: fake<QueueClient>({
      async batch(batch: Observed, encoded?: string[]) {
        batches.push({ ...batch, encoded });
        return { accepted: true, assigned: batch.messages.map(({ mid }: Item) => {
          if (!assigned.has(mid)) assigned.set(mid, assigned.size);
          return { mid, ordinal: assigned.get(mid) };
        }) };
      },
      async probe() { return { accepted: true }; },
    }), ...options });
  t.after(() => window.queue.close());
  return { manager, window, batches, saved, get serialized() { return serialized; },
    async start() {
      // A line that holds nothing takes the journal as appended entries, not a resync.
      assert.equal(window.context({}, manager).reason, null);
      await window.queue.idle();
      batches.length = 0;
      manager.resetCounters();
    } };
}

test("a_first_walk_appends_unless_the_runner_line_disagrees", async (t) => {
  // Nothing held: every counted entry goes out as ordinary appends, in order.
  const fresh = rig(t);
  assert.equal(fresh.window.context({}, fresh.manager).reason, null);
  await fresh.window.queue.idle();
  assert.equal(fresh.batches.some((batch) => batch.resync), false);
  assert.deepEqual(fresh.batches.flatMap((batch) => batch.messages.map(({ mid }) => mid)), ["m0", "m1", "m2"]);
  // The line holds m1, which is on the active path: only m2 goes out.
  const held = rig(t, chain(3), { initial: { lineage: "line", first_ordinal: 0, acked: { mid: "m1", ordinal: 1 },
    ordinals: [{ from: 0, mids: ["m0", "m1"] }] } });
  assert.equal(held.window.context({}, held.manager).reason, null);
  await held.window.queue.idle();
  assert.deepEqual(held.batches.flatMap((batch) => batch.messages.map(({ mid }) => mid)), ["m2"]);
  // The line holds an entry the journal no longer has on its path: it resyncs.
  const stray = rig(t, chain(3), { initial: { lineage: "line", first_ordinal: 0, acked: { mid: "gone", ordinal: 1 },
    ordinals: [{ from: 0, mids: ["m0", "gone"] }] } });
  assert.equal(stray.window.context({}, stray.manager).reason, "initial");
  await stray.window.queue.idle();
  assert.equal(stray.batches.filter((batch) => batch.resync).length, 1);
  // ... and so does one whose newest entry is still in Pi's session, on a branch Pi left.
  const left = rig(t, [...chain(3), message("x", "m0")], { initial: { lineage: "line", first_ordinal: 0,
    acked: { mid: "x", ordinal: 1 } } });
  left.manager.branch("m2");
  assert.equal(left.window.context({}, left.manager).reason, "initial");
  await left.window.queue.idle();
  const [resync] = left.batches.filter((batch) => batch.resync);
  assert.deepEqual(resync.messages.map(({ mid }) => mid), ["m0", "m1", "m2"]);
});

// A head the module already holds up to its newest entry resumes there: the first walk
// ends at that entry instead of the session's first, nothing before it is kept, and the
// entries Pi appends next go out after it.
test("a_head_the_module_holds_resumes_from_its_newest_entry_without_walking_its_history", async (t) => {
  const r = rig(t, chain(1000), { initial: { lineage: "line", first_ordinal: 1, acked: { mid: "m999", ordinal: 1000 } } });
  assert.equal(r.window.context({}, r.manager).reason, null);
  await r.window.queue.idle();
  assert.ok(r.manager.calls.getEntry <= 3, `the first walk looked up ${r.manager.calls.getEntry} entries`);
  assert.deepEqual(r.batches.flatMap((batch) => batch.messages), []);
  r.manager.append(message("m1000", "m999"));
  assert.equal(r.window.context({}, r.manager).reason, null);
  await r.window.queue.idle();
  assert.deepEqual(r.batches.flatMap((batch) => batch.messages.map(({ mid, parent_mid }) => [mid, parent_mid])),
    [["m1000", "m999"]]);
});

// An edit Pi appended after the newest entry the module holds may edit an older one,
// which the module holds unedited: the first walk rewrites the line with the edit.
test("an_edit_after_the_newest_entry_the_module_holds_rewrites_the_line_on_resume", async (t) => {
  const seed = [...chain(3), { type: "context_edit", id: "edit", parentId: "m2", targetId: "m0", replacement: { content: "edited" } }];
  const r = rig(t, seed, { initial: { lineage: "line", first_ordinal: 1, acked: { mid: "m2", ordinal: 3 } } });
  assert.equal(r.window.context({}, r.manager).reason, "context_edit");
  await r.window.queue.idle();
  const [resync] = r.batches.filter((batch) => batch.resync);
  assert.deepEqual(resync.messages.map(({ mid }) => mid), ["m0", "m1", "m2"]);
  assert.deepEqual(resync.messages[0]!.edit, seed[3]);
});

for (const [name, change] of [
  ["cursor_not_found", (manager: FakeSessionManager) => { manager.byId.delete("m2"); }],
  ["context_edit", (manager: FakeSessionManager) => manager.append({ type: "context_edit", id: "edit", parentId: "m2", targetId: "m0", replacement: null })],
  ["branch_changed", (manager: FakeSessionManager) => { manager.branch("m0"); manager.append(message("branch", "m0")); }],
  ["cursor_digest_mismatch", (manager: FakeSessionManager) => { (manager.byId.get("m2") as Observed).message.content = "edited"; }],
] as [string, (manager: FakeSessionManager) => void][]) {
  test(`${name}_resyncs_once`, async (t) => {
    const r = rig(t);
    await r.start();
    change(r.manager);
    assert.equal(r.window.context({}, r.manager).reason, name);
    await r.window.queue.idle();
    assert.equal(r.window.context({}, r.manager).reason, null);
    await r.window.queue.idle();
    const resyncs = r.batches.filter((batch) => batch.resync);
    assert.equal(resyncs.length, 1);
    assert.equal(resyncs[0].resync.reason, name);
  });
}

// The module replaces the line before it answers a resync's last chunk, and the window
// watch can report the new line first. The resync is done all the same: sent again under
// the new line, it would replace the line again, and on a long history each resync would
// start the next one.
test("a_resync_answered_after_its_new_line_was_reported_is_sent_once", async (t) => {
  const sent: Observed[] = [];
  let configure: ((state: Observed) => void) | null = null;
  let reported = false;
  const r = rig(t, chain(3), { client: fake<QueueClient>({
    async batch(batch: Observed) {
      sent.push(batch);
      if (batch.resync?.final && !reported) {
        reported = true;
        configure?.({ lineage: "line-after-resync", acked: { mid: "m2", ordinal: 2 } });
      }
      return { accepted: true, assigned: batch.messages.map(({ mid }: Item, ordinal: number) => ({ mid, ordinal })) };
    },
    async probe() { return { accepted: true }; },
  }) });
  configure = (state) => r.window.queue.configure(state as never);
  await r.start();
  sent.length = 0;
  r.manager.append({ type: "context_edit", id: "edit", parentId: "m2", targetId: "m0", replacement: null });
  assert.equal(r.window.context({}, r.manager).reason, "context_edit");
  await r.window.queue.idle();
  assert.equal(sent.filter((batch) => batch.resync).length, 1);
});

// A reply Pi hides costs one resync, though Pi goes on while the module stores it. The
// module answers as it does live: the window watch reports the new line before the
// resync's reply, that reply is staged with a reopen, and a batch sent under the old
// line is refused `reopen`. The entries Pi wrote meanwhile follow as ordinary batches.
test("a_hidden_reply_costs_one_resync_while_pi_goes_on", async (t) => {
  let line = "line";
  let stored: string[] = [];
  let release: (() => void) | null = null;
  let install: ((state: Observed) => void) | null = null;
  const sent: Observed[] = [];
  const r = rig(t, chain(3), { client: fake<QueueClient>({
    async batch(batch: Observed) {
      sent.push(batch);
      if (batch.lineage !== line) return { accepted: false, reason: "reopen" };
      if (batch.resync) {
        if (batch.resync.final) {
          await new Promise<void>((resolve) => { release = resolve; });
          stored = batch.messages.map(({ mid }: Item) => mid);
          line = `${line}+`;
          install!({ lineage: line, acked: { mid: stored.at(-1), ordinal: stored.length - 1 } });
        }
        return { accepted: true, staged: true, reopen: true, assigned: stored.map((mid, ordinal) => ({ mid, ordinal })) };
      }
      for (const { mid } of batch.messages as Item[]) if (!stored.includes(mid)) stored.push(mid);
      return { accepted: true, assigned: batch.messages.map(({ mid }: Item) => ({ mid, ordinal: stored.indexOf(mid) })) };
    },
    async probe() { return { accepted: true }; },
  }) });
  install = (state) => r.window.install(state as never);
  await r.start();
  sent.length = 0;
  r.manager.append(message("cut", "m2", "assistant"));
  r.window.turnEnd({}, r.manager);
  await r.window.queue.idle();
  r.manager.append({ type: "context_edit", id: "hide", parentId: "cut", targetId: "cut", replacement: null });
  assert.equal(r.window.context({}, r.manager).reason, "context_edit");
  for (let i = 0; i < 200 && !release; i++) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.ok(release, "the resync's last chunk reached the module");
  // Pi goes on while the module stores the resync: a retried prompt and its aborted reply.
  r.manager.append(message("retry", "hide"));
  r.window.context({}, r.manager);
  r.manager.append(message("aborted", "retry", "assistant"));
  r.window.turnEnd({}, r.manager);
  release!();
  for (let step = 0; step < 4; step++) {
    await new Promise((resolve) => setTimeout(resolve, 50));
    await r.window.queue.idle();
    r.window.context({}, r.manager);
  }
  await new Promise((resolve) => setTimeout(resolve, 50));
  await r.window.queue.idle();
  const resyncs = sent.filter((batch) => batch.resync);
  assert.equal(resyncs.length, 1, JSON.stringify(sent.map((batch) => [batch.lineage, batch.resync?.reason ?? null,
    batch.messages.map(({ mid }: Item) => mid).join(",")])));
  assert.deepEqual(stored, ["m0", "m1", "m2", "cut", "retry", "aborted"]);
});

// The module stores an edited entry with its edit applied, so the resync after an edit
// sends each edited entry with the active path's last edit of it, and only that one.
test("a_resync_after_an_edit_sends_the_last_edit_with_its_entry", async (t) => {
  const r = rig(t);
  await r.start();
  r.manager.append({ type: "context_edit", id: "e1", parentId: "m2", targetId: "m0", replacement: { content: "first" } });
  const last = { type: "context_edit", id: "e2", parentId: "e1", targetId: "m0", replacement: { content: "last" } };
  r.manager.append(last);
  assert.equal(r.window.context({}, r.manager).reason, "context_edit");
  await r.window.queue.idle();
  const [resync] = r.batches.filter((batch) => batch.resync);
  const sent = new Map(resync.messages.map((item) => [item.mid, item]));
  assert.deepEqual(sent.get("m0")!.edit, last);
  assert.equal(sent.get("m1")!.edit, undefined);
  assert.equal(sent.get("m2")!.edit, undefined);
});

test("tree_before_cursor_resyncs_without_any_array_difference", async (t) => {
  const r = rig(t);
  const pi = fakePi();
  const connection = {};
  registerWindow(pi, { head: { session: () => fake<HeadSession>({ connection, initial: {} }) }, create: () => r.window });
  const ctx = { sessionManager: r.manager };
  const event = { messages: [{ role: "user", content: "unchanged projection" }] };
  await pi.emit("context", event, ctx);
  await r.window.queue.idle();
  r.batches.length = 0;
  const entriesBefore = r.manager.getEntries();
  const messagesBefore = structuredClone(event.messages);
  r.manager.branch("m0");
  await pi.emit("session_tree", { oldLeafId: "m2", newLeafId: "m0" }, ctx);
  assert.deepEqual(await pi.emit("context", event, ctx), [undefined]);
  await r.window.queue.idle();
  await pi.emit("context", event, ctx);
  await r.window.queue.idle();
  assert.deepEqual(r.manager.getEntries(), entriesBefore);
  assert.deepEqual(event.messages, messagesBefore);
  assert.equal(r.batches.filter((batch) => batch.resync).length, 1);
  assert.equal(r.batches[0].resync.reason, "branch_changed");
  assert.deepEqual(r.batches[0].messages.map((item) => item.mid), ["m0"]);
});

test("step_visits_only_new_entries", async (t) => {
  const visits: number[][] = [];
  for (const size of [1000, 20000]) {
    const r = rig(t, chain(size));
    await r.start();
    const sequence: number[] = [];
    for (let step = 0; step < 10; step++) {
      const delta = step % 3 + 1;
      for (let n = 0; n < delta; n++) r.manager.append(message(`new-${step}-${n}`, r.manager.getLeafId()));
      r.manager.resetCounters();
      const before = r.serialized;
      assert.equal(r.window.context({}, r.manager).reason, null);
      assert.ok(r.manager.calls.getEntry <= delta + 2,
        `history=${size}, delta=${delta}, getEntry=${r.manager.calls.getEntry}; expected <= ${delta + 2}`);
      assert.equal(r.manager.calls.getEntries, 0);
      assert.equal(r.manager.calls.getBranch, 0);
      assert.equal(r.serialized, before, "the hook must not serialize queue messages");
      sequence.push(r.manager.calls.getEntry);
      await r.window.queue.idle();
    }
    visits.push(sequence);
  }
  assert.deepEqual(visits[0], visits[1]);
});

test("context_and_turn_end_handoff_persisted_entries_once_in_parent_order", async (t) => {
  const r = rig(t);
  await r.start();
  const user = r.manager.append(message("user", "m2"));
  r.manager.append({ type: "model_change", id: "model", parentId: user.id });
  const custom = r.manager.append({ type: "custom_message", id: "custom", parentId: "model", customType: "notice", content: "custom", display: true });
  const summary = r.manager.append({ type: "branch_summary", id: "summary", parentId: "custom", summary: "branch" });
  r.window.context({ messages: [{ content: "not the persisted bytes" }] }, r.manager);
  assert.equal(r.batches.length, 0, "context must not call the client");
  await r.window.queue.idle();
  const assistant = r.manager.append(message("assistant", "summary", "assistant", [{ type: "text", text: "reply" }]));
  const tool = r.manager.append(message("tool", "assistant", "toolResult", "result"));
  r.window.turnEnd({ message: { content: "unpersisted event" }, messageEntryId: "assistant", toolResultEntryIds: ["tool"] }, r.manager);
  await r.window.queue.idle();
  r.window.context({}, r.manager);
  await r.window.queue.idle();
  const items = r.batches.flatMap((batch) => batch.messages);
  assert.deepEqual(items.map(({ mid, parent_mid }) => [mid, parent_mid]),
    [["user", "m2"], ["custom", "user"], ["summary", "custom"], ["assistant", "summary"], ["tool", "assistant"]]);
  for (const [index, entry] of [user, custom, summary, assistant, tool].entries()) assert.strictEqual(items[index].message, entry);
  assert.deepEqual(r.batches[0].steps, [{ included_through_mid: "summary" }]);
  assert.deepEqual(r.batches[1].steps, []);
  assert.deepEqual(r.batches.flatMap((batch) => batch.encoded.map((raw) => JSON.parse(raw).parent_mid)), ["m2", "user", "custom", "summary", "assistant"]);
});

test("raw_resync_keeps_native_references_and_skips_control_parents", async (t) => {
  const user = message("user");
  const metadata = { type: "model_change", id: "metadata", parentId: "user" };
  const reply = message("reply", "metadata", "assistant");
  const r = rig(t, [user, metadata, reply]);
  await r.start();
  (reply.message as Observed).content = "changed";
  r.window.context({}, r.manager);
  await r.window.queue.idle();
  assert.strictEqual(r.batches[0].messages[0].message, user);
  assert.strictEqual(r.batches[0].messages[1].message, reply);
  assert.deepEqual(r.batches[0].messages.map((item) => item.parent_mid), [null, "user"]);
  assert.equal(Object.hasOwn(reply, "parent_mid"), false);
});

// A compaction entry, whoever wrote it, is a marker and never an entry: it resyncs
// nothing, and recovery still reports the whole active path from the first entry,
// because the runner numbers every entry from 1.
test("a_compaction_is_a_marker_and_recovery_reports_the_whole_path", async (t) => {
  const r = rig(t, chain(1000));
  await r.start();
  r.manager.append({ type: "compaction", id: "cut", parentId: "m999", firstKeptEntryId: "m998", summary: "foreign" });
  assert.equal(r.window.context({}, r.manager).reason, null);
  await r.window.queue.idle();
  assert.equal(r.batches.some((batch) => batch.resync), false);
  assert.equal(r.batches.flatMap((batch) => batch.messages).some((item) => item.mid === "cut"), false);
  r.window.branchChanged();
  assert.equal(r.window.context({}, r.manager).reason, "branch_changed");
  await r.window.queue.idle();
  const report = r.batches.find((batch) => batch.resync);
  const reported = report!.messages.map((item) => [item.mid, item.parent_mid]);
  assert.equal(reported.length, 1000);
  assert.deepEqual(reported[0], ["m0", null]);
  assert.deepEqual(reported.at(-1), ["m999", "m998"]);
});

test("overlapping_hooks_replay_undrained_entries_without_loss", async (t) => {
  let oldEntryReads = 0;
  const seed = chain(1000);
  for (const entry of seed) {
    const id = entry.id;
    Object.defineProperty(entry, "id", { enumerable: true, get() { oldEntryReads++; return id; } });
  }
  const r = rig(t, seed);
  await r.start();
  oldEntryReads = 0;
  r.manager.append(message("user", "m999"));
  r.window.context({}, r.manager);
  r.manager.append(message("reply", "user", "assistant"));
  r.window.turnEnd({}, r.manager);
  await r.window.queue.idle();
  assert.deepEqual(r.batches.flatMap((batch) => batch.messages.map((item) => [item.mid, item.parent_mid])), [["user", "m999"], ["reply", "user"]]);
  assert.ok(oldEntryReads <= 3, `backpressure replay visited ${oldEntryReads} old entries`);
});

test("cut_with_no_retained_messages_keeps_the_previous_message_parent", async (t) => {
  const r = rig(t, [...chain(1000), { type: "compaction", id: "cut", parentId: "m999", firstKeptEntryId: null, summary: "all cut" }]);
  await r.start();
  r.manager.append(message("new", "cut"));
  r.window.context({}, r.manager);
  await r.window.queue.idle();
  assert.deepEqual(r.batches.flatMap((batch) => batch.messages.map((item) => [item.mid, item.parent_mid])), [["new", "m999"]]);
});

test("ordinals_are_ranges_and_persist_only_on_a_new_lineage", async (t) => {
  const r = rig(t);
  await r.start();
  r.manager.append(message("next", "m2"));
  r.window.context({}, r.manager);
  await r.window.queue.idle();
  assert.deepEqual(r.saved, []);
  r.window.install({ bounds: { queue_messages: 8 } });
  assert.deepEqual(r.saved, []);
  r.window.install({ lineage: "successor", first_ordinal: 8, ordinals: [{ from: 8, mids: ["m2", "next"] }] });
  assert.equal(r.saved.length, 1);
  // The earlier empty checks narrowed `saved` to an empty list's type; it has grown since.
  assert.deepEqual((r.saved as Observed[])[0].ordinals, [{ from: 8, mids: ["m2", "next"] }]);
  r.window.install({ lineage: "third", first_ordinal: 9, ordinals: [{ from: 9, mids: ["next"] }] });
  assert.deepEqual((r.saved as Observed[])[0].ordinals, [{ from: 8, mids: ["m2", "next"] }], "saved snapshots must not alias mutable ranges");
});

test("hook_registrar_leaves_unattached_sessions_alone_and_closes_on_shutdown", async (t) => {
  const r = rig(t);
  const pi = fakePi();
  let attached: HeadSession | undefined;
  let created = 0;
  const registration = registerWindow(pi, { head: { session: () => attached }, create: ({ sessionID, connection, initial }) => {
    created++;
    assert.equal(sessionID, "pi-session");
    assert.strictEqual(connection, attached!.connection);
    assert.strictEqual(initial, attached!.initial);
    return r.window;
  } });
  const ctx = { sessionManager: r.manager };
  await pi.emit("context", {}, ctx);
  assert.equal(created, 0);
  attached = fake<HeadSession>({ connection: {}, initial: { lineage: "line" } });
  await pi.emit("context", {}, ctx);
  await r.window.queue.idle();
  await pi.emit("turn_end", {}, ctx);
  await r.window.queue.idle();
  assert.equal(created, 1);
  assert.strictEqual(registration.window("pi-session"), r.window);
  await pi.emit("session_shutdown", {}, ctx);
  assert.equal(registration.window("pi-session"), undefined);
});

test("each rendered request reports its timing once, and the request never waits on the report", async (t) => {
  let clock = 100;
  const sent: StepRenderedBody[] = [];
  const connection = fake<HeadConnection>({
    // The module's answer takes 30 ms, a wait on the compaction provider included.
    step: async () => { clock += 30; return { per_request: true, view_version: null }; },
    stepRefused: async () => ({}),
    // A report the module never answers.
    stepRendered: (report: StepRenderedBody) => { sent.push(report); return new Promise(() => {}); },
  });
  const r = rig(t, chain(3), { step: (queue) => createStep({ queue, connection, helpers: { toMessages: () => [] },
    clean: async () => (text) => text, now: () => clock }) });
  const pi = fakePi();
  registerWindow(pi, { head: { session: () => fake<HeadSession>({ connection, initial: {} }) }, create: () => r.window, now: () => clock });
  const ctx = { sessionManager: r.manager, abort() {} };
  const messages = [{ role: "user", content: "hi" }, { role: "assistant", content: [{ type: "text", text: "yes" }] }];
  // With no plan and no rides, the request goes out as Pi built it.
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.deepEqual(sent, [], "the report goes out after the handler has returned");
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.deepEqual(sent, [{ elapsed_ms: 30, wait_ms: 30, entries: 2, view_version: null, cached: false }]);
});

// A plan change applies only at a run's start, and may give the session a compaction
// provider, so every run's first request asks the module, even after an earlier run's
// answer said its requests needn't.
test("each run's start has its first request ask the module again", async (t) => {
  let asked = 0;
  const connection = fake<HeadConnection>({
    step: async () => { asked++; return { per_request: false }; },
    stepRefused: async () => ({}),
    stepRendered: async () => ({}),
  });
  const r = rig(t, chain(3), { step: (queue) => createStep({ queue, connection, helpers: { toMessages: () => [] },
    clean: async () => (text) => text }) });
  const pi = fakePi();
  registerWindow(pi, { head: { session: () => fake<HeadSession>({ connection, initial: {} }) }, create: () => r.window });
  const ctx = { sessionManager: r.manager, abort() {} };
  const messages = [{ role: "user", content: "hi" }];
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.equal(asked, 1, "the rest of the run goes out without asking");
  await pi.emit("agent_start", {}, ctx);
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined], "Pi's own messages, unchanged");
  assert.deepEqual(await pi.emit("context", { messages }, ctx), [undefined]);
  assert.equal(asked, 2, "the next run asked once, before its first request");
});
