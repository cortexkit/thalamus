import assert from "node:assert/strict";
import test from "node:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createWindow } from "../shim/window.mjs";
import { createPersistence } from "../shim/persist.mjs";
import { createShim, nativeRunKind, NOT_EXECUTED } from "../shim/index.mjs";
import { createCost } from "../shim/cost.mjs";

const initial = () => ({ lineage: "lineage", first_ordinal: 0, checkpoint: 0, render_tags: false, view: { view_version: 0, edits: [] }, acked: null });
const user = () => ({ info: { id: "u1", role: "user", sessionID: "session", time: { created: 1 } }, parts: [{ id: "p1", type: "text", text: "hello" }] });
const tool = (id = "a1") => ({ info: { id, role: "assistant", sessionID: "session", parentID: "u1", finish: "tool-calls", time: { created: 2, completed: 3 } }, parts: [{ id: `part-${id}`, type: "tool", callID: `call-${id}`, state: { status: "completed", input: {}, output: "tool bytes" } }] });
const landing = (id = "send", text = "reminder\n\n§literal§ 🦀") => ({ id, slot: "sender:dedupe", text });
function window() {
  const value = createWindow({ initial: initial() });
  value.step([user()]);
  value.acknowledge({ accepted: true, assigned: [{ mid: "u1", ordinal: 0 }] });
  return value;
}
const output = (messages, id = "a1") => messages.find((m) => m.info.id === id).parts[0].state.output;
const nativeSteer = (id = "steer") => ({ id, slot: "sender:dedupe", mid: `native-${id}` });
const nativeRow = (id = "steer") => ({ info: { ...user().info, id: `native-${id}` }, parts: [{ id: `native-${id}-text`, type: "text", text: `reminder ${id}` }] });
const runId = (number, kind = "s") => `msg_${number.toString(16).padStart(12, "0")}${"A".repeat(14)}_thalamus_v1_${kind}`;
const runUser = (mid) => ({ ...user(), info: { ...user().info, id: mid } });

test("a_no_reply_user_is_ingested_only_after_all_announced_parts_arrive", async () => {
  const batches = [];
  let opened;
  const opening = new Promise((resolve) => { opened = resolve; });
  const shim = createShim({ connect: () => ({
    open: async () => { opened(); return initial(); },
    enqueue: (batch) => batches.push(batch), resync() {}, close() {},
  }) });
  const message = user();
  message.parts.push({ id: "p2", type: "text", text: "second part" });
  shim.message({}, { sessionID: "session" }, { message: message.info, parts: message.parts });
  await opening;
  await shim.settled("session");
  const entries = () => batches.flatMap((batch) => batch.messages).filter((entry) => entry.mid === "u1");
  shim.event({ type: "message.updated", properties: { info: message.info } }, "session");
  shim.event({ type: "message.part.updated", properties: { part: { ...message.parts[1], messageID: "u1" } } }, "session");
  assert.equal(entries().length, 0, "the first part froze an incomplete input");
  shim.event({ type: "message.part.updated", properties: { part: { ...message.parts[0], messageID: "u1" } } }, "session");
  assert.equal(entries().length, 1, "a noReply message depended on a later model transform");
  assert.deepEqual(entries()[0].message.parts.map((part) => part.text), ["hello", "second part"]);
  shim.forget("session");
});

test("a_head_reports_its_first_prompt_only_behind_the_history_opencode_already_held", async () => {
  const batches = [];
  let opened;
  const opening = new Promise((resolve) => { opened = resolve; });
  const shim = createShim({ connect: () => ({
    open: async () => { opened(); return { ...initial(), capture_first: true }; },
    enqueue: (batch) => batches.push(batch), resync() {}, close() {},
  }) });
  // OpenCode held this turn before the module served the head; no event announces it.
  const seeded = [user(), { ...tool("a1"), info: { ...tool("a1").info, finish: "stop" } }];
  const prompt = { info: { id: "u2", role: "user", sessionID: "session", time: { created: 9 } }, parts: [{ id: "p9", type: "text", text: "next" }] };
  shim.message({}, { sessionID: "session" }, { message: prompt.info, parts: prompt.parts });
  await opening;
  await shim.settled("session");
  shim.event({ type: "message.updated", properties: { info: prompt.info } }, "session");
  shim.event({ type: "message.part.updated", properties: { part: { ...prompt.parts[0], messageID: "u2" } } }, "session");
  const reported = () => batches.flatMap((batch) => batch.messages).map((entry) => entry.mid);
  assert.deepEqual(reported(), [], "the head's prompt was reported before the history OpenCode already held");
  await shim.step({}, "session", [...seeded, prompt]);
  assert.deepEqual([...new Set(reported())], ["u1", "a1", "u2"]);
  shim.forget("session");
});

test("a_connection_opened_by_the_chat_hook_names_the_window_marker_before_the_first_step", async () => {
  // The chat hook opens before any transform, with no window to name a marker. A head's
  // Setup waits for that marker, so the first transform must send it with a second open
  // before it renders, or the head never gets a view.
  const opens = [];
  const shim = createShim({ connect: () => ({
    open: async (marker, fresh) => { opens.push({ marker, fresh }); return { ...initial(), capture_first: true }; },
    enqueue() {}, resync() {}, close() {},
  }) });
  const prompt = { info: { id: "u2", role: "user", sessionID: "session", time: { created: 9 } }, parts: [{ id: "p9", type: "text", text: "next" }] };
  shim.message({}, { sessionID: "session" }, { message: prompt.info, parts: prompt.parts });
  await shim.settled("session");
  assert.deepEqual(opens, [{ marker: undefined, fresh: undefined }]);
  const key = { session: "session", message_count: 40, head_cut: { mid: "m", digest: "d", written_at: 1 } };
  const marker = { info: { id: "c", role: "user", sessionID: "session", time: { created: 1 } }, parts: [{ id: "pc", type: "compaction", cortexkit: key }] };
  await shim.step({}, "session", [marker, prompt]);
  assert.deepEqual(opens[1], { marker: key, fresh: true }, "the first transform didn't send the window's marker");
  await shim.step({}, "session", [marker, prompt]);
  assert.equal(opens.length, 2, "a later step opened again");
  shim.forget("session");
});

test("stalled_user_ingest_inspects_only_new_finished_events", async () => {
  let inspected = 0;
  let latest;
  let opened;
  const opening = new Promise((resolve) => { opened = resolve; });
  const shim = createShim({ cost: { ...createCost(), eventCandidates: { increment() { inspected++; } } },
    connect: () => ({ open: async () => { opened(); return initial(); }, enqueue(batch) { latest = batch; }, resync() {}, close() {} }) });
  const finish = (n) => {
    const message = user();
    message.info.id = `native-${n}`;
    message.parts[0].id = `part-${n}`;
    shim.message({}, { sessionID: "session" }, { message: message.info, parts: message.parts });
    shim.event({ type: "message.updated", properties: { info: message.info } }, "session");
    shim.event({ type: "message.part.updated", properties: { part: { ...message.parts[0], messageID: message.info.id } } }, "session");
  };
  finish(0);
  await opening;
  await shim.settled("session");
  // The module never acknowledges any of these messages. Their copies remain
  // available in retry snapshots, but a new event must not walk that backlog.
  for (let n = 1; n <= 1000; n++) finish(n);
  inspected = 0;
  finish(1001);
  assert.equal(inspected, 1, "one new event scanned the module's unacknowledged backlog");
  assert.equal(latest.messages.length, 1);
  assert.equal(latest.replay().messages.length, 1002, "retry snapshot lost older unacknowledged events");
  shim.forget("session");
});
function budgetShim(limits) {
  let observer;
  const shim = createShim({ connect: (_settings, _session, hooks) => {
    observer = hooks;
    return { open: async () => ({ ...initial(), native_run_ids: true, limits }), enqueue() {}, resync() {}, close() {} };
  } });
  return { shim, push: (change) => observer.push(change) };
}

test("native_run_markers_preserve_the_complete_native_ordering_prefix", () => {
  const bases = ["msg_000000064001aaaaaaaaaaaaaa", "msg_000000064001AAAAAAAAAAAAAA", "msg_00000006400200000000000000", "msg_000000064000zzzzzzzzzzzzzz"];
  for (const base of bases) for (const other of bases) if (base !== other) for (const kind of ["s", "j"]) {
    const marked = `${base}_thalamus_v1_${kind}`;
    assert.equal(marked < other, base < other);
    assert.equal(nativeRunKind(marked), kind === "s" ? "start" : "join");
  }
  assert.equal(nativeRunKind(bases[0]), null);
});

test("a_join_marker_keeps_the_current_runs_budget", async () => {
  const a = runId(1);
  const { shim } = budgetShim({ max_steps: 2, run_id: "A", start_mid: a, completed_steps: 0 });
  await shim.step({}, "session", [runUser(a)]);
  assert.equal(shim.toolRefusal("session"), null);
  await shim.step({}, "session", [runUser(a), tool(), runUser(runId(2, "j"))]);
  assert.equal(shim.toolRefusal("session").code, NOT_EXECUTED);
});

test("a_start_marker_resets_the_budget_before_a_delayed_limits_push", async () => {
  const a = runId(1), b = runId(2);
  const { shim } = budgetShim({ max_steps: 2, run_id: "A", start_mid: a, completed_steps: 0 });
  await shim.step({}, "session", [runUser(a)]);
  await shim.step({}, "session", [runUser(a), tool(), runUser(b)]);
  assert.equal(shim.toolRefusal("session"), null, "the new run inherited A's final step");
});

test("a_checkpoint_never_merges_across_different_start_mids", async () => {
  const a = runId(1), b = runId(2);
  const { shim, push } = budgetShim({ max_steps: 4, run_id: "A", start_mid: a, completed_steps: 2, completed_through_ordinal: 0 });
  await shim.step({}, "session", [runUser(a)]);
  await shim.step({}, "session", [runUser(a), tool(), runUser(b)]);
  push({ limits: { max_steps: 4, run_id: "A", start_mid: a, completed_steps: 3, completed_through_ordinal: 1 } });
  await shim.step({}, "session", [runUser(a), tool(), runUser(b), tool("b1")]);
  assert.equal(shim.toolRefusal("session"), null, "A's checkpoint consumed B's budget");
});

test("an_unmarked_native_user_never_inherits_an_exhausted_runner_budget", async () => {
  const a = runId(1);
  const { shim } = budgetShim({ max_steps: 1, max_output_tokens: 300, run_id: "A", start_mid: a, completed_steps: 0 });
  await shim.step({}, "session", [runUser(a)]);
  assert.equal(shim.toolRefusal("session").code, NOT_EXECUTED);
  await shim.step({}, "session", [runUser(a), tool(), runUser("native-other-client")]);
  assert.equal(shim.toolRefusal("session"), null);
  await shim.step({}, "session", [runUser(a), tool(), runUser("native-other-client"), tool("native-more")]);
  assert.equal(shim.toolRefusal("session"), null);
});

test("tool_result_landing_confirmed_by_next_batch", () => {
  const w = window();
  const send = landing();
  w.push({ pending_landings: [send] });
  assert.deepEqual(w.staged, [send.id]);
  assert.deepEqual(w.receipts, [], "staging was mistaken for delivery");
  const request = [user(), tool()];
  const batch = w.step(request);
  assert.equal(output(request), "tool bytes\n\n" + send.text, "rendered template bytes were changed");
  assert.deepEqual(batch.steps[0].landings.map((l) => l.id), [send.id]);
  assert.equal(batch.steps[0].landings[0].rendered, "\n\n" + send.text);
});

test("tool_result_attachments_survive_acknowledgement_and_restart", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "shim-landing-files-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const persistence = createPersistence(directory, "session");
  const w = window();
  await persistence.save(w.snapshot());
  const message = { info: { id: "thalamus-send-files", sessionID: "session", role: "user" }, parts: [
    { id: "photo", type: "file", mime: "image/png", url: "data:image/png;base64,cGhvdG8=" },
    { id: "document", type: "file", mime: "application/pdf", url: "data:application/pdf;base64,cGRm" },
  ] };
  w.push({ seq: 1, pending_landings: [{ ...landing("files"), file_message: message }] });
  const request = [user(), tool()];
  const batch = w.step(request);
  assert.deepEqual(request.map((row) => row.info.id), ["u1", "a1", "thalamus-send-files"]);
  assert.deepEqual(request.at(-1), message);
  assert.equal(batch.steps[0].landings[0].id, "files");
  assert.deepEqual(batch.messages.map((row) => row.mid), ["a1"], "injected files are not host messages");
  const next = [user(), tool(), tool("a2")];
  w.step(next);
  assert.deepEqual(next.filter((row) => row.info.id === message.info.id), [message]);
  w.acknowledge({ accepted: true, assigned: [], seq: 2, acknowledged_proofs: [{ id: "files" }] });
  await persistence.saveLanding(w.landingState);
  const restarted = createWindow({ initial: await createPersistence(directory, "session").load() });
  const afterRestart = [user(), tool(), tool("a2")];
  restarted.step(afterRestart);
  assert.deepEqual(afterRestart.filter((row) => row.info.id === message.info.id), [message]);
  assert.equal(output(afterRestart), "tool bytes\n\n" + landing().text);
});

test("a_late_landing_waits_for_a_fresh_tool_result", () => {
  const w = window();
  w.step([user(), tool()]);
  w.push({ pending_landings: [landing()] });
  const old = [user(), tool()];
  assert.deepEqual(w.step(old).steps[0].landings, []);
  assert.equal(output(old), "tool bytes");
  const next = [user(), tool(), tool("a2")];
  assert.equal(w.step(next).steps[0].landings[0].mid, "a2");
  assert.equal(output(next), "tool bytes");
  assert.equal(output(next, "a2"), "tool bytes\n\n" + landing().text);
});

test("a_tagged_landing_keeps_literal_template_bytes_and_reserves_its_number_on_restart", () => {
  const w = createWindow({ initial: { ...initial(), render_tags: true } });
  w.step([user()]);
  w.push({ pending_landings: [landing("send", "keep §77§ verbatim")] });
  const request = [user(), tool()];
  w.step(request);
  assert.equal(output(request), "§2§ tool bytes\n\n§3§ keep §77§ verbatim");
  const restarted = createWindow({ initial: w.snapshot() });
  const nextUser = { ...user(), info: { ...user().info, id: "u2" }, parts: [{ id: "u2-text", type: "text", text: "next" }] };
  const next = [user(), tool(), nextUser];
  restarted.step(next);
  assert.equal(output(next), "§2§ tool bytes\n\n§3§ keep §77§ verbatim");
  assert.equal(next.at(-1).parts[0].text, "§4§ next");
});

test("a_staged_landing_without_a_result_can_fall_through_without_a_receipt", () => {
  const w = window();
  w.push({ pending_landings: [{ ...landing(), fallback: true }] });
  const step = w.step([user()]);
  assert.deepEqual(step.steps[0].passed, ["send"]);
  assert.deepEqual(step.steps[0].landings, []);
  assert.deepEqual(w.staged, []);
});

test("a_fast_tool_before_native_steer_staging_cannot_carry_that_steer", () => {
  const w = window();
  const early = [user(), tool()];
  assert.deepEqual(w.step(early).steps[0].steers, []);
  w.push({ pending_steers: [nativeSteer()] });
  assert.deepEqual(w.staged, ["steer"]);
  const next = [user(), tool(), nativeRow()];
  assert.deepEqual(w.step(next).steps[0].steers, ["steer"]);
  assert.equal(next.at(-1).parts[0].text, "reminder steer");
});

for (const staged of [false, true]) test(`native_steer_retract_${staged ? "after_post" : "before_staging"}_is_hidden_from_requests_and_batches`, () => {
  const w = window();
  if (staged) w.push({ pending_steers: [nativeSteer()] });
  w.push({ pending_steers: [], withdrawals: [{ id: "steer", mid: "native-steer" }],
    view: { view_version: 1, edits: [{ op: "remove_message", mid: "native-steer" }] } });
  const request = [user(), tool(), ...(staged ? [nativeRow()] : [])];
  const batch = w.step(request);
  assert.ok(!request.some((message) => message.info.id === "native-steer"));
  assert.ok(!batch.messages.some((message) => message.mid === "native-steer"));
  assert.deepEqual(batch.steps[0].steers, []);
  assert.deepEqual(w.withdrawn, ["steer"]);
});

test("native_steer_retract_racing_render_keeps_the_earlier_delivery", () => {
  const w = window();
  w.push({ pending_steers: [nativeSteer()] });
  w.step([user(), tool(), nativeRow()]);
  w.push({ pending_steers: [], withdrawals: [{ id: "steer", mid: "native-steer" }],
    view: { view_version: 1, edits: [{ op: "remove_message", mid: "native-steer" }] } });
  const request = [user(), tool(), nativeRow()];
  assert.deepEqual(w.step(request).steps[0].steers, ["steer"]);
  assert.deepEqual(w.withdrawn, []);
  assert.equal(request.at(-1).parts[0].text, "reminder steer");
});

test("native_steer_dedupe_swap_hides_the_old_row_and_carries_only_the_replacement", () => {
  const w = window();
  w.push({ pending_steers: [nativeSteer("old")] });
  w.push({ pending_steers: [nativeSteer("new")], view: { view_version: 1, edits: [{ op: "remove_message", mid: "native-old" }] } });
  assert.deepEqual(w.staged, ["new"]);
  const request = [user(), tool(), nativeRow("old"), nativeRow("new")];
  const batch = w.step(request);
  assert.ok(!request.some((message) => message.info.id === "native-old"));
  assert.ok(!batch.messages.some((message) => message.mid === "native-old"));
  assert.deepEqual(batch.steps[0].steers, ["new"]);
});

test("native_steer_crash_between_post_and_evidence_preserves_the_earlier_delivery", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "shim-native-steer-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const persistence = createPersistence(directory, "session");
  const w = window();
  w.push({ pending_steers: [nativeSteer()] });
  await persistence.save(w.snapshot());
  w.step([user(), tool(), nativeRow()]);
  await persistence.saveLanding(w.landingState);
  const restarted = createWindow({ initial: await createPersistence(directory, "session").load() });
  restarted.push({ pending_steers: [], withdrawals: [{ id: "steer", mid: "native-steer" }],
    view: { view_version: 1, edits: [{ op: "remove_message", mid: "native-steer" }] } });
  const request = [user(), tool(), nativeRow()];
  assert.deepEqual(restarted.step(request).steps[0].steers, ["steer"]);
  assert.deepEqual(restarted.withdrawn, []);
  assert.equal(request.at(-1).parts[0].text, "reminder steer");
});

for (const staged of [false, true]) test(`a_dedupe_swap_${staged ? "after" : "before"}_staging_lands_exactly_once`, () => {
  const w = window();
  if (staged) w.push({ pending_landings: [landing("old", "old reminder")] });
  w.push({ pending_landings: [landing("new", "new reminder")] });
  const request = [user(), tool()];
  const batch = w.step(request);
  assert.equal(output(request), "tool bytes\n\nnew reminder");
  assert.deepEqual(batch.steps[0].landings.map((l) => l.id), ["new"]);
});

test("retract_racing_render_either_withdraws_or_reports_the_persisted_landing", () => {
  for (const rendered of [false, true]) {
    const w = window();
    w.push({ pending_landings: [landing()] });
    if (rendered) w.step([user(), tool()]);
    w.push({ pending_landings: [], withdrawals: ["send"] });
    assert.deepEqual(w.withdrawn, rendered ? [] : ["send"]);
    assert.deepEqual(w.receipts.map((l) => l.id), rendered ? ["send"] : []);
    const request = [user(), tool()];
    w.step(request);
    assert.equal(output(request), "tool bytes" + (rendered ? "\n\n" + landing().text : ""));
  }
});

test("a_crash_after_render_before_evidence_replays_exactly_one_landing_after_restart", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "shim-landing-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const persistence = createPersistence(directory, "session");
  const w = window();
  await persistence.save(w.snapshot());
  w.push({ pending_landings: [landing("old")] });
  w.step([user(), tool()]);
  await persistence.saveLanding(w.landingState);
  // No batch acknowledgement occurs before the process disappears.
  const restarted = createWindow({ initial: await createPersistence(directory, "session").load() });
  restarted.push({ pending_landings: [landing("new", "replacement")], view: initial().view });
  const request = [user(), tool(), tool("a2")];
  const batch = restarted.step(request);
  assert.equal(output(request), "tool bytes\n\n" + landing().text);
  assert.equal(output(request, "a2"), "tool bytes");
  assert.deepEqual(batch.steps[0].landings.map((l) => l.id), ["old"]);
});

test("event_driven_final_message_is_queued_without_another_transform", async () => {
  const queued = [];
  let observers;
  const shim = createShim({ connect: (_settings, _session, hooks) => {
    observers = hooks;
    return { open: async () => initial(), enqueue: (batch) => queued.push(batch), resync() {}, close() {} };
  } });
  await shim.step({}, "session", [user()]);
  const info = { id: "final", sessionID: "session", role: "assistant", parentID: "u1", time: { created: 2 } };
  shim.event({ type: "message.updated", properties: { info } }, "session");
  shim.event({ type: "message.part.updated", properties: { part: { id: "text", messageID: "final", type: "text", text: "final bytes" } } }, "session");
  shim.event({ type: "message.updated", properties: { info: { ...info, finish: "stop", time: { created: 2, completed: 3 } } } }, "session");
  const message = queued.at(-1).messages.find((m) => m.mid === "final");
  assert.equal(message.point_read, true);
  assert.equal(message.message.info.finish, "stop");
  observers.acknowledge({ accepted: true, assigned: [{ mid: "final", ordinal: 1 }] });
  assert.ok(!queued.at(-1).replay().messages.some((m) => m.mid === "final"));
});

// The module ends a message's live display once it stores the message. When the post
// completes within the flush deadline, the final answer's live text is posted before
// the batch that stores it.
test("a_final_answer_is_queued_only_after_its_live_events_are_posted", async () => {
  const queued = [];
  const posted = [];
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const shim = createShim({
    connect: () => ({ open: async () => initial(), enqueue: (batch) => queued.push(batch), resync() {}, close() {} }),
    postEvents: async (_session, body) => { posted.push(body); await held; return { accepted: true }; },
  });
  await shim.step({}, "session", [user()]);
  const info = { id: "final", sessionID: "session", role: "assistant", parentID: "u1", time: { created: 2 } };
  shim.event({ type: "message.updated", properties: { info } }, "session");
  shim.event({ type: "message.part.delta", properties: { messageID: "final", partID: "text", field: "text", delta: "short answer" } }, "session");
  shim.event({ type: "message.updated", properties: { info: { ...info, finish: "stop", time: { created: 2, completed: 3 } } } }, "session");
  await new Promise(setImmediate);
  const finalQueued = () => queued.some((batch) => batch.messages?.some((m) => m.mid === "final"));
  assert.ok(posted.some((body) => body.batch.some((e) => e.properties?.delta === "short answer")), "the last text was not posted");
  assert.ok(!finalQueued(), "the final answer was queued before its live events were posted");
  release();
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.ok(finalQueued(), "the final answer was never queued");
  shim.forget("session");
});

test("a_terminal_answer_removal_is_relevant_after_a_lineage_reopen", async () => {
  const reports = [];
  let observers;
  const shim = createShim({ connect: (_settings, _session, hooks) => {
    observers = hooks;
    return { open: async () => initial(), enqueue() {},
      resync: (report) => reports.push(report),
      synchronize: async () => ({ ...initial(), lineage: "repaired" }), close() {} };
  } });
  try {
    await shim.step({}, "session", [user()]);
    const info = { id: "final", sessionID: "session", role: "assistant", parentID: "u1",
      finish: "stop", time: { created: 2, completed: 3 } };
    shim.event({ type: "message.updated", properties: { info } }, "session");
    observers.acknowledge({ accepted: true, assigned: [{ mid: "final", ordinal: 1 }] });
    observers.push({ ...initial(), lineage: "repaired" });
    shim.event({ type: "message.removed", properties: { sessionID: "session", messageID: "final" } }, "session");
    assert.equal(reports.length, 1, "reopening must not forget the final answer's native identity");
    assert.equal(reports[0].native, true);
  } finally { shim.forget("session"); }
});

test("held_call_is_reported_when_its_info_event_precedes_the_connection", async () => {
  const queued = [];
  const shim = createShim({ connect: () => ({ open: async () => initial(), enqueue: (batch) => queued.push(batch), resync() {}, close() {} }) });
  const info = { id: "held", sessionID: "session", role: "assistant", parentID: "u1", time: { created: 2 } };
  shim.event({ type: "message.updated", properties: { info } }, "session");
  await shim.step({}, "session", [user()]);
  const part = { id: "call", messageID: "held", sessionID: "session", type: "tool", tool: "read", callID: "native-call", state: { status: "running", input: { path: "/x" } } };
  shim.event({ type: "message.part.updated", properties: { part } }, "session");
  const live = queued.at(-1).messages.find((message) => message.live)?.message;
  assert.equal(live.info.id, "held");
  assert.deepEqual(live.parts[0].state, { status: "running", input: { path: "/x" } });
  assert.equal(live.parts[0].callID, "native-call");
});

test("a_steer_announced_during_a_held_call_replays_after_that_call_s_assistant", async () => {
  const queued = [];
  let observers;
  const shim = createShim({ connect: (_settings, _session, hooks) => {
    observers = hooks;
    return { open: async () => initial(), enqueue: (batch) => queued.push(batch), resync() {}, close() {} };
  } });
  try {
    await shim.step({}, "session", [user()]);
    observers.acknowledge({ accepted: true, assigned: [{ mid: "u1", ordinal: 0 }] });
    // The model's step answers with text and a tool call, which is held running.
    const held = { id: "m2", sessionID: "session", role: "assistant", parentID: "u1", time: { created: 2 } };
    shim.event({ type: "message.updated", properties: { info: held } }, "session");
    shim.event({ type: "message.part.updated", properties: { part: { id: "m2-text", messageID: "m2", type: "text", text: "step" } } }, "session");
    const call = { id: "m2-call", messageID: "m2", type: "tool", tool: "read", callID: "held", state: { status: "running", input: {} } };
    shim.event({ type: "message.part.updated", properties: { part: call } }, "session");
    // A steer arrives while the call is held. OpenCode stores it after the
    // assistant, so the model reads it after that assistant's step and result.
    const steer = { id: "m3", sessionID: "session", role: "user", time: { created: 3 } };
    const text = { id: "m3-text", messageID: "m3", type: "text", text: "steer" };
    shim.message({}, { sessionID: "session" }, { message: steer, parts: [text] });
    shim.event({ type: "message.updated", properties: { info: steer } }, "session");
    shim.event({ type: "message.part.updated", properties: { part: text } }, "session");
    await shim.settled("session");
    // The call is released and the assistant finishes. Its point read is queued
    // after the steer was, but the module assigns ordinals in batch order.
    shim.event({ type: "message.part.updated", properties: { part: { ...call, state: { status: "completed", input: {}, output: "result" } } } }, "session");
    shim.event({ type: "message.updated", properties: { info: { ...held, finish: "tool-calls", time: { created: 2, completed: 4 } } } }, "session");
    const finished = (messages) => messages.filter((entry) => !entry.live).map((entry) => entry.mid);
    assert.deepEqual(finished(queued.at(-1).replay().messages), ["m2", "m3"]);
  } finally { shim.forget("session"); }
});

test("landing_evidence_is_not_published_until_the_history_write_is_durable", async () => {
  let releaseWrite, startedWrite, observer;
  const writing = new Promise((resolve) => { startedWrite = resolve; });
  const persisted = new Promise((resolve) => { releaseWrite = resolve; });
  const queued = [];
  const shim = createShim({ stateDirectory: "/private/test", persistence: () => ({ load: async () => null, save: async () => {}, saveLanding: () => { startedWrite(); return persisted; }, flush: async () => {} }), connect: (_settings, _session, hooks) => {
    observer = hooks;
    return { open: async () => initial(), enqueue: (batch) => queued.push(batch), resync() {}, close() {} };
  } });
  await shim.step({}, "session", [user()]);
  observer.push({ pending_landings: [landing("old")] });
  const sending = shim.step({}, "session", [user(), tool()]);
  await writing;
  observer.push({ pending_landings: [landing("new", "replacement")] });
  assert.ok(queued.every((batch) => batch.steps.every((step) => !(step.landings?.length))), "watch published a receipt before fsync");
  assert.ok(queued.at(-1).replay().steps.every((step) => !(step.landings?.length)), "overflow replay published a receipt before fsync");
  releaseWrite();
  await sending;
  assert.deepEqual(queued.at(-1).steps.flatMap((step) => step.landings ?? []).map((receipt) => receipt.id), ["old", "old"]);
});

test("acknowledged_steers_and_templates_do_not_accumulate_in_step_evidence", () => {
  const w = window();
  const raw = [user()];
  w.step([...raw]);
  for (let index = 0; index < 1000; index++) {
    const id = `proof-${index}`;
    const mid = `steer-${index}`;
    w.push({ seq: index * 2 + 1, pending_landings: [landing(id)], pending_steers: [{ id: `native-${id}`, mid, slot: `native-slot-${index}` }] });
    raw.push({ info: { id: mid, role: "user" }, parts: [{ id: `text-${index}`, type: "text", text: "native reminder" }] });
    w.step([...raw]);
    w.acknowledge({ accepted: true, assigned: [{ mid, ordinal: index + 1 }], seq: index * 2 + 2,
      acknowledged_proofs: [{ id: `native-${id}`, entry: { mid, ordinal: index + 1 } }], acknowledged_withdrawals: [id] });
    assert.equal(w.steerReceipts.length, 0);
    assert.equal(w.snapshot().landing_templates.length, 0);
    assert.equal(w.snapshot().staged_steers.length, 0);
  }
  const next = w.step([...raw, tool("next")]);
  assert.deepEqual(next.steps[0].steers, []);
  assert.deepEqual(next.steps[0].landings, []);
});

test("acknowledged_landing_keeps_its_rendered_history_after_restart_and_rejects_stale_offers", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "shim-retired-landing-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const persistence = createPersistence(directory, "session");
  const w = window();
  await persistence.save(w.snapshot());
  w.push({ seq: 1, pending_landings: [landing("applied")] });
  w.step([user(), tool()]);
  await persistence.saveLanding(w.landingState);
  w.acknowledge({ accepted: true, assigned: [], seq: 2, acknowledged_proofs: [{ id: "applied" }] });
  await persistence.saveLanding(w.landingState);
  const restored = await createPersistence(directory, "session").load();
  assert.deepEqual(restored.landing_receipts, []);
  assert.deepEqual(restored.landing_templates, []);
  const restarted = createWindow({ initial: restored });
  restarted.push({ seq: 1, pending_landings: [landing("applied")] });
  const request = [user(), tool(), tool("a2")];
  const next = restarted.step(request);
  assert.equal(output(request), "tool bytes\n\n" + landing().text);
  assert.equal(output(request, "a2"), "tool bytes");
  assert.deepEqual(next.steps[0].landings, []);
  assert.deepEqual(next.steps[0].staged, []);
});


test("ordinary_hook_batches_do_not_replay_acknowledged_steer_history", async () => {
  let observers;
  let last;
  const shim = createShim({ stateDirectory: "/virtual", persistence: () => ({ load: async () => null, save: async () => {}, saveLanding: async () => {}, flush: async () => {} }),
    connect: (_settings, _session, hooks) => {
      observers = hooks;
      return { open: async () => initial(), enqueue: (batch) => { last = batch; }, resync() {}, close() {} };
    } });
  const raw = [user()];
  await shim.step({}, "session", [...raw]);
  for (let index = 0; index < 1000; index++) {
    const id = `native-proof-${index}`;
    const mid = `native-message-${index}`;
    observers.push({ seq: index * 2 + 1, pending_landings: [], pending_steers: [{ id, mid, slot: `slot-${index}` }] });
    await shim.settled("session");
    raw.push({ info: { id: mid, role: "user" }, parts: [{ id: `part-${index}`, type: "text", text: "native reminder" }] });
    await shim.step({}, "session", [...raw]);
    observers.acknowledge({ accepted: true, seq: index * 2 + 2, assigned: [{ mid, ordinal: index + 1 }], acknowledged_proofs: [{ id, entry: { mid, ordinal: index + 1 } }] });
    await shim.settled("session");
    await shim.step({}, "session", [...raw]);
    assert.equal(last.steps.flatMap((step) => step.steers ?? []).length, 0);
  }
});

test("a_counted_submit_result_skips_the_rest_of_its_step_and_refuses_the_next_step", async () => {
  const a = runId(1);
  const { shim } = budgetShim({ max_steps: 5, run_id: "A", start_mid: a, completed_steps: 0 });
  shim.runnerTool("submit_result");
  await shim.step({}, "session", [runUser(a)]);
  // A sibling before submit_result has already been dispatched by the host.
  assert.equal(shim.toolRefusal("session", "read"), null);
  assert.equal(shim.toolRefusal("session", "submit_result"), null, "the first submit_result counts");
  for (const later of ["bash", "submit_result"]) {
    const refusal = shim.toolRefusal("session", later);
    assert.equal(refusal?.code, NOT_EXECUTED, `${later} after the counted call`);
    assert.equal(refusal.reason, "skipped_after_submit");
  }
  // The run's next model step never goes out.
  await assert.rejects(shim.step({}, "session", [runUser(a), tool()]), { code: "THALAMUS_MODEL_SEND_REFUSED", detail: "submitted" });
  // A newer run's prompt starts afresh: its calls run again.
  await shim.step({}, "session", [runUser(a), tool(), runUser(runId(2))]);
  assert.equal(shim.toolRefusal("session", "bash"), null);
});

test("submit_result_counts_on_the_last_allowed_step_and_a_plan_tool_of_that_name_does_not", async () => {
  const a = runId(1);
  const { shim } = budgetShim({ max_steps: 1, run_id: "A", start_mid: a, completed_steps: 0 });
  await shim.step({}, "session", [runUser(a)]);
  // Without the runner's own submit_result, the name is an ordinary tool: the step
  // limit still blocks it.
  assert.equal(shim.toolRefusal("session", "submit_result")?.reason, "max_steps");
  shim.runnerTool("submit_result");
  assert.equal(shim.toolRefusal("session", "submit_result"), null, "neither is max_steps");
  assert.equal(shim.toolRefusal("session", "read")?.reason, "skipped_after_submit");
});

test("a_dead_step_left_part_less_in_the_window_never_holds_back_later_messages", () => {
  // A step whose loop died before the model call leaves its assistant stored with no
  // parts, never completed. OpenCode keeps it in every later step's messages and never
  // shows it to the model. It is still a transcript entry (compaction contract W4.2),
  // reported in its place, and the messages after it are reported as usual.
  const value = createWindow({ initial: initial() });
  const dead = { info: { id: "a0", role: "assistant", sessionID: "session", parentID: "u1", time: { created: 2 } }, parts: [] };
  const later = { ...user(), info: { ...user().info, id: "u2", time: { created: 3 } } };
  // A zero-part assistant that finished with an error is a settled row that the
  // runner has always numbered, and it stays counted.
  const failed = { info: { id: "a3", role: "assistant", sessionID: "session", parentID: "u2", error: { name: "APIError" }, time: { created: 5, completed: 6 } }, parts: [] };
  const batch = value.step([user(), dead, later, tool("a2"), failed]);
  assert.deepEqual(batch.messages.map((entry) => entry.mid), ["u1", "a0", "u2", "a2", "a3"]);
});
