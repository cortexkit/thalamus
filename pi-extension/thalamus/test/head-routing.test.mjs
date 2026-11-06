import assert from "node:assert/strict";
import test from "node:test";
import { installRouting, MAX_DEADLINE_MS, validTurnNotes } from "../head/routing.mjs";

const key = Symbol.for("cortexkit.routing");

// One attached head whose connection answers each routing request with `answer`, and
// whose live turn notes are `notes`.
function rig(answer, notes = []) {
  const requests = [];
  let current = {
    connection: {
      async routing(payload, deadline) {
        requests.push({ payload, deadline });
        return answer(payload);
      },
    },
  };
  // A fresh wrapper per lookup, as the bootstrap's `session(id)` returns.
  installRouting({
    session: (id) => (id === "attached" && current ? { ...current } : undefined),
    turnNotes: (id) => (id === "attached" ? notes : []),
  });
  return { requests, detach: () => { current = undefined; } };
}

test("an_attached_head_relays_account_for_and_returns_routings_choice", async () => {
  const r = rig(() => ({ choice: { account_id: "acct-1", credential_id: "cred-1" } }));
  const handle = globalThis[key]("attached");
  assert.deepEqual(await handle.accountFor({ provider: "anthropic", modelId: "claude-opus-5-5" }),
    { account_id: "acct-1", credential_id: "cred-1" });
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "claude-opus-5-5" });
  assert.equal(r.requests[0].deadline, MAX_DEADLINE_MS);
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 300 });
  assert.equal(r.requests[1].deadline, 300, "a shorter caller deadline is honoured");
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 60_000 });
  assert.equal(r.requests[2].deadline, MAX_DEADLINE_MS, "no call waits past the cap");
});

test("an_unattached_session_gets_no_handle_and_a_bad_or_failed_answer_is_null", async () => {
  rig(() => ({ choice: { account_id: 7 } }));
  assert.equal(globalThis[key]("elsewhere"), null);
  assert.equal(await globalThis[key]("attached").accountFor({ provider: "anthropic", modelId: "m" }), null);
  rig(() => { throw new Error("module down"); });
  assert.equal(await globalThis[key]("attached").accountFor({ provider: "anthropic", modelId: "m" }), null);
  rig(() => ({ choice: null }));
  assert.equal(await globalThis[key]("attached").accountFor({ provider: "anthropic", modelId: "m" }), null);
});

test("a_detached_head_answers_nothing_through_a_handle_taken_earlier", async () => {
  const r = rig(() => ({ choice: { account_id: "acct-1" } }));
  const handle = globalThis[key]("attached");
  r.detach();
  assert.equal(await handle.accountFor({ provider: "anthropic", modelId: "m" }), null);
  handle.report({ outcome: "served" });
  assert.equal(r.requests.length, 0, "nothing reached the module after the head detached");
});

test("reports_go_out_in_order_and_never_throw", async () => {
  const r = rig(() => { throw new Error("module down"); });
  const handle = globalThis[key]("attached");
  assert.equal(handle.report({ outcome: "served" }), undefined);
  handle.report({ outcome: "exhausted" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(r.requests.map((q) => [q.payload.op, q.payload.sequence]), [["report", 1], ["report", 2]]);
});

test("turn_notes_lists_the_sessions_notes_as_fresh_copies_until_the_head_detaches", () => {
  const notes = validTurnNotes([
    { after_tool_use_id: "toolu_1", text: "first note", extra: 1 },
    { after_tool_use_id: "", text: "no anchor" },
    { after_tool_use_id: "toolu_2" },
    { after_tool_use_id: "toolu_3", text: "second note" },
  ]);
  assert.deepEqual(notes, [
    { after_tool_use_id: "toolu_1", text: "first note" },
    { after_tool_use_id: "toolu_3", text: "second note" },
  ]);
  assert.deepEqual(validTurnNotes(undefined), []);
  const r = rig(() => ({}), notes);
  const handle = globalThis[key]("attached");
  const listed = handle.turn_notes();
  assert.deepEqual(listed, notes);
  listed[0].text = "changed by a caller";
  assert.equal(handle.turn_notes()[0].text, "first note", "a caller's edit never reaches the next list");
  r.detach();
  assert.deepEqual(handle.turn_notes(), [], "a detached head lists none");
});

test("turn_note_reports_go_to_the_module_like_any_other_report", async () => {
  const r = rig(() => ({}));
  const handle = globalThis[key]("attached");
  handle.report({ kind: "turn_notes_supported", model: "claude-opus-5-5", supported: true });
  handle.report({ kind: "turn_note_skipped", after_tool_use_id: "toolu_1", reason: "before_user_message" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(r.requests.map((q) => q.payload), [
    { op: "report", sequence: 1, report: { kind: "turn_notes_supported", model: "claude-opus-5-5", supported: true } },
    { op: "report", sequence: 2, report: { kind: "turn_note_skipped", after_tool_use_id: "toolu_1", reason: "before_user_message" } },
  ]);
});
