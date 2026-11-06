import assert from "node:assert/strict";
import { test } from "node:test";
import { installRouting, MAX_DEADLINE_MS, rememberTurnNotes } from "../routing.mjs";

const accessor = () => globalThis[Symbol.for("cortexkit.routing")];

test("an account request goes to the module for its session, and a valid choice comes back", async () => {
  const calls = [];
  installRouting(async (path, body, ms) => {
    calls.push({ path, body, ms });
    return { choice: { account_id: "acct_1", credential_id: "cred_1" } };
  });
  const handle = accessor()("ses_a");
  const choice = await handle.accountFor({ provider: "anthropic", modelId: "claude-opus-5-5", hold_wait_max_s: 30 });
  assert.deepEqual(choice, { account_id: "acct_1", credential_id: "cred_1" });
  assert.deepEqual(calls, [{
    path: "/oc2/routing",
    body: { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "claude-opus-5-5", hold_wait_max_s: 30 },
    ms: MAX_DEADLINE_MS,
  }]);
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 50_000 });
  assert.equal(calls[1].ms, MAX_DEADLINE_MS, "no call waits past the cap");
});

test("a malformed answer or a failed call leaves the plugin's own choice", async () => {
  installRouting(async () => ({ choice: { account_id: 7 } }));
  assert.equal(await accessor()("ses_a").accountFor({ provider: "anthropic", modelId: "m" }), null);
  installRouting(async () => { throw new Error("module down"); });
  assert.equal(await accessor()("ses_a").accountFor({ provider: "anthropic", modelId: "m" }), null);
  assert.equal(accessor()(""), null);
});

test("reports are numbered per session in the order they were made", async () => {
  const bodies = [];
  installRouting(async (_path, body) => { bodies.push(body); return {}; });
  const a = accessor()("ses_a");
  const b = accessor()("ses_b");
  a.report({ outcome: "ok" });
  b.report({ outcome: "ok" });
  a.report({ outcome: "rate_limited" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(bodies.map(({ session_id, sequence }) => [session_id, sequence]), [["ses_a", 1], ["ses_b", 1], ["ses_a", 2]]);
});

test("turn notes are listed for their session in landing order, as fresh copies", () => {
  installRouting(async () => ({}));
  rememberTurnNotes("ses_notes", [
    { after_tool_use_id: "toolu_1", text: "first note", extra: true },
    { after_tool_use_id: "", text: "no anchor" },
    { after_tool_use_id: "toolu_2", text: 7 },
    { after_tool_use_id: "toolu_3", text: "second note" },
  ]);
  const handle = accessor()("ses_notes");
  const listed = handle.turn_notes();
  assert.deepEqual(listed, [
    { after_tool_use_id: "toolu_1", text: "first note" },
    { after_tool_use_id: "toolu_3", text: "second note" },
  ]);
  listed[0].text = "changed by a caller";
  assert.equal(handle.turn_notes()[0].text, "first note", "a caller's edit never reaches the next list");
  assert.deepEqual(accessor()("ses_other").turn_notes(), [], "another session has none");
  // An accessor a later plugin instance installed reads the same notes.
  installRouting(async () => ({}));
  assert.equal(accessor()("ses_notes").turn_notes().length, 2);
  // A later answer listing none, or no list at all, clears them.
  rememberTurnNotes("ses_notes", []);
  assert.deepEqual(handle.turn_notes(), []);
  rememberTurnNotes("ses_notes", [{ after_tool_use_id: "toolu_1", text: "first note" }]);
  rememberTurnNotes("ses_notes", undefined);
  assert.deepEqual(handle.turn_notes(), []);
});

test("turn-note reports go to the module like any other report", async () => {
  const bodies = [];
  installRouting(async (_path, body) => { bodies.push(body); return {}; });
  const handle = accessor()("ses_reports");
  handle.report({ kind: "turn_notes_supported", model: "claude-opus-5-5", supported: true });
  handle.report({ kind: "turn_note_skipped", after_tool_use_id: "toolu_1", reason: "anchor_missing" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(bodies, [
    { session_id: "ses_reports", op: "report", sequence: 1,
      report: { kind: "turn_notes_supported", model: "claude-opus-5-5", supported: true } },
    { session_id: "ses_reports", op: "report", sequence: 2,
      report: { kind: "turn_note_skipped", after_tool_use_id: "toolu_1", reason: "anchor_missing" } },
  ]);
});
