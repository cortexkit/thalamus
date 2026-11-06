import assert from "node:assert/strict";
import { test } from "node:test";
import type { RoutingAccessor } from "../routing.ts";
import { installRouting, MAX_DEADLINE_MS, rememberTurnNotes } from "../routing.ts";
import type { ModuleCall } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Recorded } from "./fakes.ts";

const accessor = () => (globalThis as { [key: symbol]: unknown })[Symbol.for("cortexkit.routing")] as RoutingAccessor;
// The routing handle for `sessionId`, which a non-empty id always gets.
const handleFor = (sessionId: string) => accessor()(sessionId)!;

test("an account request goes to the module for its session, and a valid choice comes back", async () => {
  const calls: (Recorded & { ms?: number })[] = [];
  installRouting(fake<ModuleCall>(async (path: string, body: Record<string, unknown>, ms?: number) => {
    calls.push({ path, body, ms });
    return { choice: { account_id: "acct_1", credential_id: "cred_1" } };
  }));
  const handle = handleFor("ses_a");
  const choice = await handle.accountFor({ provider: "anthropic", modelId: "claude-opus-5-5", hold_wait_max_s: 30 });
  assert.deepEqual(choice, { account_id: "acct_1", credential_id: "cred_1" });
  assert.deepEqual(calls, [{
    path: "/oc2/routing",
    body: { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "claude-opus-5-5", hold_wait_max_s: 30 },
    ms: MAX_DEADLINE_MS,
  }]);
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 50_000 });
  assert.equal(calls[1]!.ms, MAX_DEADLINE_MS, "no call waits past the cap");
});

test("a malformed answer or a failed call leaves the plugin's own choice", async () => {
  installRouting(fake<ModuleCall>(async () => ({ choice: { account_id: 7 } })));
  assert.equal(await handleFor("ses_a").accountFor({ provider: "anthropic", modelId: "m" }), null);
  installRouting(fake<ModuleCall>(async () => { throw new Error("module down"); }));
  assert.equal(await handleFor("ses_a").accountFor({ provider: "anthropic", modelId: "m" }), null);
  assert.equal(accessor()(""), null);
});

test("reports are numbered per session in the order they were made", async () => {
  const bodies: Record<string, unknown>[] = [];
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => { bodies.push(body); return {}; }));
  const a = handleFor("ses_a");
  const b = handleFor("ses_b");
  a.report({ outcome: "ok" });
  b.report({ outcome: "ok" });
  a.report({ outcome: "rate_limited" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(bodies.map(({ session_id, sequence }) => [session_id, sequence]), [["ses_a", 1], ["ses_b", 1], ["ses_a", 2]]);
});

test("turn notes are listed for their session in landing order, as fresh copies", () => {
  installRouting(fake<ModuleCall>(async () => ({})));
  rememberTurnNotes("ses_notes", [
    { after_tool_use_id: "toolu_1", text: "first note", extra: true },
    { after_tool_use_id: "", text: "no anchor" },
    { after_tool_use_id: "toolu_2", text: 7 },
    { after_tool_use_id: "toolu_3", text: "second note" },
  ]);
  const handle = handleFor("ses_notes");
  const listed = handle.turn_notes();
  assert.deepEqual(listed, [
    { after_tool_use_id: "toolu_1", text: "first note" },
    { after_tool_use_id: "toolu_3", text: "second note" },
  ]);
  listed[0]!.text = "changed by a caller";
  assert.equal(handle.turn_notes()[0]!.text, "first note", "a caller's edit never reaches the next list");
  assert.deepEqual(handleFor("ses_other").turn_notes(), [], "another session has none");
  // An accessor a later plugin instance installed reads the same notes.
  installRouting(fake<ModuleCall>(async () => ({})));
  assert.equal(handleFor("ses_notes").turn_notes().length, 2);
  // A later answer listing none, or no list at all, clears them.
  rememberTurnNotes("ses_notes", []);
  assert.deepEqual(handle.turn_notes(), []);
  rememberTurnNotes("ses_notes", [{ after_tool_use_id: "toolu_1", text: "first note" }]);
  rememberTurnNotes("ses_notes", undefined);
  assert.deepEqual(handle.turn_notes(), []);
});

test("turn-note reports go to the module like any other report", async () => {
  const bodies: Record<string, unknown>[] = [];
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => { bodies.push(body); return {}; }));
  const handle = handleFor("ses_reports");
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
