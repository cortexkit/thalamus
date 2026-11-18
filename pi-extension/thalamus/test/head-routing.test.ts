import assert from "node:assert/strict";
import test from "node:test";
import { installRouting, MAX_DEADLINE_MS, validTurnNotes } from "../head/routing.ts";
import type { RoutingAccessor } from "../head/routing.ts";
import type { HeadSession } from "../head/bootstrap.ts";
import type { RoutingBody, TurnNote } from "../wire.ts";
import { fake } from "./fakes.ts";

const key = Symbol.for("cortexkit.routing");
// The accessor installRouting puts on the process, called as an auth plugin calls it.
const routing = (sessionId: string) => (globalThis as { [key]?: RoutingAccessor })[key]!(sessionId);

// One attached head whose connection answers each routing request with `answer`, whose
// live turn notes are `notes`, and whose run's cache policy is what `cache()` answers.
function rig(answer: (payload: RoutingBody) => unknown, notes: TurnNote[] = [], cache: () => unknown = () => undefined) {
  const requests: { payload: RoutingBody & { [field: string]: unknown }; deadline: number }[] = [];
  let current: Pick<HeadSession, "connection"> | undefined = {
    connection: fake<HeadSession["connection"]>({
      async routing(payload: RoutingBody, deadline: number) {
        requests.push({ payload, deadline });
        return answer(payload);
      },
    }),
  };
  // A fresh wrapper per lookup, as the bootstrap's `session(id)` returns.
  installRouting({
    session: (id) => (id === "attached" && current ? { ...current } : undefined),
    turnNotes: (id) => (id === "attached" ? notes : []),
    cache: (id) => (id === "attached" ? cache() : undefined),
  });
  return { requests, detach: () => { current = undefined; } };
}

test("an_attached_head_relays_account_for_and_returns_routings_choice", async () => {
  const r = rig(() => ({ choice: { account_id: "acct-1", credential_id: "cred-1" } }));
  const handle = routing("attached")!;
  assert.deepEqual(await handle.accountFor({ provider: "anthropic", modelId: "claude-opus-5-5" }),
    { account_id: "acct-1", credential_id: "cred-1" });
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "claude-opus-5-5" });
  assert.equal(r.requests[0].deadline, MAX_DEADLINE_MS);
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 300 });
  assert.equal(r.requests[1].deadline, 300, "a shorter caller deadline is honoured");
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 60_000 });
  assert.equal(r.requests[2].deadline, MAX_DEADLINE_MS, "no call waits past the cap");
});

test("only_a_nonempty_warm_credential_hint_is_forwarded_without_changing_the_account_question", async () => {
  const r = rig(() => ({ choice: { account_id: "acct" } }));
  const handle = routing("attached")!;
  for (const hint of ["x", undefined, "", 42, null, {}]) {
    assert.deepEqual(await handle.accountFor({ provider: "anthropic", modelId: "m", refusals: true,
      ...(hint === undefined ? {} : { warmCredentialId: hint as string }) }), { account_id: "acct" });
    assert.deepEqual(r.requests.at(-1)!.payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true,
      ...(hint === "x" ? { warm_credential: "x" } : {}) });
  }
});

test("a_continuation_relays_candidates_as_a_plain_account_question", async () => {
  const refused = { code: "account_selection_final", routing_code: "account_unservable", reason: "candidates_disjoint" };
  const r = rig(() => ({ choice: null, refused }));
  const candidates = { view_digest: "digest", accounts: [{ account_id: "a", credential_id: "c" }] };
  const followUp = { mode: "continue", request_id: "selection", exhausted: { limit_window: "signed_out" } };
  assert.deepEqual(await routing("attached")!.accountFor({ ...followUp, provider: "anthropic", modelId: "m", candidates, refusals: true }), { refused });
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "m", candidates, refusals: true });
});

test("an_attached_head_relays_a_backoff_report_verbatim", () => {
  const r = rig(() => ({}));
  const report = { kind: "transient_backoff", account_id: "a", credential_id: "c", retry_at_ms: 1_900_000_000_000, provider_code: "TryAgain" };
  routing("attached")!.report(report);
  assert.deepEqual(r.requests[0].payload, { op: "report", sequence: 1, report });
});

test("a_plugin_that_asks_for_refusals_is_told_of_one_and_no_other_plugin_is", async () => {
  let answer: unknown = { choice: null, refused: { code: "account_selection_refused", routing_code: "account_selection_unavailable", retry_after_secs: 30, extra: "dropped" } };
  const r = rig(() => answer);
  const handle = routing("attached")!;
  const request = { provider: "anthropic", modelId: "m" };
  assert.deepEqual(await handle.accountFor({ ...request, refusals: true }), {
    refused: { code: "account_selection_refused", routing_code: "account_selection_unavailable", retry_after_secs: 30 },
  });
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true });
  // The same answer to a plugin that didn't ask reads as no account, and the question
  // carries no flag.
  assert.equal(await handle.accountFor(request), null);
  assert.deepEqual(r.requests[1].payload, { op: "account_for", provider: "anthropic", model: "m" });
  // Only exactly `true` asks.
  assert.equal(await handle.accountFor({ ...request, refusals: 1 as unknown as boolean }), null);
  assert.deepEqual(r.requests[2].payload, { op: "account_for", provider: "anthropic", model: "m" });
  // A code outside the contract's three tells the plugin nothing; an account wins over a
  // refusal beside it; routing that wasn't reached is null.
  answer = { choice: null, refused: { code: "account_hold" } };
  assert.equal(await handle.accountFor({ ...request, refusals: true }), null);
  answer = { choice: { account_id: "acct-1" }, refused: { code: "account_selection_final" } };
  assert.deepEqual(await handle.accountFor({ ...request, refusals: true }), { account_id: "acct-1" });
  answer = { choice: null };
  assert.equal(await handle.accountFor({ ...request, refusals: true }), null);
  // A head that detached while the module answered tells the plugin nothing.
  answer = { choice: null, refused: { code: "account_selection_final" } };
  r.detach();
  assert.equal(await handle.accountFor({ ...request, refusals: true }), null);
});

test("an_unattached_session_gets_no_handle_and_a_bad_or_failed_answer_is_null", async () => {
  rig(() => ({ choice: { account_id: 7 } }));
  assert.equal(routing("elsewhere"), null);
  assert.equal(await routing("attached")!.accountFor({ provider: "anthropic", modelId: "m" }), null);
  rig(() => { throw new Error("module down"); });
  assert.equal(await routing("attached")!.accountFor({ provider: "anthropic", modelId: "m" }), null);
  rig(() => ({ choice: null }));
  assert.equal(await routing("attached")!.accountFor({ provider: "anthropic", modelId: "m" }), null);
});

test("a_detached_head_answers_nothing_through_a_handle_taken_earlier", async () => {
  const r = rig(() => ({ choice: { account_id: "acct-1" } }));
  const handle = routing("attached")!;
  r.detach();
  assert.equal(await handle.accountFor({ provider: "anthropic", modelId: "m" }), null);
  handle.report({ outcome: "served" });
  assert.equal(r.requests.length, 0, "nothing reached the module after the head detached");
});

test("a fork routing handle cannot join a successor on the same head connection", async () => {
  const requests: RoutingBody[] = [];
  let answerOld!: (answer: unknown) => void;
  const connection = fake<HeadSession["connection"]>({
    async routing(body: RoutingBody) {
      requests.push(body);
      return body.run_id === "first" ? new Promise((resolve) => { answerOld = resolve; }) : { choice: { account_id: "second-account" } };
    },
  });
  let route = { head: "attached", connection, turnNotes: [], runId: "first" };
  installRouting({ session: () => undefined, fork: (id) => id === "pi-fork-same" ? route : undefined });
  const first = routing("pi-fork-same")!;
  const request = { provider: "anthropic", modelId: "m", refusals: true };
  const awaitingFirst = first.accountFor(request);
  assert.equal(requests[0]?.run_id, "first");
  route = { ...route, runId: "second" };
  answerOld({ choice: { account_id: "first-account" } });
  const refusal = { refused: { code: "account_selection_refused", routing_code: "fork_not_asking" } };
  assert.deepEqual(await awaitingFirst, refusal);
  assert.deepEqual(await first.accountFor(request), refusal);
  first.report({ outcome: "late" });
  assert.equal(requests.length, 1, "the old handle cannot send on the successor");
  assert.deepEqual(await routing("pi-fork-same")!.accountFor(request), { account_id: "second-account" });
  assert.equal(requests[1]?.run_id, "second");
});

test("reports_go_out_in_order_and_never_throw", async () => {
  const r = rig(() => { throw new Error("module down"); });
  const handle = routing("attached")!;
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
  const handle = routing("attached")!;
  const listed = handle.turn_notes();
  assert.deepEqual(listed, notes);
  listed[0]!.text = "changed by a caller";
  assert.equal(handle.turn_notes()[0]!.text, "first note", "a caller's edit never reaches the next list");
  r.detach();
  assert.deepEqual(handle.turn_notes(), [], "a detached head lists none");
});

test("turn_note_reports_go_to_the_module_like_any_other_report", async () => {
  const r = rig(() => ({}));
  const handle = routing("attached")!;
  handle.report({ kind: "turn_notes_supported", model: "claude-opus-5-5", supported: true });
  handle.report({ kind: "turn_note_skipped", after_tool_use_id: "toolu_1", reason: "before_user_message" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(r.requests.map((q) => q.payload), [
    { op: "report", sequence: 1, report: { kind: "turn_notes_supported", model: "claude-opus-5-5", supported: true } },
    { op: "report", sequence: 2, report: { kind: "turn_note_skipped", after_tool_use_id: "toolu_1", reason: "before_user_message" } },
  ]);
});

test("cache_answers_the_runs_policy_as_a_fresh_copy_and_null_otherwise", () => {
  let policy: unknown = { ttl: "long", keep_warm: "hours", hours: { from: "22:00", to: "06:00", tz: "Etc/UTC" }, extra: 1 };
  const r = rig(() => ({}), [], () => policy);
  const handle = routing("attached")!;
  const read = handle.cache()!;
  assert.deepEqual(read, { ttl: "long", keep_warm: "hours", hours: { from: "22:00", to: "06:00", tz: "Etc/UTC" } },
    "only the policy's own members");
  read.hours!.tz = "changed by a caller";
  assert.equal(handle.cache()!.hours!.tz, "Etc/UTC", "a caller's edit never reaches the next read");
  policy = { keep_warm: "off" };
  assert.deepEqual(handle.cache(), { keep_warm: "off" }, "the newest policy, read at each call");
  for (const bad of [undefined, null, "long", [], { ttl: 5 }, { keep_warm: "hours", hours: { from: "22:00" } }]) {
    policy = bad;
    assert.equal(handle.cache(), null, `${JSON.stringify(bad)} is no policy`);
  }
  policy = { keep_warm: "auto" };
  r.detach();
  assert.equal(handle.cache(), null, "a detached head answers none");
});
