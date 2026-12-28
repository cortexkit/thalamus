import assert from "node:assert/strict";
import test from "node:test";
import { createHeadConnector } from "../head/connect.ts";
import { installRouting, MAX_DEADLINE_MS, registerFailureReports, validOutputCap, validTurnNotes } from "../head/routing.ts";
import type { ExtensionAPI } from "../host.ts";
import { createPlanNotes } from "../head/plan-notes.ts";
import { clearChosenTier, tierPayload } from "../head/service-tier.ts";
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

test("an empty paid key cannot fall back to a fresh admission on an older module", async () => {
  const choice = { account_id: "b", credential_id: "key-b", admission_id: "original", continued_from: "wrong" };
  const r = rig(() => ({ choice }));
  const handle = routing("attached")!;
  assert.equal(handle.account_continue_billing, true);
  const ask = { provider: "deepseek", modelId: "model", step: "main", refusals: true,
    account_continue_billing: true as const, after: "first", request_id: "next", mode: "continue",
    exhausted: { limit_window: "billing_exhausted", admission_id: "original", account: "a", credential_id: "key-a",
      uncharged: true, before_output: true, status: 402, provider_code: "billing_exhausted" } };
  assert.equal(await handle.accountFor({ ...ask, step: "side" }), null);
  assert.equal(await handle.accountFor({ ...ask, after: "" }), null);
  assert.equal(r.requests.length, 0);
  assert.equal(await handle.accountFor(ask), null);
  const body = r.requests[0]!.payload;
  assert.equal(body.op, "continue_billing");
  assert.equal(body.account_continue_billing, true);
  assert.deepEqual(body.exhausted, ask.exhausted);
  choice.continued_from = "original";
  assert.deepEqual(await handle.accountFor(ask), choice);
  choice.credential_id = "key-a";
  assert.equal(await handle.accountFor(ask), null);
});

test("an_attached_head_relays_account_for_and_returns_routings_choice", async () => {
  const r = rig(() => ({ choice: { account_id: "acct-1", credential_id: "cred-1" } }));
  const handle = routing("attached")!;
  assert.deepEqual(await handle.accountFor({ provider: "anthropic", modelId: "claude-opus-5-5" }),
    { account_id: "acct-1", credential_id: "cred-1" });
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "claude-opus-5-5", deadline_ms: MAX_DEADLINE_MS });
  assert.equal(r.requests[0].deadline, MAX_DEADLINE_MS);
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 300 });
  assert.equal(r.requests[1].deadline, 300, "a shorter caller deadline is honoured");
  assert.equal(r.requests[1].payload.deadline_ms, 300, "the module is told the caller's deadline");
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 60_000 });
  assert.equal(r.requests[2].deadline, MAX_DEADLINE_MS, "no call waits past the cap");
});

test("the_paid_credits_capability_choice_and_bill_pass_through_without_marking_an_older_plugin", async () => {
  const r = rig((body) => ({ choice: { account_id: "plan",
    ...(body.op === "account_for" && body.paid_credits === true ? { paid_credits: true } : {}) } }));
  const handle = routing("attached")!;
  assert.deepEqual(await handle.accountFor({ paid_credits: true }), { account_id: "plan", paid_credits: true });
  handle.report({ kind: "billing", paid_credits: true });
  assert.deepEqual(await handle.accountFor({}), { account_id: "plan" });
  handle.report({ kind: "billing" });
  assert.equal(r.requests[0]!.payload.paid_credits, true);
  assert.deepEqual(r.requests[1]!.payload.report, { kind: "billing", paid_credits: true });
  assert.equal(Object.hasOwn(r.requests[2]!.payload, "paid_credits"), false);
  assert.deepEqual(r.requests[3]!.payload.report, { kind: "billing" });
});

test("the_level_routing_chose_with_the_account_reaches_the_request_of_each_provider_that_has_one", async () => {
  const choice = { account_id: "acct-1", credential_id: "cred-1" };
  rig(() => ({ choice, service_tier_chosen: "fast" }));
  for (const [provider, api, level] of [
    ["openai", "openai-codex-responses", { service_tier: "priority" }],
    ["openai-platform", "openai-responses", { service_tier: "priority" }],
    ["anthropic-platform", "anthropic-messages", { speed: "fast" }],
    ["anthropic", "anthropic-messages", undefined],
  ] as const) {
    clearChosenTier("attached");
    assert.deepEqual(await routing("attached")!.accountFor({ provider, modelId: "m" }), choice);
    assert.deepEqual(tierPayload("attached", { api, provider, id: "m" }, {}), level, provider);
  }
  clearChosenTier("attached");
});

test("an_account_ask_forwards_the_integer_hold_budget_independently_of_the_rpc_deadline", async () => {
  const r = rig(() => ({ choice: null }));
  const handle = routing("attached")!;
  for (const budget of [0, 7, 0.5, "7", undefined]) {
    const request = { provider: "anthropic", modelId: "m", hold_wait_max_s: budget };
    await handle.accountFor(request as Parameters<typeof handle.accountFor>[0], { deadlineMs: 300 });
    assert.deepEqual(r.requests.at(-1), {
      payload: { op: "account_for", provider: "anthropic", model: "m",
        ...(budget === 0 || budget === 7 ? { hold_wait_max_s: budget } : {}), deadline_ms: 300 },
      deadline: 300,
    });
  }
});

test("an_aborted_signal_answers_null_at_once_and_hands_back_a_choice_arriving_after_or_with_the_abort", async () => {
  let answer!: (reply: unknown) => void;
  const r = rig((payload) => (payload.op === "unused" ? {} : new Promise((resolve) => { answer = resolve; })));
  const handle = routing("attached")!;
  const choice = { choice: { account_id: "acct-1", credential_id: "cred-1" }, ask: "adm-1" };
  const settle = () => new Promise((resolve) => setImmediate(resolve));
  const last = () => r.requests.at(-1)!.payload;

  // The caller stops waiting before the module answers; the late choice goes back.
  const waiting = new AbortController();
  const asked = handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: waiting.signal });
  waiting.abort();
  assert.equal(await asked, null);
  answer(choice);
  await settle();
  assert.deepEqual(last(), { op: "unused", ask: "adm-1" });

  // The answer and the abort land together: the caller has gone, so the choice goes back.
  const racing = new AbortController();
  const raced = handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: racing.signal });
  await Promise.resolve();
  answer(choice);
  racing.abort();
  assert.equal(await raced, null);
  await settle();
  assert.deepEqual(last(), { op: "unused", ask: "adm-1" });

  // A signal already aborted asks nothing.
  const before = r.requests.length;
  assert.equal(await handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: AbortSignal.abort() }), null);
  assert.equal(r.requests.length, before);

  // A signal that never aborts changes nothing, and nothing goes back.
  const live = handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: new AbortController().signal });
  await Promise.resolve();
  answer(choice);
  assert.deepEqual(await live, choice.choice);
  await settle();
  assert.equal(r.requests.length, before + 1);
});

test("only_a_nonempty_warm_credential_hint_is_forwarded_without_changing_the_account_question", async () => {
  const r = rig(() => ({ choice: { account_id: "acct" } }));
  const handle = routing("attached")!;
  for (const hint of ["x", undefined, "", 42, null, {}]) {
    assert.deepEqual(await handle.accountFor({ provider: "anthropic", modelId: "m", refusals: true,
      ...(hint === undefined ? {} : { warm_credential: hint as string }) }), { account_id: "acct" });
    assert.deepEqual(r.requests.at(-1)!.payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true,
      ...(hint === "x" ? { warm_credential: "x" } : {}), deadline_ms: MAX_DEADLINE_MS });
  }
});

test("continuation_and_reports_forward_request_evidence_and_omit_malformed_fields", async () => {
  const refused = { code: "account_selection_final", routing_code: "account_unservable", reason: "candidates_disjoint" };
  const r = rig(() => ({ choice: null, refused }));
  const candidates = { view_digest: "digest", accounts: [{ account_id: "a", credential_id: "c" }] };
  const handle = routing("attached")!;
  const exhausted = { account: "a", credential_id: "c", limit_window: "seven_day", observed_at_ms: 1234, resets_at_ms: 5678, started_at_ms: 1200 };
  const followUp = { mode: "continue", request_id: "é".repeat(128), after: "previous", exhausted };
  const base = { provider: "anthropic", modelId: "m", candidates, refusals: true };
  assert.deepEqual(await handle.accountFor({ ...followUp, ...base }), { refused });
  const question = { op: "account_for", provider: "anthropic", model: "m", mode: "continue", candidates, refusals: true, deadline_ms: MAX_DEADLINE_MS };
  assert.deepEqual(r.requests[0].payload, { ...question, account_request_id: followUp.request_id, after: "previous", exhausted });
  const { observed_at_ms: _, ...untimed } = exhausted;
  await handle.accountFor({ ...base, ...followUp, request_id: "é".repeat(129), after: "", exhausted: { ...untimed, observed_at_ms: "1234" } });
  assert.deepEqual(r.requests[1].payload, { ...question, exhausted: untimed });
  await handle.accountFor({ ...base, mode: "continue", exhausted: [] });
  assert.deepEqual(r.requests[2].payload, question);
  const served = { outcome: "served", account_id: "a", credential_id: "c" };
  const timed = { ...served, request_id: "previous", started_at_ms: 1200, observed_at_ms: 1234 };
  handle.report(timed);
  handle.report({ ...served, request_id: 17, started_at_ms: 1.5, observed_at_ms: 0 });
  assert.deepEqual(r.requests[3].payload, { op: "report", sequence: 1, report: timed });
  assert.deepEqual(r.requests[4].payload, { op: "report", sequence: 2, report: served });
});

test("a_refusal_names_the_limit_that_is_used_up_and_a_malformed_name_is_left_out", async () => {
  const refused = { code: "account_limit_exhausted", routing_code: "account_pool_exhausted" };
  for (const [limit_window, told] of [["credit", { limit_window: "credit" }], ["Used up!", {}], [7, {}]] as const) {
    rig(() => ({ choice: null, refused: { ...refused, limit_window } }));
    assert.deepEqual(await routing("attached")!.accountFor({ provider: "openai-platform", modelId: "m", refusals: true }),
      { refused: { ...refused, ...told } });
  }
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
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true, deadline_ms: MAX_DEADLINE_MS });
  // The same answer to a plugin that didn't ask reads as no account, and the question
  // carries no flag.
  assert.equal(await handle.accountFor(request), null);
  assert.deepEqual(r.requests[1].payload, { op: "account_for", provider: "anthropic", model: "m", deadline_ms: MAX_DEADLINE_MS });
  // Only exactly `true` asks.
  assert.equal(await handle.accountFor({ ...request, refusals: 1 as unknown as boolean }), null);
  assert.deepEqual(r.requests[2].payload, { op: "account_for", provider: "anthropic", model: "m", deadline_ms: MAX_DEADLINE_MS });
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

test("a_plugin_that_waits_out_a_capacity_cap_says_so_and_is_told_when_to_ask_again", async () => {
  const refused = { code: "concurrency_full", routing_code: "no_route", resets_at_ms: 1_800_000_060_000 };
  const r = rig(() => ({ choice: null, refused }));
  const handle = routing("attached")!;
  const request = { provider: "anthropic", modelId: "m", refusals: true };
  assert.deepEqual(await handle.accountFor({ ...request, waits_for_capacity: true, request_id: "req_1" } as typeof request), { refused });
  // The request ID supplied by the plugin is for matching reports, not transport or routing.
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true, waits_for_capacity: true, account_request_id: "req_1", deadline_ms: MAX_DEADLINE_MS });
  // Only exactly `true` says the plugin waits.
  await handle.accountFor({ ...request, waits_for_capacity: "yes" as unknown as boolean } as typeof request);
  assert.deepEqual(r.requests[1].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true, deadline_ms: MAX_DEADLINE_MS });
});

test("a_plugin_that_waits_for_an_answer_says_so_and_is_told_when_to_ask_again", async () => {
  const refused = { code: "account_selection_refused", routing_code: "account_selection_unavailable", retry_after_secs: 2 };
  const r = rig(() => ({ choice: null, refused }));
  const handle = routing("attached")!;
  const request = { provider: "anthropic", modelId: "m", refusals: true, waits_for_selection: true };
  assert.deepEqual(await handle.accountFor(request, { deadlineMs: 1500 }), { refused });
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true, waits_for_selection: true, deadline_ms: 1500 });
  // The flag means nothing without `refusals: true`, and only exactly `true` says so.
  await handle.accountFor({ ...request, refusals: false });
  assert.deepEqual(r.requests[1].payload, { op: "account_for", provider: "anthropic", model: "m", deadline_ms: MAX_DEADLINE_MS });
  await handle.accountFor({ ...request, waits_for_selection: "yes" as unknown as boolean });
  assert.deepEqual(r.requests[2].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true, deadline_ms: MAX_DEADLINE_MS });
});

test("a_main_step_is_marked_for_its_spending_check_and_a_stopped_step_comes_back_as_final", async () => {
  const refused = { code: "account_selection_final", routing_code: "spend_limit" };
  const r = rig(() => ({ choice: null, refused }));
  const handle = routing("attached")!;
  const request = { provider: "anthropic", modelId: "m", refusals: true, step: "main" };
  assert.deepEqual(await handle.accountFor(request, { deadlineMs: 1500 }), { refused });
  assert.deepEqual(r.requests[0].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true, step: "main", deadline_ms: 1500 });
  // The mark is ignored without `refusals: true`, and only the exact value "main" counts.
  await handle.accountFor({ ...request, refusals: false });
  assert.deepEqual(r.requests[1].payload, { op: "account_for", provider: "anthropic", model: "m", deadline_ms: MAX_DEADLINE_MS });
  await handle.accountFor({ ...request, step: "summary" });
  assert.deepEqual(r.requests[2].payload, { op: "account_for", provider: "anthropic", model: "m", refusals: true, deadline_ms: MAX_DEADLINE_MS });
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

test("tool_wait_names_the_oldest_running_plan_tool_call_and_null_for_none_a_detached_head_or_a_fork", () => {
  let wait: { since: number } | null = null;
  let current: Pick<HeadSession, "connection"> | undefined = { connection: fake<HeadSession["connection"]>({ async routing() { return {}; } }) };
  installRouting({
    session: (id) => (id === "attached" ? current : undefined),
    toolWait: (id) => (id === "attached" ? wait : null),
    fork: (id) => (id === "pi-fork" ? { head: "attached", connection: current!.connection, turnNotes: [] } : undefined),
  });
  const handle = routing("attached")!;
  assert.equal(handle.tool_wait(), null, "no call runs");
  wait = { since: 1_000 };
  const read = handle.tool_wait()!;
  assert.deepEqual(read, { since: 1_000 });
  read.since = 0;
  assert.deepEqual(handle.tool_wait(), { since: 1_000 }, "a caller's edit never reaches the next read");
  assert.equal(routing("pi-fork")!.tool_wait(), null, "a fork warms nothing of the head's");
  current = undefined;
  assert.equal(handle.tool_wait(), null, "a detached head answers none");
});

// Through the real connector: a holder that answers every account request `503
// recovering` (no module instance attached) makes the connector wait out an outage for
// most routes. An account choice sits in front of the provider request, so its deadline
// bounds the whole choice, retries included, and it answers `null` within it.
test("an_account_choice_during_an_outage_ends_within_its_deadline", async (t) => {
  let clock = 0;
  let attempts = 0;
  const connection = createHeadConnector({
    link: { origin: "http://127.0.0.1:1", token: "b".repeat(64) },
    fetchImpl: async (url, init) => {
      const body = JSON.parse(String(init?.body));
      if (String(url).endsWith("/pi/open")) {
        return Response.json({ protocol_version: 4, request_id: body.request_id, lineage: "head-lineage", first_ordinal: 0,
          session_token: "a".repeat(64) });
      }
      attempts += 1;
      return Response.json({ error: "recovering" }, { status: 503 });
    },
    now: () => clock,
    sleep: async (ms) => { clock += ms; },
  });
  t.after(() => connection.close());
  await connection.open(fake({ session_id: "attached", session_file: "/p/s.jsonl", cwd: "/p", pi_version: "1.6.0", model: null }));
  installRouting({ session: (id) => (id === "attached" ? { connection } : undefined) });
  const started = clock;
  const choice = await routing("attached")!.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 2_000 });
  assert.equal(choice, null);
  assert(clock - started <= 2_000, `the account choice waited ${clock - started} ms on a 2000 ms deadline over ${attempts} attempts`);
  assert(attempts >= 1);
});

// A module instance that doesn't know the session answers the account request 401, and
// the reopen it asks for hangs in an outage: the choice still ends within its deadline,
// and the reopen goes on for the routes that wait it out.
test("an_account_choice_that_needs_a_reopen_ends_within_its_deadline", async (t) => {
  let opens = 0;
  const connection = createHeadConnector({
    link: { origin: "http://127.0.0.1:1", token: "b".repeat(64) },
    attachDeadlineMs: 3_000,
    fetchImpl: async (url, init) => {
      const body = JSON.parse(String(init?.body));
      if (String(url).endsWith("/pi/open")) {
        opens += 1;
        if (opens === 1) {
          return Response.json({ protocol_version: 4, request_id: body.request_id, lineage: "head-lineage", first_ordinal: 0,
            session_token: "a".repeat(64) });
        }
        // The reopen gets no answer until its own deadline aborts it.
        return new Promise<Response>((_, reject) => init?.signal?.addEventListener("abort", () => reject(new Error("aborted"))));
      }
      return Response.json({}, { status: 401 });
    },
  });
  t.after(() => connection.close());
  await connection.open(fake({ session_id: "attached", session_file: "/p/s.jsonl", cwd: "/p", pi_version: "1.6.0", model: null }));
  installRouting({ session: (id) => (id === "attached" ? { connection } : undefined) });
  const started = performance.now();
  const choice = await routing("attached")!.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 500 });
  const waited = performance.now() - started;
  assert.equal(choice, null);
  assert.equal(opens, 2, "the account request asked for a reopen");
  assert(waited < 1_500, `the account choice waited ${Math.round(waited)} ms on a 500 ms deadline`);
});

// A session's plan notes as the step keeps them: the note after entry `u1` (a user
// message stored at 1_700_000_000_123) and the one after `u2`.
function heldPlanNotes() {
  const notes = createPlanNotes();
  const entries: Record<string, unknown> = {
    u1: { type: "message", message: { role: "user", timestamp: 1_700_000_000_123 } },
    u2: { type: "message", message: { role: "user", timestamp: 1_700_000_000_456 } },
  };
  notes.answered([{ after: "u1", texts: ["one", "two"] }, { after: "u2", texts: ["three"] }],
    { getEntry: (id: string) => entries[id] } as never);
  return notes;
}

test("plan_notes_lists_the_sessions_notes_by_anchor_timestamp_as_fresh_copies_until_the_head_detaches", () => {
  const notes = heldPlanNotes();
  let current: Pick<HeadSession, "connection"> | undefined = { connection: fake<HeadSession["connection"]>({ async routing() { return {}; } }) };
  installRouting({ session: (id) => (id === "attached" ? current : undefined), planNotes: (id) => (id === "attached" ? notes : undefined) });
  const handle = routing("attached")!;
  const listed = handle.plan_notes();
  assert.deepEqual(listed, [
    { after_user_timestamp: 1_700_000_000_123, texts: ["one", "two"] },
    { after_user_timestamp: 1_700_000_000_456, texts: ["three"] },
  ]);
  listed[0]!.texts.push("changed by a caller");
  assert.deepEqual(handle.plan_notes()[0]!.texts, ["one", "two"], "a caller's edit never reaches the next list");
  current = undefined;
  assert.deepEqual(handle.plan_notes(), [], "a detached head lists none");
});

test("an_unanchored_plan_note_is_reported_under_the_entry_it_follows_and_other_plan_reports_go_as_they_are", async () => {
  const notes = heldPlanNotes();
  const requests: RoutingBody[] = [];
  const connection = fake<HeadSession["connection"]>({ async routing(body: RoutingBody) { requests.push(body); return {}; } });
  installRouting({ session: (id) => (id === "attached" ? { connection } : undefined), planNotes: (id) => (id === "attached" ? notes : undefined) });
  const handle = routing("attached")!;
  handle.report({ kind: "plan_notes_supported", model: "claude-opus-5-5", supported: true });
  handle.report({ kind: "plan_note_unanchored", after_user_timestamp: 1_700_000_000_456 });
  // No held note has this timestamp, so there is nothing to tell the module.
  handle.report({ kind: "plan_note_unanchored", after_user_timestamp: 42 });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(requests.map((body) => (body as { report?: unknown }).report), [
    { kind: "plan_notes_supported", model: "claude-opus-5-5", supported: true },
    { kind: "plan_note_unanchored", after: "u2" },
  ]);
});

test("a_fork_handle_lists_its_base_requests_plan_notes_and_reports_none_unanchored", async () => {
  const requests: RoutingBody[] = [];
  const connection = fake<HeadSession["connection"]>({ async routing(body: RoutingBody) { requests.push(body); return {}; } });
  const planNotes = [{ after: "u1", after_user_timestamp: 7, texts: ["base"] }];
  const route = { head: "attached", connection, turnNotes: [], planNotes };
  installRouting({ session: () => undefined, fork: (id) => (id === "pi-fork" ? route : undefined) });
  const handle = routing("pi-fork")!;
  assert.deepEqual(handle.plan_notes(), [{ after_user_timestamp: 7, texts: ["base"] }]);
  handle.report({ kind: "plan_note_unanchored", after_user_timestamp: 7 });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(requests.length, 0, "the fork's request isn't the head's, so the head's note isn't lost");
});

test("the_keeper_holds_the_notes_whose_anchor_is_a_stored_user_message_and_drops_those_a_request_leaves_out", () => {
  const notes = createPlanNotes();
  const entries: Record<string, unknown> = {
    u1: { type: "message", message: { role: "user", timestamp: 100 } },
    a1: { type: "message", message: { role: "assistant", timestamp: 200 } },
    u2: { type: "message", message: { role: "user" } },
  };
  const unmapped = notes.answered(
    [{ after: "u1", texts: ["kept"] }, { after: "a1", texts: ["x"] }, { after: "u2", texts: ["y"] }, { after: "gone", texts: ["z"] },
      { after: "", texts: [] }, { after: "u1", texts: [1] }, null],
    { getEntry: (id: string) => entries[id] } as never);
  assert.deepEqual(unmapped, ["a1", "u2", "gone"], "an anchor that names no stored user message with a timestamp is lost");
  assert.deepEqual(notes.held(), [{ after: "u1", after_user_timestamp: 100, texts: ["kept"] }]);
  assert.equal(notes.anchorOf(100), "u1");
  assert.deepEqual(notes.missing([{ role: "user", timestamp: 100 } as never]), [], "a request carrying the anchor keeps the note");
  assert.deepEqual(notes.missing([{ role: "assistant", timestamp: 100 } as never]), ["u1"]);
  assert.deepEqual(notes.held(), [], "a note whose anchor a request left out is no longer held");
  notes.answered(undefined, { getEntry: () => undefined } as never);
  assert.deepEqual(notes.held(), [], "an answer listing none holds none");
});

test("max_output_tokens_answers_the_runs_cap_and_null_for_none_a_detached_head_or_a_fork", () => {
  assert.equal(validOutputCap({ max_output_tokens: 4096 }), 4096);
  for (const bad of [undefined, null, {}, { max_output_tokens: 0 }, { max_output_tokens: -1 }, { max_output_tokens: 1.5 }, { max_output_tokens: "4096" }]) {
    assert.equal(validOutputCap(bad), null, JSON.stringify(bad));
  }
  let current: Pick<HeadSession, "connection"> | undefined = { connection: fake<HeadSession["connection"]>({ async routing() { return {}; } }) };
  let cap: number | undefined = 2048;
  const connection = fake<HeadSession["connection"]>({ async routing() { return {}; } });
  const route = { head: "attached", connection, turnNotes: [] };
  installRouting({
    session: (id) => (id === "attached" ? current : undefined),
    outputCap: (id) => (id === "attached" ? cap : undefined),
    fork: (id) => (id === "pi-fork" ? route : undefined),
  });
  const handle = routing("attached")!;
  assert.equal(handle.max_output_tokens(), 2048);
  cap = undefined;
  assert.equal(handle.max_output_tokens(), null, "a run with no cap answers null");
  assert.equal(routing("pi-fork")!.max_output_tokens(), null, "a fork runs no run of the head's");
  cap = 2048;
  current = undefined;
  assert.equal(handle.max_output_tokens(), null, "a detached head answers null");
});

// The module reads a failed reply from Pi's session file, and what the failure means from the
// report. The report has to be there first, or a used-up plan looks like any other failure.
test("a_failed_reply_is_stored_only_after_the_reports_made_before_it", async () => {
  let taken!: () => void;
  rig(() => new Promise((resolve) => { taken = () => resolve({}); }));
  let ended!: (event: unknown, ctx: unknown) => Promise<undefined>;
  registerFailureReports(fake<ExtensionAPI>({ on: (_event: string, handler: typeof ended) => { ended = handler; } }));
  const ctx = { sessionManager: { getSessionId: () => "attached" } };
  const settle = () => new Promise((resolve) => setImmediate(resolve));
  const store = (stopReason: string) => {
    const seen = { stored: false };
    void ended({ message: { role: "assistant", stopReason } }, ctx).then(() => { seen.stored = true; });
    return seen;
  };
  routing("attached")!.report({ outcome: "exhausted" });
  const failed = store("error");
  const whole = store("stop");
  await settle();
  assert.deepEqual([failed.stored, whole.stored], [false, true]);
  taken();
  await settle();
  assert.equal(failed.stored, true);
});
