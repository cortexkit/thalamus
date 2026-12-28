import assert from "node:assert/strict";
import { test } from "node:test";
import type { RoutingAccessor } from "../routing.ts";
import { installRouting, MAX_DEADLINE_MS, rememberCache, rememberTurnNotes, reportsTaken, toolCallStarted } from "../routing.ts";
import { createSends } from "../sends.ts";
import type { ModuleCall } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Recorded } from "./fakes.ts";

const accessor = () => (globalThis as { [key: symbol]: unknown })[Symbol.for("cortexkit.routing")] as RoutingAccessor;
// The routing handle for `sessionId`, which a non-empty id always gets.
const handleFor = (sessionId: string) => accessor()(sessionId)!;

test("an empty paid key cannot fall back to a fresh admission on an older module", async () => {
  const choice = { account_id: "b", credential_id: "key-b", admission_id: "original", continued_from: "wrong" };
  const calls: Recorded[] = [];
  installRouting(fake<ModuleCall>(async (path: string, body: Record<string, unknown>) => { calls.push({ path, body }); return { choice }; }));
  const handle = handleFor("ses_paid");
  assert.equal(handle.account_continue_billing, true);
  const ask = { provider: "deepseek", modelId: "model", step: "main", refusals: true,
    account_continue_billing: true as const, after: "first", request_id: "next", mode: "continue",
    exhausted: { limit_window: "billing_exhausted", admission_id: "original", account: "a", credential_id: "key-a",
      uncharged: true, before_output: true, status: 402, provider_code: "billing_exhausted" } };
  assert.equal(await handle.accountFor({ ...ask, step: "side" }), null);
  assert.equal(await handle.accountFor({ ...ask, after: "" }), null);
  assert.equal(calls.length, 0);
  assert.equal(await handle.accountFor(ask), null);
  const body = calls[0]!.body;
  assert.equal(body.op, "continue_billing");
  assert.equal(body.account_continue_billing, true);
  assert.deepEqual(body.exhausted, ask.exhausted);
  choice.continued_from = "original";
  assert.deepEqual(await handle.accountFor(ask), choice);
  choice.credential_id = "key-a";
  assert.equal(await handle.accountFor(ask), null);
});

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
    body: { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "claude-opus-5-5", hold_wait_max_s: 30, deadline_ms: MAX_DEADLINE_MS },
    ms: MAX_DEADLINE_MS,
  }]);
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 50_000 });
  assert.equal(calls[1]!.ms, MAX_DEADLINE_MS, "no call waits past the cap");
  assert.equal(calls[1]!.body.deadline_ms, MAX_DEADLINE_MS, "the module is told the deadline the call has");
  await handle.accountFor({ provider: "anthropic", modelId: "m" }, { deadlineMs: 1500 });
  assert.equal(calls[2]!.body.deadline_ms, 1500, "the module is told a shorter caller deadline");
});

test("the paid credits capability, choice and billing report pass through without marking an older plugin", async () => {
  const calls: Recorded[] = [];
  installRouting(fake<ModuleCall>(async (path: string, body: Record<string, unknown>) => {
    calls.push({ path, body });
    return { choice: { account_id: "plan", ...(body.paid_credits === true ? { paid_credits: true } : {}) } };
  }));
  const handle = handleFor("ses_a");
  assert.deepEqual(await handle.accountFor({ paid_credits: true }), { account_id: "plan", paid_credits: true });
  handle.report({ kind: "billing", paid_credits: true });
  assert.deepEqual(await handle.accountFor({}), { account_id: "plan" });
  handle.report({ kind: "billing" });
  assert.equal(calls[0]!.body.paid_credits, true);
  assert.deepEqual(calls[1]!.body.report, { kind: "billing", paid_credits: true });
  assert.equal(Object.hasOwn(calls[2]!.body, "paid_credits"), false);
  assert.deepEqual(calls[3]!.body.report, { kind: "billing" });
});

test("an aborted signal answers null at once, and hands back a choice that arrives after or with the abort", async () => {
  let answer!: (reply: unknown) => void;
  const calls: Recorded[] = [];
  installRouting(fake<ModuleCall>((path: string, body: Record<string, unknown>) => {
    calls.push({ path, body });
    if (body.op === "unused") return Promise.resolve({});
    return new Promise((resolve) => { answer = resolve; });
  }));
  const handle = handleFor("ses_a");
  const choice = { choice: { account_id: "acct_1", credential_id: "cred_1" }, ask: "adm_1" };
  const unused = { path: "/oc2/routing", body: { session_id: "ses_a", op: "unused", ask: "adm_1" } };
  const settle = () => new Promise((resolve) => setImmediate(resolve));

  // The caller stops waiting before the module answers; the late choice goes back.
  const waiting = new AbortController();
  const asked = handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: waiting.signal });
  waiting.abort();
  assert.equal(await asked, null);
  answer(choice);
  await settle();
  assert.deepEqual(calls.at(-1), unused);

  // The answer and the abort land together: the caller has gone, so the choice goes back.
  const racing = new AbortController();
  const raced = handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: racing.signal });
  answer(choice);
  racing.abort();
  assert.equal(await raced, null);
  await settle();
  assert.deepEqual(calls.at(-1), unused);

  // A refusal that arrives late holds no account, so nothing goes back.
  const refused = new AbortController();
  const refusedAsk = handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: refused.signal });
  refused.abort();
  assert.equal(await refusedAsk, null);
  const before = calls.length;
  answer({ choice: null, refused: { code: "concurrency_full", resets_at_ms: 1 } });
  await settle();
  assert.equal(calls.length, before);

  // A signal already aborted asks nothing.
  assert.equal(await handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: AbortSignal.abort() }), null);
  assert.equal(calls.length, before);

  // A signal that never aborts changes nothing, and nothing goes back.
  const live = handle.accountFor({ provider: "anthropic", modelId: "m" }, { signal: new AbortController().signal });
  answer(choice);
  assert.deepEqual(await live, choice.choice);
  await settle();
  assert.equal(calls.length, before + 1);
});

test("a malformed answer or a failed call leaves the plugin's own choice", async () => {
  installRouting(fake<ModuleCall>(async () => ({ choice: { account_id: 7 } })));
  assert.equal(await handleFor("ses_a").accountFor({ provider: "anthropic", modelId: "m" }), null);
  installRouting(fake<ModuleCall>(async () => { throw new Error("module down"); }));
  assert.equal(await handleFor("ses_a").accountFor({ provider: "anthropic", modelId: "m" }), null);
  assert.equal(accessor()(""), null);
});

test("a continuation and its reports forward request evidence and omit malformed fields", async () => {
  const bodies: Record<string, unknown>[] = [];
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => {
    bodies.push(body);
    return { choice: null, refused: { code: "account_selection_final", routing_code: "account_unservable", reason: "candidates_disjoint" } };
  }));
  const candidates = { view_digest: "digest", accounts: [{ account_id: "a", credential_id: "c" }] };
  const handle = handleFor("ses_a");
  const exhausted = { account: "a", credential_id: "c", limit_window: "seven_day", observed_at_ms: 1234, resets_at_ms: 5678, started_at_ms: 1200 };
  const followUp = { mode: "continue", request_id: "é".repeat(128), after: "previous", exhausted };
  const base = { provider: "anthropic", modelId: "m", candidates, refusals: true };
  assert.deepEqual(await handle.accountFor({ ...followUp, ...base }), {
    refused: { code: "account_selection_final", routing_code: "account_unservable", reason: "candidates_disjoint" },
  });
  const question = { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "m", mode: "continue", candidates, refusals: true, deadline_ms: MAX_DEADLINE_MS };
  assert.deepEqual(bodies[0], { ...question, account_request_id: followUp.request_id, after: "previous", exhausted });
  const { observed_at_ms: _, ...untimed } = exhausted;
  await handle.accountFor({ ...base, ...followUp, request_id: "é".repeat(129), after: "", exhausted: { ...untimed, observed_at_ms: "1234" } });
  assert.deepEqual(bodies[1], { ...question, exhausted: untimed });
  await handle.accountFor({ ...base, mode: "continue", exhausted: [] });
  assert.deepEqual(bodies[2], question);
  const served = { outcome: "served", account_id: "a", credential_id: "c" };
  const timed = { ...served, request_id: "previous", started_at_ms: 1200, observed_at_ms: 1234 };
  handle.report(timed);
  handle.report({ ...served, request_id: 17, started_at_ms: 1.5, observed_at_ms: 0 });
  assert.deepEqual(bodies[3], { session_id: "ses_a", op: "report", sequence: 1, report: timed });
  assert.deepEqual(bodies[4], { session_id: "ses_a", op: "report", sequence: 2, report: served });
});

test("a refusal names the limit that is used up, and a malformed name is left out", async () => {
  const refused = { code: "account_limit_exhausted", routing_code: "account_pool_exhausted" };
  for (const [limit_window, told] of [["credit", { limit_window: "credit" }], ["Used up!", {}], [7, {}]] as const) {
    installRouting(fake<ModuleCall>(async () => ({ choice: null, refused: { ...refused, limit_window } })));
    assert.deepEqual(await handleFor("ses_a").accountFor({ provider: "openai-platform", modelId: "m", refusals: true }),
      { refused: { ...refused, ...told } });
  }
});

test("a transient backoff report is passed through verbatim", () => {
  const calls: Recorded[] = [];
  installRouting(fake<ModuleCall>(async (path: string, body: Record<string, unknown>) => {
    calls.push({ path, body });
    return {};
  }));
  const report = { kind: "transient_backoff", account_id: "a", credential_id: "c", retry_at_ms: 1_900_000_000_000, provider_code: "TryAgain" };
  handleFor("ses_a").report(report);
  assert.deepEqual(calls, [{ path: "/oc2/routing", body: { session_id: "ses_a", op: "report", sequence: 1, report } }]);
});

test("only a nonempty warm credential hint is forwarded without changing the account question", async () => {
  const bodies: Record<string, unknown>[] = [];
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => {
    bodies.push(body);
    return { choice: { account_id: "acct" } };
  }));
  const handle = handleFor("ses_a");
  for (const hint of ["x", undefined, "", 42, null, {}]) {
    assert.deepEqual(await handle.accountFor({ provider: "anthropic", modelId: "m", hold_wait_max_s: 30,
      refusals: true, ...(hint === undefined ? {} : { warm_credential: hint as string }) }), { account_id: "acct" });
    assert.deepEqual(bodies.at(-1), { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "m",
      hold_wait_max_s: 30, refusals: true, ...(hint === "x" ? { warm_credential: "x" } : {}), deadline_ms: MAX_DEADLINE_MS });
  }
});

test("a plugin that asks for refusals is told of one, and no other plugin is", async () => {
  const bodies: Record<string, unknown>[] = [];
  let answer: unknown = { choice: null, refused: { code: "account_limit_exhausted", routing_code: "account_pool_exhausted", retry_after_secs: 120, resets_at_ms: 4_102_444_800_000, extra: "dropped" } };
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => { bodies.push(body); return answer; }));
  const handle = handleFor("ses_a");
  const request = { provider: "anthropic", modelId: "m" };
  assert.deepEqual(await handle.accountFor({ ...request, refusals: true }), {
    refused: { code: "account_limit_exhausted", routing_code: "account_pool_exhausted", retry_after_secs: 120, resets_at_ms: 4_102_444_800_000 },
  });
  assert.equal(bodies[0]!.refusals, true, "the module is told the plugin asked");
  // The same answer to a plugin that didn't ask reads as no account, and the question
  // carries no flag.
  assert.equal(await handle.accountFor(request), null);
  assert.equal("refusals" in bodies[1]!, false);
  // Only exactly `true` asks.
  assert.equal(await handle.accountFor({ ...request, refusals: 1 as unknown as boolean }), null);
  assert.equal("refusals" in bodies[2]!, false);
  // A code outside the contract's three, or times that aren't numbers, tell the plugin
  // nothing it could act on.
  answer = { choice: null, refused: { code: "account_pool_exhausted" } };
  assert.equal(await handle.accountFor({ ...request, refusals: true }), null);
  answer = { choice: null, refused: { code: "account_selection_final", retry_after_secs: "soon", resets_at_ms: -1 } };
  assert.deepEqual(await handle.accountFor({ ...request, refusals: true }), { refused: { code: "account_selection_final" } });
  // An account wins over a refusal beside it, and routing that wasn't reached is null.
  answer = { choice: { account_id: "acct_1" }, refused: { code: "account_selection_final" } };
  assert.deepEqual(await handle.accountFor({ ...request, refusals: true }), { account_id: "acct_1" });
  answer = { choice: null };
  assert.equal(await handle.accountFor({ ...request, refusals: true }), null);
});

test("a plugin that waits out a capacity cap says so, and is told the cap is full with when to ask again", async () => {
  const bodies: Record<string, unknown>[] = [];
  const full = { choice: null, refused: { code: "concurrency_full", routing_code: "no_route", resets_at_ms: 1_800_000_060_000 } };
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => { bodies.push(body); return full; }));
  const handle = handleFor("ses_a");
  const request = { provider: "anthropic", modelId: "m", refusals: true };
  assert.deepEqual(await handle.accountFor({ ...request, waits_for_capacity: true, request_id: "req_1" } as typeof request), {
    refused: { code: "concurrency_full", routing_code: "no_route", resets_at_ms: 1_800_000_060_000 },
  });
  // The request ID supplied by the plugin is for matching reports, not transport or routing.
  assert.deepEqual(bodies[0], { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "m", refusals: true, waits_for_capacity: true, account_request_id: "req_1", deadline_ms: MAX_DEADLINE_MS });
  // Only exactly `true` says the plugin waits.
  await handle.accountFor({ ...request, waits_for_capacity: "yes" as unknown as boolean } as typeof request);
  assert.equal("waits_for_capacity" in bodies[1]!, false);
});

test("a plugin that waits for an answer says so, and is told when to ask again", async () => {
  const bodies: Record<string, unknown>[] = [];
  const refused = { code: "account_selection_refused", routing_code: "account_selection_unavailable", retry_after_secs: 2 };
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => { bodies.push(body); return { choice: null, refused }; }));
  const handle = handleFor("ses_a");
  const request = { provider: "anthropic", modelId: "m", refusals: true, waits_for_selection: true };
  assert.deepEqual(await handle.accountFor(request, { deadlineMs: 1500 }), { refused });
  assert.deepEqual(bodies[0], { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "m", refusals: true, waits_for_selection: true, deadline_ms: 1500 });
  // The flag means nothing without `refusals: true`, and only exactly `true` says so.
  await handle.accountFor({ ...request, refusals: false });
  assert.equal("waits_for_selection" in bodies[1]!, false);
  await handle.accountFor({ ...request, waits_for_selection: "yes" as unknown as boolean });
  assert.equal("waits_for_selection" in bodies[2]!, false);
});

test("a main step is marked for its spending check, and a stopped step comes back as final", async () => {
  const bodies: Record<string, unknown>[] = [];
  const refused = { code: "account_selection_final", routing_code: "spend_limit" };
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => { bodies.push(body); return { choice: null, refused }; }));
  const handle = handleFor("ses_a");
  const request = { provider: "anthropic", modelId: "m", refusals: true, step: "main" };
  assert.deepEqual(await handle.accountFor(request, { deadlineMs: 1500 }), { refused });
  assert.deepEqual(bodies[0], { session_id: "ses_a", op: "account_for", provider: "anthropic", model: "m", refusals: true, step: "main", deadline_ms: 1500 });
  // The mark is ignored without `refusals: true`, and only the exact value "main" counts.
  await handle.accountFor({ ...request, refusals: false });
  assert.equal("step" in bodies[1]!, false);
  await handle.accountFor({ ...request, step: "title" });
  assert.equal("step" in bodies[2]!, false);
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

test("cache() answers the policy the module listed for the session's newest request, as a fresh copy", () => {
  installRouting(fake<ModuleCall>(async () => ({})));
  const handle = handleFor("ses_cache");
  assert.equal(handle.cache(), null, "no answer since this server started");
  const policy = { ttl: "long", keep_warm: "hours", hours: { from: "22:00", to: "06:00", tz: "Europe/Istanbul" } };
  rememberCache("ses_cache", policy);
  const read = handle.cache()!;
  assert.deepEqual(read, policy);
  read.hours!.tz = "changed by a caller";
  read.keep_warm = "always";
  assert.deepEqual(handle.cache(), policy, "a caller's edit never reaches the next read");
  assert.notEqual(handle.cache(), handle.cache());
  assert.equal(handleFor("ses_other").cache(), null, "another session has none");
  // Only the members listed are present: a reader checking members by key sees no others.
  rememberCache("ses_cache", { keep_warm: "off" });
  assert.deepEqual(Reflect.ownKeys(handle.cache()!), ["keep_warm"]);
  // An accessor a later plugin instance installed reads the same policy.
  installRouting(fake<ModuleCall>(async () => ({})));
  assert.deepEqual(handleFor("ses_cache").cache(), { keep_warm: "off" });
  // An answer listing none, or something unusable, clears it.
  rememberCache("ses_cache", null);
  assert.equal(handle.cache(), null);
  rememberCache("ses_cache", { keep_warm: "off" });
  rememberCache("ses_cache", "long");
  assert.equal(handle.cache(), null);
});

test("tool_wait() names the start of the session's oldest running plan tool call, read afresh", () => {
  installRouting(fake<ModuleCall>(async () => ({})));
  const handle = handleFor("ses_wait");
  assert.equal(handle.tool_wait(), null);
  const first = toolCallStarted("ses_wait", 1_000);
  const second = toolCallStarted("ses_wait", 2_000);
  const elsewhere = toolCallStarted("ses_elsewhere", 500);
  assert.deepEqual(handle.tool_wait(), { since: 1_000 });
  const read = handle.tool_wait()!;
  read.since = 0;
  assert.deepEqual(handle.tool_wait(), { since: 1_000 }, "a caller's edit never reaches the next read");
  first();
  assert.deepEqual(handle.tool_wait(), { since: 2_000 });
  first();
  assert.deepEqual(handle.tool_wait(), { since: 2_000 }, "a call ends once");
  second();
  assert.equal(handle.tool_wait(), null);
  assert.deepEqual(handleFor("ses_elsewhere").tool_wait(), { since: 500 });
  elsewhere();
  assert.equal(handleFor("ses_elsewhere").tool_wait(), null);
  // A call with no session counts for none.
  toolCallStarted(undefined)();
});

test("a cache touch the module didn't get goes again with the session's next report, unless a newer one replaced it", async () => {
  const bodies: Record<string, unknown>[] = [];
  let failing = true;
  installRouting(fake<ModuleCall>(async (_path: string, body: Record<string, unknown>) => {
    bodies.push(body);
    if (failing) throw new Error("module down");
    return {};
  }));
  const settle = () => new Promise((resolve) => setImmediate(resolve));
  const handle = handleFor("ses_touch");
  const touch = (at: number, source = "response") => ({ kind: "cache_touch", at, ttl_ms: 3_600_000, source });
  handle.report(touch(1_000));
  await settle();
  failing = false;
  handle.report({ kind: "turn_notes_supported", model: "m", supported: true });
  await settle();
  assert.deepEqual(bodies.map(({ sequence, report }) => [sequence, report]), [
    [1, touch(1_000)],
    [2, touch(1_000)],
    [3, { kind: "turn_notes_supported", model: "m", supported: true }],
  ]);
  // Delivered now: the next report goes alone.
  bodies.length = 0;
  handle.report({ kind: "cache_warm_stopped", at: 2_000, reason: "count-cap" });
  await settle();
  assert.deepEqual(bodies.map(({ sequence }) => sequence), [4]);
  // A failed touch that a newer one replaced is never sent again: only the newest matters.
  bodies.length = 0;
  failing = true;
  handle.report(touch(3_000));
  await settle();
  failing = false;
  handle.report(touch(4_000, "warm"));
  handle.report({ kind: "cache_warm_stopped", at: 5_000, reason: "cost-cap" });
  await settle();
  assert.deepEqual(bodies.map(({ report }) => report), [
    touch(3_000),
    touch(4_000, "warm"),
    { kind: "cache_warm_stopped", at: 5_000, reason: "cost-cap" },
  ]);
  // The plugin may change the record it reported; what goes again is what it reported.
  bodies.length = 0;
  failing = true;
  const changing = touch(6_000);
  handle.report(changing);
  await settle();
  changing.at = 0;
  failing = false;
  handle.report({ kind: "turn_note_skipped", after_tool_use_id: "toolu_1", reason: "anchor_missing" });
  await settle();
  assert.deepEqual(bodies.map(({ report }) => (report as { at?: number }).at), [6_000, 6_000, undefined]);
  // Another session's reports never carry this one's touch.
  bodies.length = 0;
  failing = true;
  handle.report(touch(7_000));
  await settle();
  failing = false;
  handleFor("ses_touch_other").report({ kind: "turn_notes_supported", model: "m", supported: false });
  await settle();
  assert.deepEqual(bodies.map(({ session_id }) => session_id), ["ses_touch", "ses_touch_other"]);
});

// The module reads a failure from OpenCode, and what it means from the report. The report has to
// be there first, or a used-up plan looks like any other failed request.
test("a failed request is told only after the reports made before it, within a second", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const takes: (() => void)[] = [];
  installRouting(fake<ModuleCall>((_path: string, _body: Record<string, unknown>) =>
    new Promise((resolve) => { takes.push(() => resolve({ accepted: true })); })));
  const settle = () => new Promise((resolve) => setImmediate(resolve));
  const failed = (sessionID: string) => {
    const seen = { told: false };
    const event = { sessionID, error: { message: "limit" }, decision: { retry: false } };
    void createSends(undefined).retry(event as never).then(() => { seen.told = true; });
    return seen;
  };
  handleFor("ses_report").report({ outcome: "exhausted" });
  const first = failed("ses_report");
  const other = failed("ses_without_report");
  await settle();
  assert.deepEqual([first.told, other.told], [false, true]);
  takes[0]!();
  await settle();
  assert.equal(first.told, true);

  // A module that doesn't answer keeps nobody waiting for good.
  handleFor("ses_report").report({ outcome: "exhausted" });
  const second = failed("ses_report");
  t.mock.timers.tick(999);
  await settle();
  assert.equal(second.told, false);
  t.mock.timers.tick(1);
  await settle();
  assert.equal(second.told, true);
  takes[1]!();
  await reportsTaken("ses_report");
});
