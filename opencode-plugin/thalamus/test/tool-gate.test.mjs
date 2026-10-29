// The local tool gate of runner-managed sessions: a real tool call is decided from
// the record the module pushed on the window's open and watch replies, never by a
// request before the tool runs, and every refusal reads exactly as it did when the
// module's preflight decided it.
import assert from "node:assert/strict";
import test from "node:test";
import { createBridge } from "../bridge.mjs";
import { createShim } from "../shim/index.mjs";
import { createWindow } from "../shim/window.mjs";
import { connect } from "../shim/transport.mjs";
import { createToolGate, validRecord, MAX_RECORD_BYTES } from "../shim/tool-gate.mjs";
import { numberParts, cleanModelText, exposeModelText } from "../shim/tags.mjs";
import { MAX_BYTES } from "../transport.mjs";
import { envFor, fakeModule, httpServer, json, observeCall } from "./helpers.mjs";

const SESSION = "ses_gate";
const EPOCH = "6f1c2c1e-3a4b-4c5d-8e9f-0a1b2c3d4e5f";
const OTHER_EPOCH = "0d6e0f0a-1b2c-4d3e-8f4a-5b6c7d8e9f00";
// The exact error the model read when the module's preflight refused a real tool:
// message and code THALAMUS_TOOL_REFUSED, retryable, reason "refused". Written out
// here rather than taken from the plugin, so a changed refusal text fails.
const MARKER_TEXT = "THALAMUS_TOOL_REFUSED";
const MARKER = Object.freeze({ message: MARKER_TEXT, code: MARKER_TEXT, retryable: true, reason: "refused" });
// The module's own result for a tool outside the plan, rendered as OpenCode receives it.
const NOT_SELECTED_TEXT = '{"outcome":"provider_error","code":"tool_not_selected","message":"tool not selected at open","detail":null}';

const record = (fields = {}) => ({ schema: 1, launch_epoch: EPOCH, revision: 1, session_id: SESSION,
  active: true, recorded: true, serving: "live", ...fields });
const immediate = () => new Promise(setImmediate);

function message(id, role = "user") {
  const info = { id, sessionID: SESSION, role, time: { created: 1 } };
  if (role === "assistant") info.time.completed = 2;
  return { info, parts: [{ id: `${id}_p`, type: "text", text: `text of ${id}` }] };
}
const conversation = (count) => Array.from({ length: count }, (_, i) => message(`msg_${String(i).padStart(6, "0")}`, i % 2 ? "assistant" : "user"));

const catalogTools = [{ module_id: "aft", name: "bash", description: "Owner bash", input_schema: {
  type: "object", properties: { command: { type: "string" } }, required: ["command"], additionalProperties: false,
}, reply: { max_ms: 180_000 } }];

// A module that admits the session as runner-managed and serves the window routes.
// `gate` is the record each open reply carries (absent when undefined); watches stay
// pending until the test answers them; event posts never finish, so nothing in the
// tool hook may wait for one; `execute` answers native tool calls.
async function runnerModule(t, { gate = () => record(), execute, heldCalls = false } = {}) {
  const requests = [];
  const watches = [];
  const watchWaiters = [];
  let failingOpens = 0;
  const server = await httpServer(async (request, response, body) => {
    const url = new URL(request.url, "http://module");
    const path = url.pathname;
    requests.push({ path, body });
    if (path === "/bridge/v2/admit") {
      return json(response, { protocol_version: 2, request_id: body.request_id, decision: "allow", runner_managed: true });
    }
    if (path === "/bridge/v2/observe") return json(response, { protocol_version: 2, request_id: body.request_id, accepted: true });
    if (path === "/bridge/v2/hook") return json(response, { protocol_version: 2, request_id: body.request_id, decision: "allow" });
    if (path === "/bridge/v4/shim/events") return;
    if (path === "/bridge/v4/shim/watch") {
      watches.push({ response, requestID: url.searchParams.get("request_id"), after: Number(url.searchParams.get("after_seq")) });
      for (const wake of watchWaiters.splice(0)) wake();
      return;
    }
    const reply = { protocol_version: 4, request_id: body?.request_id };
    if (path === "/bridge/v4/shim/open") {
      if (failingOpens > 0) {
        failingOpens--;
        response.writeHead(503);
        return response.end('{"error":"shim_unavailable"}');
      }
      const current = gate();
      return json(response, { ...reply, seq: 1, lineage: "l1", first_ordinal: 0, cut: null, render_tags: false,
        view: { view_version: 0, edits: [] }, ...(current === undefined ? {} : { tool_gate: current }) });
    }
    if (path === "/bridge/v4/shim/batch") {
      return json(response, { ...reply, accepted: true, assigned: body.messages.map((m, ordinal) => ({ mid: m.mid, ordinal })) });
    }
    if (path === "/bridge/v2/native-tools/catalog") {
      return json(response, { protocol_version: 2, request_id: body.request_id,
        catalog: { tools: catalogTools, fallback_ms: 120_000, relay_margin_ms: 10, held_calls: heldCalls } });
    }
    if (path === "/bridge/v2/native-tools/execute") {
      if (execute) return execute(body, response);
      return json(response, { protocol_version: 2, request_id: body.request_id,
        result: { outcome: "completed", result: { content: [{ type: "text", text: "TOOL RAN" }] } } });
    }
    if (path === "/bridge/v2/native-tools/cancel") return json(response, { protocol_version: 2, request_id: body.request_id, accepted: true });
    response.writeHead(404);
    response.end("{}");
  });
  t.after(() => server.close());
  return {
    ...server, requests,
    paths: (path) => requests.filter((r) => r.path === path),
    // Answer the oldest pending watch with this reply, then wait for the plugin's
    // next watch, so the answer has been applied when this resolves.
    async answerWatch(fields) {
      while (!watches.length) await new Promise((resolve) => watchWaiters.push(resolve));
      const watch = watches.shift();
      json(watch.response, { protocol_version: 4, request_id: watch.requestID, ...fields });
      while (!watches.length) await new Promise((resolve) => watchWaiters.push(resolve));
    },
    // Fail the oldest pending watch; with `next`, also wait for the plugin's next one.
    async failWatch({ next = true } = {}) {
      while (!watches.length) await new Promise((resolve) => watchWaiters.push(resolve));
      const watch = watches.shift();
      watch.response.writeHead(500);
      watch.response.end("{}");
      while (next && !watches.length) await new Promise((resolve) => watchWaiters.push(resolve));
    },
    // Watches the module is holding, as a long poll holds one while nothing changes.
    pendingWatches: () => watches.length,
    // The next `count` opens fail as an unavailable module would answer them.
    failNextOpens(count) { failingOpens = count; },
  };
}

// A bridge whose runner session has completed one model step, so its window is open.
async function runnerBridge(t, module, { messages = conversation(2), native = false } = {}) {
  const b = createBridge({ env: { ...envFor(module.url), ...(native ? { THALAMUS_NATIVE_TOOLS: "true" } : {}) }, report: () => {} });
  t.after(() => b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: SESSION } } } }));
  if (native) await b.initializeNativeTools();
  b.hooks.event({ event: { type: "session.created", properties: { info: { id: SESSION } } } });
  await b.hooks["experimental.chat.messages.transform"]({}, { messages });
  return b;
}

const input = (fields = {}) => ({ sessionID: SESSION, tool: "bash", callID: "call_gate", ...fields });
const output = (args = { command: "printf PRIVATE" }) => ({ args });

// OpenCode 1.18.35 runs `tool.execute.before` inside the tool's own execute and runs
// the tool only when the hook did not throw (session/tools.ts:106). The model reads a
// thrown error's message as the tool's result. `run` is the tool itself.
async function opencodeTool(b, toolInput, toolOutput, run) {
  observeCall(b, toolInput);
  let ran = false;
  try {
    await b.hooks["tool.execute.before"](toolInput, toolOutput);
  } catch (error) {
    return { error, ran };
  }
  ran = true;
  try {
    return { result: await run(), ran };
  } catch (error) {
    return { error, ran };
  }
}

function assertMarker(error, label) {
  assert.ok(error instanceof Error, `${label}: no error`);
  assert.deepEqual(Buffer.from(error.message), Buffer.from(MARKER_TEXT), `${label}: the model read different text`);
  assert.equal(error.code, MARKER.code, label);
  assert.equal(error.retryable, MARKER.retryable, label);
  assert.equal(error.reason, MARKER.reason, label);
}

// Calls the hook and reports how it settled within this same turn, before any
// promise could resolve: returned (undefined, so nothing is awaited) or threw.
function decideNow(b, toolInput = input(), toolOutput = output()) {
  observeCall(b, toolInput);
  try {
    return { returned: b.hooks["tool.execute.before"](toolInput, toolOutput), threw: false };
  } catch (error) {
    return { error, threw: true };
  }
}

// A trap on every module request the plugin starts while a tool hook runs: each one
// is recorded and fails at once. The window's own background requests (its watch,
// batches and event posts) still reach the module between hook calls.
function hookWindow(t) {
  const real = globalThis.fetch;
  const made = [];
  let inHook = false;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (!inHook) return real(url, options);
    made.push(String(url));
    return Promise.reject(new Error(`module request during the tool hook: ${url}`));
  });
  return {
    made,
    decide(...args) {
      inHook = true;
      try { return decideNow(...args); } finally { inHook = false; }
    },
  };
}

// Module requests that only a tool decision could cause: the preflight and admission.
const decisionRequests = (module) => module.paths("/bridge/v2/hook").length + module.paths("/bridge/v2/admit").length;

test("local_tool_before_never_waits_for_module", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module);
  const before = decisionRequests(module);
  const window = hookWindow(t);
  // A live record: the call goes on to its tool, decided before any promise settles.
  const allowed = window.decide(b);
  assert.equal(allowed.threw, false, `a live session's call was refused: ${allowed.error?.message}`);
  assert.equal(allowed.returned, undefined, "the hook returned something to await");
  // The module withdraws the session; the next call is refused just as immediately.
  await module.answerWatch({ seq: 1, tool_gate: record({ revision: 2, active: false }) });
  const refused = window.decide(b, input({ callID: "call_after_revoke" }));
  assert.equal(refused.threw, true, "a revoked session's call was allowed");
  assertMarker(refused.error, "revoked");
  await immediate();
  assert.deepEqual(window.made, [], "the tool hook made a module request");
  assert.equal(decisionRequests(module), before, "a real tool call asked the module's preflight or admission");
});

test("local_tool_gate_missing_state_is_fail_closed", async (t) => {
  // The module's open reply carries no record, as an older module would send.
  const module = await runnerModule(t, { gate: () => undefined });
  const b = await runnerBridge(t, module);
  const args = output();
  const original = structuredClone(args);
  const before = decisionRequests(module);
  const window = hookWindow(t);
  const decided = window.decide(b, input(), args);
  assert.equal(decided.threw, true, "a session without a record was allowed");
  assertMarker(decided.error, "no record");
  const outcome = await opencodeTool(b, input(), args, () => "TOOL RAN");
  assertMarker(outcome.error, "no record");
  assert.equal(outcome.ran, false, "the tool ran without a record");
  await immediate();
  assert.deepEqual(window.made, []);
  assert.deepEqual(args, original, "a refusal changed the call's arguments");
  assert.equal(decisionRequests(module), before);
});

// The window connection waits this long after its first watch failure before it
// tries again, and a failed reinstall waits the same before its first retry. The
// proof that the gate did not wait for a long poll is structural (one more open per
// attempt, the new watch still held); the wall-clock bound only has to stay far
// below the module's 25 s hold while tolerating a loaded host.
const WATCH_BACKOFF_MS = 100;
const WALL_CLOCK_BOUND_MS = 2_000;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test("local_gate_lost_watch_is_restored_by_an_open_within_the_backoff", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module);
  assert.equal(decideNow(b).threw, false);
  const opens = module.paths("/bridge/v4/shim/open").length;
  // One transient watch failure. The module then holds every new watch, as its long
  // poll does while the window is unchanged, so no watch reply can restore the gate.
  await module.failWatch({ next: false });
  const failed = performance.now();
  while (!decideNow(b).threw) {
    assert.ok(performance.now() - failed < WALL_CLOCK_BOUND_MS, "the lost watch never withdrew the gate");
    await sleep(1);
  }
  const fenced = performance.now();
  // Inside the window a real tool call is refused at once and never runs.
  const refused = await opencodeTool(b, input(), output(), () => "TOOL RAN");
  assertMarker(refused.error, "after a lost watch");
  assert.equal(refused.ran, false);
  while (decideNow(b).threw) {
    assert.ok(performance.now() - fenced < WALL_CLOCK_BOUND_MS, "the gate stayed withdrawn as if waiting for a long poll");
    await sleep(2);
  }
  const restored = performance.now() - failed;
  console.log(`tool_gate_restored_after_lost_watch ms=${restored.toFixed(1)}`);
  assert.ok(restored >= WATCH_BACKOFF_MS * 0.8, `the gate came back before the backoff (${restored} ms)`);
  const outcome = await opencodeTool(b, input({ callID: "call_after_restore" }), output(), () => "TOOL RAN");
  assert.equal(outcome.result, "TOOL RAN");
  assert.equal(module.paths("/bridge/v4/shim/open").length, opens + 1, "the gate was not restored by one open");
  assert.equal(module.pendingWatches(), 1, "a watch reply, not the open, restored the gate");
});

test("local_gate_failed_reinstall_retries_on_the_backoff", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module);
  assert.equal(decideNow(b).threw, false);
  const opens = module.paths("/bridge/v4/shim/open").length;
  // The watch fails, then the first reinstall open fails too; the module comes back
  // and holds every watch, so only a retried open can restore the gate.
  module.failNextOpens(1);
  await module.failWatch({ next: false });
  const failed = performance.now();
  while (!decideNow(b).threw) {
    assert.ok(performance.now() - failed < WALL_CLOCK_BOUND_MS, "the lost watch never withdrew the gate");
    await sleep(1);
  }
  while (decideNow(b).threw) {
    assert.ok(performance.now() - failed < WALL_CLOCK_BOUND_MS, "a failed reinstall left the gate behind the held watch");
    await sleep(2);
  }
  const restored = performance.now() - failed;
  console.log(`tool_gate_restored_after_failed_reinstall ms=${restored.toFixed(1)}`);
  assert.ok(restored >= 2 * WATCH_BACKOFF_MS * 0.8, `the gate came back before the watch backoff and the retry backoff (${restored} ms)`);
  const outcome = await opencodeTool(b, input({ callID: "call_after_retry" }), output(), () => "TOOL RAN");
  assert.equal(outcome.result, "TOOL RAN");
  assert.equal(module.paths("/bridge/v4/shim/open").length, opens + 2, "the gate was not restored by the second open");
  assert.equal(module.pendingWatches(), 1, "a watch reply, not the retried open, restored the gate");
  // Restored: no further opens follow.
  await sleep(4 * WATCH_BACKOFF_MS);
  assert.equal(module.paths("/bridge/v4/shim/open").length, opens + 2, "the reinstall kept opening after it installed a record");
});

test("local_gate_same_window_seq_still_applies_revocation", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module);
  assert.equal(decideNow(b).threw, false);
  // The window's sequence is unchanged (the open reply's 1); only the gate moved.
  await module.answerWatch({ seq: 1, tool_gate: record({ revision: 2, serving: "ended" }) });
  const refused = await opencodeTool(b, input(), output(), () => "TOOL RAN");
  assertMarker(refused.error, "ended without a new window state");
  assert.equal(refused.ran, false);
});

// One case per session problem: each is refused before its tool runs, with exactly
// the text the module's preflight produced.
for (const [name, fields] of [
  ["inactive", { active: false }],
  ["unrecorded", { recorded: false }],
  ["ended", { serving: "ended" }],
  ["retired", { serving: "retired" }],
  ["unbound", { serving: "unbound" }],
]) {
  test(`local_refusal_text_${name}_session`, async (t) => {
    const module = await runnerModule(t);
    const b = await runnerBridge(t, module, { native: true });
    await module.answerWatch({ seq: 1, tool_gate: record({ revision: 2, ...fields }) });
    const outcome = await opencodeTool(b, input(), output(), () => b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }));
    assertMarker(outcome.error, name);
    assert.equal(outcome.ran, false, `${name}: the tool ran`);
    assert.equal(module.paths("/bridge/v2/native-tools/execute").length, 0, `${name}: the call reached the module`);
  });
}

test("local_refusal_text_unknown_session", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module);
  // A session this host never opened a window for has no record at all.
  const outcome = await opencodeTool(b, input({ sessionID: "ses_unknown" }), output(), () => "TOOL RAN");
  assertMarker(outcome.error, "unknown session");
  assert.equal(outcome.ran, false);
  assert.equal(module.paths("/bridge/v2/hook").length, 0);
});

test("local refusal reads exactly as the module preflight's refusal did", async (t) => {
  // Today's path, still used by sessions the module did not admit as runner-managed.
  const legacy = await fakeModule((_request, _response, body) => (body?.hook === "tool.execute.before" ? { decision: "deny" } : {}));
  t.after(() => legacy.close());
  const old = createBridge({ env: envFor(legacy.url), report: () => {} });
  const preflight = await opencodeTool(old, input(), output(), () => "TOOL RAN");
  const module = await runnerModule(t, { gate: () => undefined });
  const b = await runnerBridge(t, module);
  const local = await opencodeTool(b, input(), output(), () => "TOOL RAN");
  for (const field of ["message", "code", "retryable", "reason"]) {
    assert.deepEqual(local.error[field], preflight.error[field], `${field} differs from the module preflight's refusal`);
  }
  assert.equal(local.ran, false);
  assert.equal(preflight.ran, false);
});

test("runner_session_never_falls_back_to_the_module_preflight", async (t) => {
  const module = await runnerModule(t, { gate: () => undefined });
  const b = await runnerBridge(t, module);
  const admissions = module.paths("/bridge/v2/admit").length;
  const outcome = await opencodeTool(b, input(), output(), () => "TOOL RAN");
  assertMarker(outcome.error, "no record");
  assert.equal(module.paths("/bridge/v2/hook").length, 0, "a runner session without a record fell back to the preflight");
  assert.equal(module.paths("/bridge/v2/admit").length, admissions, "the tool hook admitted the session again");
});

test("non_runner_session_keeps_the_module_preflight", async (t) => {
  const legacy = await fakeModule();
  t.after(() => legacy.close());
  const b = createBridge({ env: envFor(legacy.url), report: () => {} });
  const outcome = await opencodeTool(b, input(), output(), () => "TOOL RAN");
  assert.equal(outcome.ran, true);
  const hooks = legacy.requests.filter((r) => r.path === "/bridge/v2/hook");
  assert.equal(hooks.length, 1, "a non-runner session skipped the module preflight");
  assert.deepEqual(hooks[0].body.payload, { tool: "bash", call_id: "prt_call_gate", args: { command: "printf PRIVATE" } });
});

test("invalid_reporter_is_exempt_in_a_runner_session_without_a_record", async (t) => {
  const module = await runnerModule(t, { gate: () => undefined });
  const b = await runnerBridge(t, module);
  const toolOutput = { args: { tool: "todowrite", error: "Model tried to call unavailable tool 'todowrite'." } };
  const original = structuredClone(toolOutput);
  // OpenCode 1.18.35's invalid.ts only formats params.error; it never runs a tool.
  const outcome = await opencodeTool(b, input({ tool: "invalid" }), toolOutput,
    () => `The arguments provided to the tool are invalid: ${toolOutput.args.error}`);
  assert.equal(outcome.result, "The arguments provided to the tool are invalid: Model tried to call unavailable tool 'todowrite'.");
  assert.deepEqual(toolOutput, original);
});

for (const count of [1000, 20000]) {
  test(`local_tool_gate_makes_no_module_round_trip_at_${count}_messages`, async (t) => {
    const module = await runnerModule(t);
    const b = await runnerBridge(t, module, { messages: conversation(count) });
    const before = decisionRequests(module);
    const window = hookWindow(t);
    for (let call = 0; call < 25; call++) {
      const decided = window.decide(b, input({ callID: `call_${call}` }));
      assert.equal(decided.threw, false, `call ${call} was refused: ${decided.error?.message}`);
      assert.equal(decided.returned, undefined);
    }
    await immediate();
    const roundTrips = window.made.length + decisionRequests(module) - before;
    console.log(`tool_gate_round_trips N=${count} calls=25 requests=${roundTrips}`);
    assert.equal(roundTrips, 0, `${roundTrips} module round trips before ${count}-message session tools ran`);
  });
}

// The module refuses a call the plugin's gate let through: its record was stale. The
// refusal reads as the plugin's own, and nothing runs (the module's tests prove its
// provider is never called); the plugin neither cancels nor retries the call.
for (const [name, code] of [
  ["native_execution_inactive_launch_keeps_preflight_marker", "unauthorized"],
  ["native_execution_missing_admission_keeps_preflight_marker", "not_admitted"],
  ["native_execution_ended_lifetime_keeps_preflight_marker", "session_not_served"],
]) {
  test(name, async (t) => {
    const module = await runnerModule(t, { execute: (_body, response) => json(response, { error: code }, 401) });
    const b = await runnerBridge(t, module, { native: true });
    const outcome = await opencodeTool(b, input(), output(), () => b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }));
    assertMarker(outcome.error, code);
    assert.equal(module.paths("/bridge/v2/native-tools/execute").length, 1, "the call was retried");
    assert.equal(module.paths("/bridge/v2/native-tools/cancel").length, 0, "a call that never ran was cancelled");
  });
}

test("native_execution_missing_sink_preserves_http_status", async (t) => {
  const module = await runnerModule(t, { execute: (_body, response) => json(response, { error: "session_not_attached" }, 409) });
  const b = await runnerBridge(t, module, { native: true });
  const outcome = await opencodeTool(b, input(), output(), () => b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }));
  assert.equal(outcome.ran, true);
  assert.deepEqual(Buffer.from(outcome.error.message), Buffer.from("http_status"));
  assert.equal(outcome.error.code, "http_status");
});

test("native_execution_outside_plan_preserves_tool_not_selected", async (t) => {
  const module = await runnerModule(t, { execute: (body, response) => json(response, { protocol_version: 2, request_id: body.request_id,
    result: { outcome: "provider_error", code: "tool_not_selected", message: "tool not selected at open", detail: null } }) });
  const b = await runnerBridge(t, module, { native: true });
  const outcome = await opencodeTool(b, input(), output(), () => b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }));
  // A failed call whose error text is the provider's own answer, byte for byte, not a
  // session refusal from the gate.
  assert.equal(outcome.result, undefined);
  assert.equal(outcome.error?.code, undefined, `a tool outside the plan was refused as a session problem: ${outcome.error?.code}`);
  assert.deepEqual(Buffer.from(outcome.error.message), Buffer.from(NOT_SELECTED_TEXT));
});

test("native_execution_transport_errors_are_not_gate_errors", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module, { native: true });
  await module.close();
  const outcome = await opencodeTool(b, input(), output(), () => b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }));
  // The module went away after the gate's last record: the model reads the same
  // connection error a call that passed the old preflight got.
  assert.equal(outcome.ran, true);
  assert.deepEqual(Buffer.from(outcome.error.message), Buffer.from("unreachable"));
  assert.equal(outcome.error.code, "unreachable");
});

for (const [name, reply] of [
  ["service_unavailable", (response) => json(response, { error: "unavailable" }, 503)],
  ["unlisted_401_code", (response) => json(response, { error: "lane_disabled" }, 401)],
  ["malformed_body", (response) => { response.writeHead(401, { "Content-Type": "application/json" }); response.end("not json"); }],
  ["oversized_body", (response) => json(response, { error: "unauthorized", padding: "x".repeat(8192) }, 401)],
]) {
  test(`native_execution_refusal_mapping_is_exact_${name}`, async (t) => {
    const module = await runnerModule(t, { execute: (_body, response) => reply(response) });
    const b = await runnerBridge(t, module, { native: true });
    const outcome = await opencodeTool(b, input(), output(), () => b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }));
    assert.equal(outcome.error.code, "http_status", `${name}: became ${outcome.error.message}`);
    assert.equal(outcome.error.message, "http_status");
  });
}

test("native_execution_refusal_mapping_is_exact_hanging_body_with_held_calls", async (t) => {
  // A held-call catalog gives the execution request no deadline; reading a refusal's
  // body is still bounded, and a body that never finishes is no authorization code.
  const module = await runnerModule(t, { heldCalls: true, execute: (_body, response) => {
    response.writeHead(401, { "Content-Type": "application/json" });
    response.write('{"error":"unauthorized"');
  } });
  const b = await runnerBridge(t, module, { native: true });
  const started = performance.now();
  const outcome = await opencodeTool(b, input(), output(), () => b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }));
  const elapsed = performance.now() - started;
  assert.equal(outcome.error.code, "http_status");
  assert.ok(elapsed < 5_000, `reading the refusal body took ${elapsed} ms`);
});

test("held_call_and_denial_recording_never_block_tool_before", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module);
  // The assistant message is observed, so a refusal queues a tool.denied event;
  // the module never answers event posts.
  b.hooks.event({ event: { type: "message.updated", properties: { info: { id: "msg_live", sessionID: SESSION, role: "assistant", time: { created: 3 } } } } });
  await module.answerWatch({ seq: 1, tool_gate: record({ revision: 2, active: false }) });
  const window = hookWindow(t);
  const refused = window.decide(b);
  assert.equal(refused.threw, true);
  assertMarker(refused.error, "while event posts hang");
  await immediate();
  assert.deepEqual(window.made, []);
});

// Every field must be present and inside its domain; nothing defaults to permission.
for (const [name, value] of [
  ["missing_field", (() => { const { serving: _, ...rest } = record(); return rest; })()],
  ["unknown_field", { ...record(), grants: ["bash"] }],
  ["unsupported_schema", record({ schema: 2 })],
  ["malformed_epoch", record({ launch_epoch: "launch-1" })],
  ["unsafe_revision", record({ revision: 2 ** 53 })],
  ["negative_revision", record({ revision: -1 })],
  ["other_session", record({ session_id: "ses_other" })],
  ["active_not_boolean", record({ active: "true" })],
  ["recorded_not_boolean", record({ recorded: 1 })],
  ["unknown_serving", record({ serving: "serving" })],
  ["oversized_record", null],
  ["not_an_object", ["live"]],
]) {
  test(`local_gate_schema_and_bounds_are_closed_${name}`, () => {
    if (name === "oversized_record") {
      // Only a record over the byte bound: its session id alone is longer than it.
      const id = "s".repeat(MAX_RECORD_BYTES + 1);
      assert.equal(validRecord(record({ session_id: id }), id), null);
      const gate = createToolGate(id);
      gate.install(record({ session_id: id }), { open: true });
      assert.equal(gate.allows(id), false);
      return;
    }
    assert.equal(validRecord(value, SESSION), null, `${name} was accepted`);
    const gate = createToolGate(SESSION);
    gate.install(value, { open: true });
    assert.equal(gate.allows(SESSION), false, `${name} enabled the gate`);
  });
}

test("a valid record enables the gate only for its own live, admitted session", () => {
  assert.notEqual(validRecord(record(), SESSION), null);
  const gate = createToolGate(SESSION);
  gate.install(record(), { open: true });
  assert.equal(gate.allows(SESSION), true);
  assert.equal(gate.allows("ses_other"), false);
  gate.withdraw();
  assert.equal(gate.allows(SESSION), false, "a withdrawn gate still allowed a call");
});

test("a parked tool gate refuses locally and a relaunch open restores it", () => {
  const gate = createToolGate(SESSION);
  gate.install(record(), { open: true });
  assert.equal(gate.allows(SESSION), true);
  const parked = record({ revision: 2, serving: "parked" });
  assert.equal(validRecord(parked, SESSION)?.serving, "parked");
  gate.install(parked);
  assert.equal(gate.allows(SESSION), false);
  gate.install(record({ launch_epoch: OTHER_EPOCH }), { open: true });
  assert.equal(gate.allows(SESSION), true);
});

test("local_gate_revisions_never_go_back", () => {
  const gate = createToolGate(SESSION);
  gate.install(record({ revision: 3 }), { open: true });
  gate.install(record({ revision: 4, active: false }));
  // A reply built before the revocation arrives after it.
  gate.install(record({ revision: 3 }));
  assert.equal(gate.allows(SESSION), false, "an older record restored a withdrawn gate");
  // The same revision can never carry different facts.
  const conflicting = createToolGate(SESSION);
  conflicting.install(record({ revision: 5 }), { open: true });
  conflicting.install(record({ revision: 5, serving: "ended" }));
  assert.equal(conflicting.allows(SESSION), false);
});

test("local_gate_terminal_lifetime_stays_refused_for_its_launch", () => {
  const gate = createToolGate(SESSION);
  gate.install(record({ revision: 2, serving: "retired" }), { open: true });
  gate.install(record({ revision: 3, serving: "live" }), { open: true });
  assert.equal(gate.allows(SESSION), false, "a retired session became live again in the same launch");
});

test("local_gate_another_launch_needs_an_open_reply", () => {
  const gate = createToolGate(SESSION);
  gate.install(record(), { open: true });
  gate.install(record({ launch_epoch: OTHER_EPOCH, revision: 9 }));
  assert.equal(gate.allows(SESSION), false, "a watch reply switched the gate to another launch");
  gate.install(record({ launch_epoch: OTHER_EPOCH, revision: 9 }), { open: true });
  assert.equal(gate.allows(SESSION), true);
});

// The connection's own fences, driven through a module whose replies the test holds.
async function heldModule(t) {
  const pending = [];
  const waiters = [];
  const server = await httpServer(async (request, response, body) => {
    const url = new URL(request.url, "http://module");
    const requestID = url.pathname.endsWith("/watch") ? url.searchParams.get("request_id") : body.request_id;
    pending.push({ path: url.pathname, response, requestID });
    for (const wake of waiters.splice(0)) wake();
  });
  t.after(() => server.close());
  const next = async (path) => {
    for (;;) {
      const index = pending.findIndex((item) => item.path === path);
      if (index >= 0) return pending.splice(index, 1)[0];
      await new Promise((resolve) => waiters.push(resolve));
    }
  };
  return {
    settings: { origin: server.url, token: "private-test-token" },
    async answer(path, fields, status = 200) {
      const item = await next(path);
      json(item.response, { protocol_version: 4, request_id: item.requestID, ...fields }, status);
    },
  };
}
const OPEN = "/bridge/v4/shim/open";
const WATCH = "/bridge/v4/shim/watch";
const windowState = { lineage: "l1", first_ordinal: 0, cut: null, acked: null, render_tags: false, view: { view_version: 0, edits: [] } };
const settle = async () => { for (let i = 0; i < 5; i++) await immediate(); };

test("local_gate_old_responses_cannot_restore_authority", async (t) => {
  const module = await heldModule(t);
  const connection = connect(module.settings, SESSION, {});
  t.after(() => connection.close());
  const opened = connection.open();
  await module.answer(OPEN, { ...windowState, seq: 1, tool_gate: record() });
  await opened;
  assert.equal(connection.toolGate(SESSION), true);
  // A resynchronizing open is sent, then the watch fails before its reply arrives.
  const resync = connection.synchronize();
  await settle();
  await module.answer(WATCH, { error: "unavailable" }, 500);
  await settle();
  assert.equal(connection.toolGate(SESSION), false, "a lost watch left the gate usable");
  // The reply to the open sent before the failure still says live; it must not count.
  await module.answer(OPEN, { ...windowState, seq: 1, tool_gate: record() });
  await resync;
  await settle();
  assert.equal(connection.toolGate(SESSION), false, "a reply sent before the failure restored the gate");
  // A watch sent after the failure brings a current record back.
  await module.answer(WATCH, { seq: 1, tool_gate: record() });
  await settle();
  assert.equal(connection.toolGate(SESSION), true, "a current record did not recover the gate");
});

test("closing the window connection withdraws its gate", async (t) => {
  const module = await heldModule(t);
  const connection = connect(module.settings, SESSION, {});
  const opened = connection.open();
  await module.answer(OPEN, { ...windowState, seq: 1, tool_gate: record() });
  await opened;
  assert.equal(connection.toolGate(SESSION), true);
  connection.close();
  assert.equal(connection.toolGate(SESSION), false);
});

test("local_gate_is_never_restored_from_disk", async (t) => {
  const module = await heldModule(t);
  // A saved window that even carries a live record; the connection's open is held.
  const saved = { ...createWindow({ initial: windowState }).snapshot(), tool_gate: record() };
  const shim = createShim({ connect, numberParts, cleanModelText, exposeModelText, stateDirectory: "/saved",
    persistence: () => ({ load: async () => structuredClone(saved), save: async () => {}, saveLanding: async () => {},
      flush: async () => {}, remove: async () => {} }) });
  t.after(() => shim.forget(SESSION));
  // The first step waits for the open's answer; until then the gate stays closed.
  const step = shim.step(module.settings, SESSION, conversation(2));
  await settle();
  assert.equal(shim.toolGate(SESSION), false, "a saved window enabled the tool gate before a fresh open");
  await module.answer(OPEN, { ...windowState, seq: 1, tool_gate: record() });
  await step;
  await settle();
  assert.equal(shim.toolGate(SESSION), true);
});

// The local gate accepts exactly what the module's preflight accepted: ids of at most
// 512 UTF-8 bytes that neither JavaScript's nor Rust's trim empties, object arguments
// whose JSON is an object the module can parse, all within the 1 MiB request bound.
const cyclic = {};
cyclic.self = cyclic;
const euro = "\u20ac"; // three UTF-8 bytes, one JavaScript code unit
for (const [name, fields, args] of [
  ["empty_tool", { tool: "" }],
  ["js_blank_call", { callID: "\ufeff\ufeff" }],
  ["rust_blank_call", { callID: "\u0085\u0085" }],
  ["tool_over_512_bytes", { tool: euro.repeat(171) }],
  ["call_over_512_units", { callID: "c".repeat(513) }],
  ["null_args", {}, null],
  ["array_args", {}, ["printf"]],
  ["to_json_turns_args_into_an_array", {}, { toJSON: () => ["printf"] }],
  ["lone_surrogate_in_args", {}, { command: "printf \ud800" }],
  ["lone_surrogate_in_call", { callID: "call_\udc00" }],
  ["cyclic_args", {}, cyclic],
  ["envelope_over_1_mib", {}, { command: "x".repeat(MAX_BYTES) }],
]) {
  test(`local_tool_gate_validates_the_legacy_wire_domain_${name}`, async (t) => {
    const module = await runnerModule(t);
    const b = await runnerBridge(t, module);
    const toolOutput = { args: args === undefined ? { command: "printf X" } : args };
    const window = hookWindow(t);
    const decided = window.decide(b, input(fields), toolOutput);
    assert.equal(decided.threw, true, `${name} was allowed`);
    assertMarker(decided.error, name);
    await immediate();
    assert.deepEqual(window.made, []);
  });
}

test("local_tool_gate_validates_the_legacy_wire_domain_boundary_values_pass", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module);
  const window = hookWindow(t);
  // 170 three-byte characters and two ASCII ones: exactly 512 bytes. A paired
  // surrogate (one emoji) is valid JSON for the module.
  const args = { command: "printf \u{1f600}", text: "x".repeat(MAX_BYTES - 4096) };
  const original = structuredClone(args);
  const decided = window.decide(b, input({ tool: `${euro.repeat(170)}ab`, callID: "c".repeat(512) }), { args });
  assert.equal(decided.threw, false, `a boundary call was refused: ${decided.error?.message}`);
  assert.deepEqual(args, original, "the gate changed the call's arguments");
  assert.deepEqual(window.made, []);
});

test("native_execution_after_session_deletion_is_refused_without_readmission", async (t) => {
  const module = await runnerModule(t);
  const b = await runnerBridge(t, module, { native: true });
  assert.equal(decideNow(b).threw, false);
  const admissions = module.paths("/bridge/v2/admit").length;
  // The session is deleted between the hook and the tool's own execute.
  b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: SESSION } } } });
  await assert.rejects(b.hooks.tool.bash.execute({ command: "printf X" }, { sessionID: SESSION, callID: "call_gate" }),
    (error) => { assertMarker(error, "deleted session"); return true; });
  assert.equal(module.paths("/bridge/v2/admit").length, admissions, "the deleted session was admitted again");
  assert.equal(module.paths("/bridge/v2/native-tools/execute").length, 0, "the deleted session's call reached the module");
});
