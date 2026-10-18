import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, openSync, rmSync, writeFileSync, fstatSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  MODEL_REFUSED, NOTICE_REFUSED, OBSERVED_EVENTS, QUEUE_CAPACITY, SESSION_CAPACITY, TOOL_REFUSED,
  capabilities, createBridge,
} from "../bridge.mjs";
import { MAX_TOKEN_BYTES, readTokenFd, takeLaunchSettings } from "../launch.mjs";
import { PLUGIN_VERSION } from "../transport.mjs";
import { FAILURES, SESSION, TOKEN, failingReply, fakeModule, fakePi, settingsFor } from "./helpers.mjs";

// Which fake-host event runs the bridge code that a targeted failure exercises.
const HOST_EVENT = {
  "pi.context": "context",
  "pi.before_provider_request": "before_provider_request",
  "pi.tool_call": "tool_call",
  "/bridge/v2/notice": "command",
};

// One fake module, fake Pi and bridge. `target` names the hook (or path) that fails with `mode`;
// every other request is allowed.
async function setup(t, { target, mode, bridgeOptions = {}, piOptions = {}, decide } = {}) {
  let module;
  module = await fakeModule(async (request, response, body) => {
    if (decide) {
      const override = await decide(request, response, body);
      if (override !== undefined) return override;
    }
    const targeted = target && (request.url === "/bridge/v2/hook" ? body.hook === target : request.url === target);
    if (targeted && mode !== "module_closed" && mode !== "extension_exception") {
      return failingReply(mode, response, body, module);
    }
    // The module goes away after allowing this step's context pass, before its dispatch check.
    if (mode === "module_closed" && target === "pi.before_provider_request" && body.hook === "pi.context") {
      response.on("finish", () => void module.close());
    }
    return {};
  });
  t.after(() => module.close());
  if (mode === "module_closed" && target !== "pi.before_provider_request") await module.close();
  const reports = [];
  const pi = fakePi({ throwIn: mode === "extension_exception" ? HOST_EVENT[target] : null, ...piOptions });
  const bridge = createBridge({ settings: settingsFor(module.url), report: (entry) => reports.push(entry), ...bridgeOptions });
  bridge.register(pi.api);
  return { module, pi, bridge, reports };
}

test("session_start admits before the first prompt and authenticates every call", async (t) => {
  const { module, pi, bridge, reports } = await setup(t);
  await pi.emit("session_start", { reason: "startup" });
  await bridge.idle();
  assert.equal(module.requests[0].path, "/bridge/v2/admit", "admission must be the first call");
  const outcome = await pi.step();
  assert.equal(outcome.sent, true);
  assert.deepEqual(await pi.toolCall(), { executed: true });
  await bridge.idle();
  const admissions = module.paths("/bridge/v2/admit");
  assert.equal(admissions.length, 1);
  assert.equal(admissions[0].body.plugin_version, PLUGIN_VERSION);
  assert.equal(admissions[0].body.pi_version, "1.3.0");
  assert.deepEqual(admissions[0].body.capabilities, capabilities());
  assert.equal(admissions[0].body.capabilities.compaction_veto, false);
  for (const request of module.requests) {
    assert.equal(request.headers.authorization, `Bearer ${TOKEN}`);
    assert.equal(request.headers["content-type"], "application/json");
    assert.equal(request.body.protocol_version, 2);
    assert.equal(request.body.session_id, SESSION);
  }
  assert.equal(new Set(module.requests.map((r) => r.body.request_id)).size, module.requests.length);
  const [context] = module.hooks("pi.context");
  const [dispatch] = module.hooks("pi.before_provider_request");
  assert.deepEqual(Object.keys(context.body.payload).sort(), ["leaf_id", "message_count", "step_id"]);
  assert.equal(context.body.payload.leaf_id, "a1b2c3d4");
  assert.equal(context.body.payload.message_count, 1);
  assert.deepEqual(dispatch.body.payload, {
    step_id: context.body.payload.step_id, provider: "probe", api: "openai-completions", model: "probe",
  });
  assert(!JSON.stringify(module.hooks()).includes("PRIVATE_HISTORY"), "gate calls must not carry history");
  assert.deepEqual(module.hooks("pi.tool_call")[0].body.payload, {
    tool: "bash", call_id: "call_test", args: { command: "printf PRIVATE_ARGS" },
  });
  assert.deepEqual(pi.providerRequests[0].messages, [{ role: "user", content: "PRIVATE_HISTORY", timestamp: 1 }]);
  assert.deepEqual(module.paths("/bridge/v2/observe").map((r) => r.body.hook), ["pi.session_start"]);
  assert.deepEqual(pi.errors, []);
  assert.deepEqual(reports, []);
});

test("context fence alone aborts every failure with zero provider requests", async (t) => {
  for (const mode of FAILURES) {
    const { pi, reports } = await setup(t, { target: "pi.context", mode });
    const outcome = await pi.step(undefined, { fences: ["context"] });
    assert.equal(pi.providerRequests.length, 0, `${mode}: provider request escaped the context fence`);
    assert.deepEqual(outcome, { sent: false, stoppedAt: "context" }, mode);
    assert.deepEqual(pi.errors, [], `${mode}: the context fence threw instead of aborting`);
    assert.deepEqual(pi.aborts, ["context"], mode);
    assert(reports.some((r) => r.code === MODEL_REFUSED && r.hook === "pi.context"), mode);
    assert(!JSON.stringify(reports).includes(TOKEN), mode);
  }
});

test("dispatch fence aborts every failure before the provider request", async (t) => {
  for (const mode of FAILURES) {
    const { module, pi, reports } = await setup(t, { target: "pi.before_provider_request", mode });
    const outcome = await pi.step();
    assert.equal(pi.providerRequests.length, 0, `${mode}: dispatch fence sent a provider request after a failure`);
    assert.deepEqual(outcome, { sent: false, stoppedAt: "before_provider_request" }, mode);
    assert.deepEqual(pi.errors, [], `${mode}: the dispatch fence threw instead of aborting`);
    assert.equal(module.hooks("pi.context").length, 1, `${mode}: the context pass should have been allowed`);
    assert(reports.some((r) => r.code === MODEL_REFUSED && r.hook === "pi.before_provider_request"), mode);
  }
});

// With both fences in place a context failure is stopped twice over: by the context abort and,
// should that abort be lost, by the dispatch fence finding no recorded allow.
test("a context failure never reaches the provider through both fences", async (t) => {
  for (const mode of FAILURES) {
    const { pi } = await setup(t, { target: "pi.context", mode });
    const outcome = await pi.step();
    assert.equal(pi.providerRequests.length, 0, `${mode}: provider request escaped both fences`);
    assert.equal(outcome.sent, false, mode);
  }
});

test("dispatch fence aborts when no allow was recorded for this step", async (t) => {
  const { module, pi } = await setup(t);
  // A provider request whose context pass never ran.
  assert.equal((await pi.step(undefined, { fences: ["before_provider_request"] })).sent, false, "dispatch fence sent without a recorded allow");
  assert.equal(pi.providerRequests.length, 0, "dispatch fence sent without a recorded allow");
  // One allow authorizes exactly one provider request.
  assert.equal((await pi.step()).sent, true);
  assert.equal((await pi.step(undefined, { fences: ["before_provider_request"] })).sent, false, "dispatch fence sent without a recorded allow");
  assert.equal(pi.providerRequests.length, 1, "dispatch fence sent without a recorded allow");
  // An allow recorded for one session cannot authorize another session's request.
  await pi.step(undefined, { fences: ["context"], dispatch: false });
  pi.setSession("thalamus-other-session");
  assert.equal((await pi.step(undefined, { fences: ["before_provider_request"] })).sent, false, "dispatch fence sent without a recorded allow");
  assert.equal(pi.providerRequests.length, 1, "dispatch fence sent without a recorded allow");
  pi.setSession(SESSION);
  assert.equal(module.hooks("pi.before_provider_request").length, 1, "the module was asked to dispatch an unallowed step");
  assert.deepEqual(pi.errors, []);
});

test("a refused context pass clears an earlier unconsumed allow", async (t) => {
  let deny = false;
  const { pi } = await setup(t, { decide: (_req, _res, body) => (deny && body.hook === "pi.context" ? { decision: "deny" } : undefined) });
  await pi.step(undefined, { fences: ["context"], dispatch: false });
  deny = true;
  // The refused pass's abort is ignored here, as a lost abort would be: the earlier allow must
  // still not authorize the next provider request.
  await pi.step(undefined, { fences: ["context"], dispatch: false });
  assert.equal((await pi.step(undefined, { fences: ["before_provider_request"] })).sent, false, "dispatch fence sent without a recorded allow");
  assert.equal(pi.providerRequests.length, 0);
});

test("each model step needs a new module allow", async (t) => {
  let deny = false;
  const { module, pi } = await setup(t, { decide: (_req, _res, body) => (deny && body.hook === "pi.context" ? { decision: "deny" } : undefined) });
  assert.equal((await pi.step()).sent, true);
  deny = true;
  assert.equal((await pi.step()).sent, false);
  assert.equal(pi.providerRequests.length, 1);
  assert.equal(module.hooks("pi.context").length, 2);
});

test("tool gate blocks every failure and runs a tool only on an explicit allow", async (t) => {
  for (const mode of FAILURES) {
    const { pi, reports } = await setup(t, { target: "pi.tool_call", mode });
    const outcome = await pi.toolCall();
    assert.deepEqual(outcome, { executed: false, reason: TOOL_REFUSED }, `${mode}: tool ran without a module allow`);
    assert.equal(pi.executed.length, 0, `${mode}: tool ran without a module allow`);
    assert(reports.some((r) => r.code === TOOL_REFUSED && r.hook === "pi.tool_call"), mode);
  }
  for (const event of [
    { type: "tool_call", toolCallId: "call_test", input: {} },
    { type: "tool_call", toolName: "bash", input: {} },
    { type: "tool_call", toolName: "bash", toolCallId: "call_test", input: ["not", "an", "object"] },
    { type: "tool_call", toolName: "bash", toolCallId: "call_test", input: { text: "x".repeat(1_048_576) } },
  ]) {
    const { module, pi } = await setup(t);
    assert.equal((await pi.toolCall(event)).executed, false, "tool ran without a module allow");
    assert.equal(module.hooks("pi.tool_call").length, 0);
  }
  const { pi } = await setup(t);
  const event = { type: "tool_call", toolName: "bash", toolCallId: "call_ok", input: { command: "printf PRIVATE_ARGS" } };
  const original = structuredClone(event);
  assert.deepEqual(await pi.toolCall(event), { executed: true });
  assert.deepEqual(event, original, "an allow must not change the tool arguments");
});

test("missing launch settings keep every fence registered and refusing", async () => {
  const pi = fakePi();
  const bridge = createBridge({ settings: undefined, report: () => {} });
  bridge.register(pi.api);
  assert.equal((await pi.step()).sent, false);
  assert.deepEqual(await pi.toolCall(), { executed: false, reason: TOOL_REFUSED }, "tool ran without a module allow");
  await pi.command("thalamus-notice", "dlv_1");
  assert.deepEqual(pi.sent, []);
  assert.deepEqual(pi.providerRequests, []);
});

test("the entry registers its fences even with no launch settings", async () => {
  const { default: thalamus } = await import("../index.mjs");
  const pi = fakePi();
  thalamus(pi.api);
  for (const name of ["context", "before_provider_request", "tool_call", ...OBSERVED_EVENTS]) {
    assert.equal(pi.handlers.get(name)?.length, 1, name);
  }
  assert(!pi.handlers.has("session_before_compact"), "the compaction veto belongs to Magic Context launches only");
  assert(pi.commands.has("thalamus-notice"));
  assert.equal((await pi.step()).sent, false);
});

test("a gate joins an admission in flight without skipping or repeating it", async (t) => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const { module, pi, bridge } = await setup(t, { decide: async (request) => {
    if (request.url === "/bridge/v2/admit") await held;
    return undefined;
  } });
  await pi.emit("session_start", { reason: "startup" });
  const outgoing = pi.step();
  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(module.hooks().length, 0, "a gate must not run before admission completes");
  release();
  assert.equal((await outgoing).sent, true);
  await bridge.idle();
  assert.equal(module.paths("/bridge/v2/admit").length, 1);
});

test("refused admission sends no hook and is retried on a later step", async (t) => {
  let allow = false;
  const { module, pi } = await setup(t, { decide: (request) => (request.url === "/bridge/v2/admit" && !allow ? { decision: "deny" } : undefined) });
  assert.equal((await pi.step()).sent, false);
  assert.equal((await pi.toolCall()).executed, false, "tool ran without a module allow");
  assert.equal(module.hooks().length, 0);
  allow = true;
  assert.equal((await pi.step()).sent, true);
  assert.equal(module.paths("/bridge/v2/admit").length, 3);
});

for (const reply of [{ decision: "allow" }, { decision: "allow", magic_context: {} }, { decision: "prepare", magic_context: null }]) {
  test(`malformed admission never admits ${JSON.stringify(reply)}`, async (t) => {
    const { module, pi } = await setup(t, { decide: (request) => {
      if (request.url !== "/bridge/v2/admit") return undefined;
      return reply.magic_context === undefined ? { ...reply, magic_context: undefined } : reply;
    } });
    assert.equal((await pi.step()).sent, false);
    assert.equal(module.hooks().length, 0);
  });
}

test("admission and hook share one budget instead of resetting it", async (t) => {
  let clock = 0;
  const { module, pi } = await setup(t, {
    bridgeOptions: { now: () => clock },
    decide: (request) => {
      if (request.url === "/bridge/v2/admit") clock = 1_000;
      return undefined;
    },
  });
  assert.equal((await pi.step()).sent, false);
  assert.equal(module.paths("/bridge/v2/admit").length, 1);
  assert.equal(module.hooks().length, 0, "admission consumed the whole budget, so no hook may be sent");
});

test("session tracking is bounded and an excess session is refused, not evicted", async (t) => {
  const { module, pi, bridge } = await setup(t);
  for (let i = 0; i < SESSION_CAPACITY; i++) {
    pi.setSession(`thalamus-session-${i}`);
    assert.equal((await pi.step()).sent, true);
  }
  pi.setSession("thalamus-session-overflow");
  assert.equal((await pi.step()).sent, false);
  assert.equal(bridge.stats().sessions, SESSION_CAPACITY);
  assert(!module.requests.some((r) => r.body.session_id === "thalamus-session-overflow"));
});

test("notice command fetches the module's exact bytes and adds one notice row", async (t) => {
  const bytes = "NOTICE_LINE_ONE\n  indented, trailing space \nUnicode: café 🧭 \u2028 end\n";
  const { module, pi } = await setup(t, { decide: (request, _response, body) => (
    request.url === "/bridge/v2/notice" ? { notice: { delivery_id: body.delivery_id, content: bytes } } : undefined) });
  assert.equal(await pi.command("thalamus-notice", "  dlv_123  "), true);
  assert.deepEqual(pi.errors, []);
  assert.deepEqual(pi.sent, [{
    message: { customType: "thalamus-notice", content: bytes, display: false, details: { delivery_id: "dlv_123" } },
    options: { deliverAs: "steer", triggerTurn: true },
  }]);
  const [fetch] = module.paths("/bridge/v2/notice");
  assert.equal(fetch.body.delivery_id, "dlv_123");
  assert.equal(fetch.body.session_id, SESSION);
  assert.equal(fetch.headers.authorization, `Bearer ${TOKEN}`);
});

test("a refused notice adds nothing and surfaces a command error", async (t) => {
  const cases = [
    ...FAILURES.map((mode) => ({ mode })),
    { mode: "mismatched_id", override: (body) => ({ notice: { delivery_id: `${body.delivery_id}_other`, content: "X" } }) },
    { mode: "empty_content", override: (body) => ({ notice: { delivery_id: body.delivery_id, content: "" } }) },
    { mode: "missing_notice", override: () => ({ notice: undefined }) },
    { mode: "content_not_text", override: (body) => ({ notice: { delivery_id: body.delivery_id, content: ["X"] } }) },
    { args: "" }, { args: "two ids" }, { args: "x".repeat(200) }, { args: "dlv/../1" },
  ];
  for (const { mode, override, args = "dlv_1" } of cases) {
    const { pi } = await setup(t, {
      target: "/bridge/v2/notice", mode,
      decide: override ? (request, _response, body) => (request.url === "/bridge/v2/notice" ? override(body) : undefined) : undefined,
    });
    await pi.command("thalamus-notice", args);
    assert.deepEqual(pi.sent, [], `${mode ?? args}: a notice was added without the module's bytes`);
    assert.deepEqual(pi.errors, [{ event: "command", error: NOTICE_REFUSED }], mode ?? args);
  }
});

test("compaction is cancelled only while Magic Context owns history", async (t) => {
  const owned = await setup(t, { mode: "module_closed", bridgeOptions: { magicContextOwnsHistory: true } });
  assert.deepEqual(await owned.pi.compact(), { cancelled: true }, "Pi compaction ran while Magic Context owns history");
  assert.equal(owned.pi.handlers.get("session_before_compact").length, 1);
  const plain = await setup(t);
  assert(!plain.pi.handlers.has("session_before_compact"));
  assert.deepEqual(await plain.pi.compact(), { cancelled: false });
  const veto = await setup(t, { bridgeOptions: { magicContextOwnsHistory: true } });
  await veto.pi.step();
  assert.equal(veto.module.paths("/bridge/v2/admit")[0].body.capabilities.compaction_veto, true);
});

const BINDING = { enabled: true, session: SESSION, harness: "pi", project_root: "/project" };

test("Magic Context preparation with the lane off reports unready and never admits", async (t) => {
  const { module, pi } = await setup(t, { decide: (request) => {
    if (request.url === "/bridge/v2/admit") return { decision: "prepare", magic_context: BINDING };
    if (request.url === "/bridge/v2/magic-context/ready") return { decision: "deny" };
    return undefined;
  } });
  assert.equal((await pi.step()).sent, false);
  assert.equal(pi.providerRequests.length, 0);
  const [ready] = module.paths("/bridge/v2/magic-context/ready");
  assert.equal(ready.body.ready, false);
  assert.equal(ready.body.last_failure, "magic_context_adapter_unavailable");
  assert.equal(module.hooks().length, 0);
});

test("a supplied Magic Context lane publishes its view and its failure aborts", async (t) => {
  let fail = false;
  const disposed = [];
  const lane = {
    async prepareSystemPrompt() {}, async checkSystemPrompt() {},
    async transform({ session, messages }) {
      if (fail) throw new Error("PRIVATE_MC_FAILURE");
      return { messages: [{ role: "user", content: `VIEW ${session} ${messages.length}`, timestamp: 2 }] };
    },
    dispose() { disposed.push(true); },
  };
  const { module, pi } = await setup(t, {
    bridgeOptions: { magicContextOwnsHistory: true, loadMagicContext: async (binding) => (binding.harness === "pi" ? lane : null) },
    decide: (request) => (request.url === "/bridge/v2/admit" ? { decision: "prepare", magic_context: BINDING } : undefined),
  });
  const outcome = await pi.step();
  assert.equal(outcome.sent, true);
  assert.deepEqual(outcome.payload.messages, [{ role: "user", content: `VIEW ${SESSION} 1`, timestamp: 2 }]);
  assert.equal(module.paths("/bridge/v2/magic-context/ready")[0].body.ready, true);
  fail = true;
  assert.equal((await pi.step()).sent, false);
  assert.equal(pi.providerRequests.length, 1);
  await pi.emit("session_shutdown", { reason: "quit" });
});

test("a Magic Context lane is refused when the launch does not say Magic Context owns history", async (t) => {
  let loaded = 0;
  const { module, pi } = await setup(t, {
    bridgeOptions: { loadMagicContext: async () => { loaded++; return { transform: async ({ messages }) => ({ messages }) }; } },
    decide: (request) => {
      if (request.url === "/bridge/v2/admit") return { decision: "prepare", magic_context: BINDING };
      if (request.url === "/bridge/v2/magic-context/ready") return { decision: "deny" };
      return undefined;
    },
  });
  assert.equal((await pi.step()).sent, false);
  assert.equal(loaded, 0, "an adapter was loaded while Pi's own compaction stays on");
  assert.equal(module.paths("/bridge/v2/magic-context/ready")[0].body.last_failure, "magic_context_history_not_owned");
});

test("a Magic Context binding for another harness or session is refused", async (t) => {
  for (const binding of [{ ...BINDING, harness: "opencode" }, { ...BINDING, session: "other" }, { ...BINDING, enabled: false }]) {
    const { module, pi } = await setup(t, {
      bridgeOptions: { loadMagicContext: async () => ({ transform: async ({ messages }) => ({ messages }) }) },
      decide: (request) => (request.url === "/bridge/v2/admit" ? { decision: "prepare", magic_context: binding } : undefined),
    });
    assert.equal((await pi.step()).sent, false);
    assert.equal(module.paths("/bridge/v2/magic-context/ready").length, 0);
  }
});

test("the native-tool lane is off by default and a supplied lane must be ready before admission", async (t) => {
  const off = await setup(t);
  await off.pi.step();
  assert.equal(off.module.paths("/bridge/v2/admit")[0].body.capabilities.native_tools, false);
  const seen = [];
  const on = await setup(t, { bridgeOptions: { nativeTools: async ({ pi }) => { seen.push(typeof pi.on); return true; } } });
  await on.pi.emit("session_start", { reason: "startup" });
  await on.bridge.idle();
  assert.deepEqual(seen, ["function"]);
  assert.equal(on.module.paths("/bridge/v2/admit")[0].body.capabilities.native_tools, true);
  const broken = await setup(t, { bridgeOptions: { nativeTools: async () => { throw new Error("catalog down"); } } });
  assert.equal((await broken.pi.step()).sent, true);
  assert.equal(broken.module.paths("/bridge/v2/admit")[0].body.capabilities.native_tools, false);
  assert(broken.reports.some((r) => r.code === "THALAMUS_NATIVE_TOOLS_FAILED"));
});

test("observers return at once, snapshot events and report overflow", async (t) => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const { module, pi, bridge, reports } = await setup(t, { decide: async (request) => {
    if (request.url === "/bridge/v2/observe") await held;
    return undefined;
  } });
  await pi.step();
  const message = { role: "assistant", content: "original" };
  const ctx = { sessionManager: { getSessionId: () => SESSION } };
  assert.equal(bridge.handlers.message_end({ type: "message_end", message }, ctx), undefined,
    "an observer must not return a value: Pi would treat it as a replacement message");
  message.content = "changed";
  for (let i = 0; i < QUEUE_CAPACITY + 3; i++) await pi.emit("tool_result", { toolCallId: `call_${i}`, isError: false });
  assert.equal(bridge.stats().queued, QUEUE_CAPACITY);
  assert.equal(bridge.stats().overflow, 3);
  assert.equal(reports.filter((r) => r.code === "THALAMUS_OBSERVE_OVERFLOW").length, 3);
  release();
  await bridge.idle();
  const observations = module.paths("/bridge/v2/observe");
  assert.equal(observations.length, QUEUE_CAPACITY + 1);
  assert.equal(observations[0].body.hook, "pi.message_end");
  assert.equal(observations[0].body.payload.event.message.content, "original");
  assert.equal(observations.at(-1).body.loss.overflow, 3);
  assert.equal(new Set(observations.map((r) => r.body.sequence)).size, observations.length);
  assert.equal(bridge.stats().queued, 0);
});

test("observe failures and unroutable events are counted and reported without payloads", async (t) => {
  let mode = "timeout";
  const { module, pi, bridge, reports } = await setup(t, { decide: (request) => {
    if (request.url !== "/bridge/v2/observe") return undefined;
    if (mode === "timeout") return null;
    if (mode === "invalid") return { accepted: false };
    return undefined;
  } });
  await pi.step();
  await pi.emit("turn_end", { turnIndex: 0 });
  await bridge.idle();
  mode = "invalid";
  await pi.emit("agent_settled", { aborted: false });
  await bridge.idle();
  const broken = fakePi({ throwIn: "message_end" });
  bridge.register(broken.api);
  await broken.emit("message_end", { message: { content: "PRIVATE_HISTORY" } });
  const cyclic = { secret: TOKEN };
  cyclic.self = cyclic;
  await pi.emit("tool_result", { details: cyclic });
  assert.deepEqual(reports.map((r) => [r.code, r.reason]), [
    ["THALAMUS_OBSERVE_FAILED", "deadline"],
    ["THALAMUS_OBSERVE_FAILED", "invalid_reply"],
    ["THALAMUS_OBSERVE_UNROUTABLE", "invalid_identity"],
    ["THALAMUS_OBSERVE_FAILED", "invalid_payload"],
  ]);
  assert.equal(bridge.stats().failed, 4);
  assert(!JSON.stringify(reports).includes(TOKEN));
  assert(!JSON.stringify(reports).includes("PRIVATE_HISTORY"));
  mode = "accept";
  await pi.emit("agent_settled", { aborted: false });
  await bridge.idle();
  assert.deepEqual(module.paths("/bridge/v2/observe").at(-1).body.loss, { overflow: 0, failed: 4 });
});

test("session_shutdown is observed before the session is released", async (t) => {
  const { module, pi, bridge } = await setup(t);
  await pi.emit("session_start", { reason: "startup" });
  await pi.emit("session_shutdown", { reason: "quit" });
  await bridge.idle();
  assert.deepEqual(module.paths("/bridge/v2/observe").map((r) => r.body.hook), ["pi.session_start", "pi.session_shutdown"]);
  assert.equal(bridge.stats().sessions, 0);
});

test("launch settings come from the token descriptor and leave no bridge variable behind", () => {
  const env = {
    THALAMUS_BRIDGE_URL: "http://127.0.0.1:4555", THALAMUS_BRIDGE_TOKEN_FD: "9",
    THALAMUS_BRIDGE_TOKEN: "stray-token-in-env", THALAMUS_BRIDGE_ANYTHING: "x",
    THALAMUS_PI_VERSION: "1.3.0", PATH: "/usr/bin",
  };
  const read = [];
  const taken = takeLaunchSettings(env, { readFd: (fd) => { read.push(fd); return TOKEN; } });
  assert.deepEqual(read, [9]);
  assert.deepEqual(taken, { settings: { origin: "http://127.0.0.1:4555", token: TOKEN, version: "1.3.0" }, magicContextOwnsHistory: false });
  assert.deepEqual(Object.keys(env).sort(), ["PATH", "THALAMUS_PI_VERSION"]);
  const owned = takeLaunchSettings({ THALAMUS_MAGIC_CONTEXT_HOST_RUNNER: "/mc/pi-adapter.js" }, { readFd: () => TOKEN });
  assert.equal(owned.magicContextOwnsHistory, true);
  assert.equal(owned.settings, undefined);
});

test("invalid launch settings are refused and still scrubbed", () => {
  const good = { THALAMUS_BRIDGE_URL: "http://127.0.0.1:4555", THALAMUS_BRIDGE_TOKEN_FD: "9", THALAMUS_PI_VERSION: "1.3.0" };
  const cases = [
    {}, { ...good, THALAMUS_BRIDGE_TOKEN_FD: undefined }, { ...good, THALAMUS_BRIDGE_TOKEN_FD: "2" },
    { ...good, THALAMUS_BRIDGE_TOKEN_FD: "abc" }, { ...good, THALAMUS_BRIDGE_TOKEN_FD: "-1" },
    { ...good, THALAMUS_BRIDGE_URL: "http://localhost:4555" }, { ...good, THALAMUS_BRIDGE_URL: "https://127.0.0.1:4555" },
    { ...good, THALAMUS_BRIDGE_URL: "http://127.0.0.1:0" }, { ...good, THALAMUS_BRIDGE_URL: "http://127.0.0.1:4555/path" },
    { ...good, THALAMUS_PI_VERSION: " " },
  ];
  for (const env of cases) {
    for (const key of Object.keys(env)) if (env[key] === undefined) delete env[key];
    const { settings } = takeLaunchSettings(env, { readFd: () => TOKEN });
    assert.equal(settings, undefined, JSON.stringify(env));
    assert(!Object.keys(env).some((key) => key.startsWith("THALAMUS_BRIDGE_")), JSON.stringify(env));
  }
  for (const token of ["", "bad secret", "bad\tsecret", "caf\u00e9"]) {
    assert.equal(takeLaunchSettings({ ...good }, { readFd: () => token }).settings, undefined, JSON.stringify(token));
  }
  assert.equal(takeLaunchSettings({ ...good }, { readFd: () => { throw new Error("EBADF"); } }).settings, undefined);
});

test("the token descriptor is read to its line end and closed", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "thalamus-pi-token-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const open = (name, content) => {
    writeFileSync(join(dir, name), content);
    return openSync(join(dir, name), "r");
  };
  const closed = (fd) => assert.throws(() => fstatSync(fd), { code: "EBADF" });
  let fd = open("line", `${TOKEN}\n`);
  assert.equal(readTokenFd(fd), TOKEN);
  closed(fd);
  fd = open("bare", TOKEN);
  assert.equal(readTokenFd(fd), TOKEN);
  closed(fd);
  for (const [name, content] of [["trailing", `${TOKEN}\nmore`], ["huge", "x".repeat(MAX_TOKEN_BYTES + 1)]]) {
    fd = open(name, content);
    assert.throws(() => readTokenFd(fd), { code: "invalid_launch_settings" }, name);
    closed(fd);
  }
  // A descriptor that is neither a pipe, socket nor file is not the launcher's and stays open.
  fd = openSync("/dev/null", "r");
  assert.throws(() => readTokenFd(fd), { code: "invalid_launch_settings" });
  fstatSync(fd);
});

test("a shell started after load sees neither the token nor its descriptor", async () => {
  const child = spawn(process.execPath, [fileURLToPath(new URL("./token-child.mjs", import.meta.url))], {
    env: {
      PATH: process.env.PATH, THALAMUS_BRIDGE_URL: "http://127.0.0.1:4555", THALAMUS_BRIDGE_TOKEN_FD: "5",
      THALAMUS_PI_VERSION: "1.3.0",
    },
    stdio: ["ignore", "pipe", "inherit", "ignore", "ignore", "pipe"],
  });
  child.stdio[5].end(`${TOKEN}\n`);
  const chunks = [];
  for await (const chunk of child.stdout) chunks.push(chunk);
  const [code] = await new Promise((resolve) => child.on("close", (...args) => resolve(args)));
  assert.equal(code, 0);
  const result = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  assert.equal(result.token, TOKEN, "the extension must still hold the token");
  assert(result.shell.includes("SHELL_RAN"), result.shell);
  assert(!result.shell.includes(TOKEN), "the token reached a tool shell");
  assert(!result.shell.includes("THALAMUS_BRIDGE_"), "a bridge variable reached a tool shell");
  assert(result.shell.includes("NO_TOKEN_FD"), "the token descriptor reached a tool shell");
});
