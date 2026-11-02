import assert from "node:assert/strict";
import test from "node:test";
import thalamus from "../index.mjs";
import { createBridge, QUEUE_CAPACITY, SESSION_CAPACITY } from "../bridge.mjs";
import { BRIDGE_PROTOCOLS, CAPABILITIES, DEADLINE_MS, MAX_BYTES, PLUGIN_VERSION, within } from "../transport.mjs";
import { envFor, fakeModule, history, httpServer, json, tool, observeCall } from "./helpers.mjs";
import { deadlineControl } from "./deadline-control.mjs";

function bridge(url, options = {}) {
  const reports = [];
  return { ...createBridge({ env: envFor(url), report: (entry) => reports.push(entry), ...options }), reports };
}

async function moduleFor(t, decide) {
  const module = await fakeModule(decide);
  t.after(() => module.close());
  return module;
}

async function runnerModuleFor(t) {
  const requests = [];
  let arrived;
  const batch = new Promise((resolve) => { arrived = resolve; });
  const module = await httpServer(async (request, response, body) => {
    requests.push({ path: request.url, body });
    if (request.url === "/bridge/v2/admit") {
      json(response, {
        protocol_version: 2, request_id: body.request_id, decision: "allow", runner_managed: true,
      });
      return;
    }
    if (request.url.includes("/watch?")) return;
    const reply = { protocol_version: 4, request_id: body.request_id };
    if (request.url === "/bridge/v4/shim/open") {
      json(response, { ...reply, lineage: "l1", first_ordinal: 0, cut: null, render_tags: false,
        view: {view_version: 0, edits: []} });
      return;
    }
    assert.equal(request.url, "/bridge/v4/shim/batch");
    json(response, {
      ...reply,
      accepted: true,
      assigned: body.messages.map((m, ordinal) => ({ mid: m.mid, ordinal })),
      ...(body.refusal ? { refusal: body.refusal } : {}),
    });
    arrived();
  });
  t.after(() => module.close());
  return { ...module, requests, batch };
}

const send = (b, output = history()) => b.hooks["experimental.chat.messages.transform"]({}, output);
const execute = (b, args = tool()) => { observeCall(b, args[0]); return b.hooks["tool.execute.before"](...args); };
const modelRefusal = { message: "THALAMUS_MODEL_SEND_REFUSED", retryable: true };
const toolRefusal = { message: "THALAMUS_TOOL_REFUSED", retryable: true };

function created(b, sessionID = "ses_test") {
  b.hooks.event({ event: { type: "session.created", properties: { info: { id: sessionID } } } });
}

test("routing relays account choices and reports only for a served runner session", async (t) => {
  let reported;
  const reportArrived = new Promise((resolve) => { reported = resolve; });
  const module = await moduleFor(t, (req, _res, body) => {
    if (req.url === "/bridge/v2/routing") {
      if (body.op === "report") reported(body);
      return { choice: { account_id: "a", credential_id: "c" } };
    }
    return { runner_managed: true };
  });
  const b = bridge(module.url);
  const routing = globalThis[Symbol.for("cortexkit.routing")];
  assert.equal(routing("ses_test"), null);
  created(b);
  await b.idle();
  assert.equal(routing("not_served"), null);
  const handle = routing("ses_test");
  assert.deepEqual(await handle.accountFor({ provider: "anthropic", modelId: "opus" }),
    { account_id: "a", credential_id: "c" });
  const request = module.requests.find((r) => r.path === "/bridge/v2/routing");
  assert.equal(request.body.session_id, "ses_test");
  assert.equal(request.body.provider, "anthropic");
  assert.equal(request.body.model, "opus");
  assert.equal("hold_wait_max_s" in request.body, false, "no cap unless the plugin gives one");
  assert.equal(request.headers.authorization, "Bearer private-test-token");
  await handle.accountFor({ provider: "anthropic", modelId: "opus", hold_wait_max_s: 120 });
  const capped = module.requests.filter((r) => r.path === "/bridge/v2/routing").at(-1);
  assert.equal(capped.body.hold_wait_max_s, 120);
  assert.equal(handle.report({ account_id: "a", outcome: "served", headers: {} }), undefined);
  assert.equal((await reportArrived).sequence, 1);
  assert.doesNotThrow(() => handle.report({ toJSON() { throw Error("bad report"); } }));
  b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: "ses_test" } } } });
  assert.equal(routing("ses_test"), null);
  assert.equal(await handle.accountFor({ provider: "anthropic", modelId: "opus" }), null);
});

test("routing accountFor resolves null after two seconds without an answer", async (t) => {
  const module = await moduleFor(t, (req) => req.url === "/bridge/v2/routing" ? null : { runner_managed: true });
  const b = bridge(module.url);
  created(b);
  await b.idle();
  const handle = globalThis[Symbol.for("cortexkit.routing")]("ses_test");
  const started = performance.now();
  assert.equal(await handle.accountFor({ provider: "anthropic", modelId: "opus" }), null);
  assert(performance.now() - started >= 1900);
  assert(performance.now() - started < 3000);
  assert.doesNotThrow(() => handle.report({ account_id: "a", outcome: "auth_failed" }));
});

test("routing accountFor honours a shorter caller deadline and caps a longer one", async (t) => {
  const module = await moduleFor(t, (req) => req.url === "/bridge/v2/routing" ? null : { runner_managed: true });
  const b = bridge(module.url);
  created(b);
  await b.idle();
  const handle = globalThis[Symbol.for("cortexkit.routing")]("ses_test");
  let started = performance.now();
  assert.equal(await handle.accountFor({ provider: "openai", modelId: "gpt" }, { deadlineMs: 200 }), null);
  assert(performance.now() - started < 1000, "a 200 ms deadline waited too long");
  started = performance.now();
  assert.equal(await handle.accountFor({ provider: "openai", modelId: "gpt" }, { deadlineMs: 60000 }), null);
  assert(performance.now() - started < 3000, "a long deadline was not capped at two seconds");
  assert.equal(handle.report({ account_id: "a", outcome: "served" }, { deadlineMs: 50 }), undefined);
});

test("routing refuses non-runner sessions and swallows transport and decode failures", async (t) => {
  const ordinary = await moduleFor(t);
  const unserved = bridge(ordinary.url);
  created(unserved);
  await unserved.idle();
  assert.equal(globalThis[Symbol.for("cortexkit.routing")]("ses_test"), null);
  let mode = "null";
  const module = await moduleFor(t, (req, res) => {
    if (req.url !== "/bridge/v2/routing") return { runner_managed: true };
    if (mode === "null") return { choice: null };
    if (mode === "malformed") return { choice: { account_id: 3 } };
    res.writeHead(503); res.end(); return null;
  });
  const b = bridge(module.url);
  created(b);
  await b.idle();
  const handle = globalThis[Symbol.for("cortexkit.routing")]("ses_test");
  for (mode of ["null", "malformed", "unavailable"]) {
    assert.equal(await handle.accountFor({ provider: "anthropic", modelId: "opus" }), null);
    assert.equal(handle.report({ account_id: "a", outcome: "auth_failed" }), undefined);
  }
  assert.equal(await handle.accountFor(null), null);
});

for (const { name, config, refused } of [
  { name: "absent_auto_compaction_refuses", config: { compaction: { prune: false } }, refused: true },
  { name: "enabled_auto_compaction_refuses", config: { compaction: { auto: true, prune: false } }, refused: true },
  { name: "enabled_host_pruning_refuses", config: { compaction: { auto: false, prune: true } }, refused: true },
  { name: "host_compaction_disabled_allows_steps", config: { compaction: { auto: false, prune: false } }, refused: false },
]) {
  test(name, async (t) => {
    const module = await runnerModuleFor(t);
    const b = bridge(module.url);
    t.after(() => b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: "ses_test" } } } }));
    b.hooks.config(config);
    if (name === "absent_auto_compaction_refuses") b.hooks.config(config);

    if (refused) {
      await assert.rejects(send(b), {
        message: modelRefusal.message,
        reason: "runner_view_unavailable",
        detail: "host_compaction_enabled",
      }, "OpenCode compaction must refuse the managed model step");
    } else {
      await send(b);
    }

    await module.batch;
    const steps = module.requests.filter((request) => request.path === "/bridge/v4/shim/batch");
    assert.equal(steps.length, 1, "the runner step must reach the module once");
    assert.equal(steps[0].body.refusal?.detail, refused ? "host_compaction_enabled" : undefined);
    if (refused) {
      assert.deepEqual(steps[0].body.messages, [], "unsafe host history must not be ingested");
      assert.deepEqual(steps[0].body.steps, []);
      assert.equal(module.requests.some((request) => request.path === "/bridge/v2/hook"), false);
      assert.equal(b.reports.filter((report) => report.code === "THALAMUS_HOST_COMPACTION_ENABLED").length, 1);
    } else {
      assert.equal(b.reports.length, 0);
    }
  });
}

test("a private resumed session is admitted before its first prompt without a created event", async (t) => {
  const module = await moduleFor(t);
  const b = bridge(module.url, { env: { ...envFor(module.url), THALAMUS_BRIDGE_RESUME_SESSION: "ses_test" } });
  await b.initializeNativeTools();
  const admissions = module.requests.filter((r) => r.path === "/bridge/v2/admit");
  assert.equal(admissions.length, 1);
  assert.equal(admissions[0].body.session_id, "ses_test");
  await send(b);
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/admit").length, 1);
});

test("admission on session start authenticates all calls and leaves admitted history unchanged", async (t) => {
  const module = await moduleFor(t);
  const b = bridge(module.url);
  const output = history();
  const original = structuredClone(output);
  created(b);
  await send(b, output);
  await execute(b);
  await b.idle();
  assert.deepEqual(output, original);
  const admissions = module.requests.filter((r) => r.path === "/bridge/v2/admit");
  assert.equal(admissions.length, 1);
  assert.equal(admissions[0].body.plugin_version, PLUGIN_VERSION);
  // Every protocol the plugin speaks, so a module built for others refuses it at launch.
  assert.deepEqual(admissions[0].body.bridge_protocols, { bridge: 2, shim: 3, window: 4 });
  assert.deepEqual(admissions[0].body.bridge_protocols, BRIDGE_PROTOCOLS);
  assert.equal(admissions[0].body.opencode_version, "1.18.35");
  assert.deepEqual(admissions[0].body.capabilities, CAPABILITIES);
  for (const request of module.requests) {
    assert.equal(request.headers.authorization, "Bearer private-test-token");
    assert.equal(request.headers["content-type"], "application/json");
    assert.equal(request.body.session_id, "ses_test");
  }
  assert.equal(new Set(module.requests.map((r) => r.body.request_id)).size, module.requests.length);
  const gates = module.requests.filter((r) => r.path === "/bridge/v2/hook");
  assert.deepEqual(gates[0].body.payload, { message_ids: ["msg_test"], message_count: 1 });
  assert.deepEqual(gates[1].body.payload, { tool: "bash", call_id: "prt_call_test", args: tool()[1].args });
  assert(!JSON.stringify(gates[0]).includes("PRIVATE_HISTORY"));
  assert.deepEqual(b.reports, []);
});

test("a gate races session-start admission without skipping it or duplicating it", async (t) => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const module = await moduleFor(t, async (req) => {
    if (req.url === "/bridge/v2/admit") await held;
    return {};
  });
  const b = bridge(module.url);
  created(b);
  const outgoing = send(b);
  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/hook").length, 0);
  release();
  await outgoing;
  await b.idle();
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/admit").length, 1);
});

test("refused admission never sends a hook and can retry on a later turn", async (t) => {
  let allow = false;
  const module = await moduleFor(t, () => ({ decision: allow ? "allow" : "deny" }));
  const b = bridge(module.url);
  await assert.rejects(send(b), modelRefusal);
  await assert.rejects(execute(b), toolRefusal);
  assert(module.requests.every((r) => r.path === "/bridge/v2/admit"));
  allow = true;
  await send(b);
});

test("each model step needs a new allow even after successful admission", async (t) => {
  let deny = false;
  const module = await moduleFor(t, (req) => ({ decision: req.url === "/bridge/v2/hook" && deny ? "deny" : "allow" }));
  const b = bridge(module.url);
  await send(b);
  deny = true;
  await assert.rejects(send(b), modelRefusal);
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/hook").length, 2);
});

test("module tool refusal rejects execution without changing args", async (t) => {
  const module = await moduleFor(t, (_req, _res, body) => ({ decision: body.hook === "tool.execute.before" ? "deny" : "allow" }));
  const b = bridge(module.url);
  const args = tool();
  const original = structuredClone(args);
  await assert.rejects(execute(b, args), toolRefusal);
  assert.deepEqual(args, original);
});

function deadlineOnExecutionGate(t, clock) {
  const fetch = globalThis.fetch;
  let calls = 0;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (String(url).endsWith("/bridge/v2/hook") && JSON.parse(options.body).hook === "tool.execute.before") {
      calls++;
      clock.value += DEADLINE_MS;
      return Promise.reject(new Error("module reply missed the execution budget"));
    }
    return fetch(url, options);
  });
  return () => calls;
}

test("invalid_reporter_preserves_absent_tool_error_when_execution_gate_misses_deadline", async (t) => {
  const module = await moduleFor(t);
  const clock = { value: 0 };
  const b = bridge(module.url, { now: () => clock.value });
  await send(b);
  const calls = deadlineOnExecutionGate(t, clock);
  const input = { sessionID: "ses_test", tool: "invalid", callID: "call_absent" };
  const output = { args: { tool: "todowrite", error: "Model tried to call unavailable tool 'todowrite'." } };
  const original = structuredClone(output);
  // OpenCode 1.18.35's invalid.ts execute only formats params.error. Model the
  // same hook-before-execute boundary without executing any requested tool.
  const result = await Promise.resolve(execute(b, [input, output])).then(() =>
    `The arguments provided to the tool are invalid: ${output.args.error}`,
  (error) => error.message);
  assert.equal(result, "The arguments provided to the tool are invalid: Model tried to call unavailable tool 'todowrite'.");
  assert.deepEqual(output, original);
  assert.equal(calls(), 0);
});

test("real_tool_execution_gate_deadline_still_refuses_without_executing", async (t) => {
  const module = await moduleFor(t);
  const clock = { value: 0 };
  const b = bridge(module.url, { now: () => clock.value });
  await send(b);
  const calls = deadlineOnExecutionGate(t, clock);
  const args = tool();
  const original = structuredClone(args);
  let executed = false;
  await assert.rejects(Promise.resolve(execute(b, args)).then(() => { executed = true; }),
    { ...toolRefusal, reason: "deadline" });
  assert.equal(calls(), 1);
  assert.equal(executed, false);
  assert.deepEqual(args, original);
});

for (const phase of ["admission", "model", "tool"]) {
  test(`${phase} timeout refuses with deadline before any hook is sent`, async (t) => {
    const deadline = deadlineControl(t);
    const module = await moduleFor(t, (req) => {
      if (req.url !== "/bridge/v2/admit") return {};
      deadline.arrived();
      return null;
    });
    const b = bridge(module.url);
    if (phase === "admission") created(b);
    const expected = phase === "tool" ? toolRefusal : modelRefusal;
    const refused = assert.rejects(phase === "tool" ? execute(b) : send(b), { ...expected, reason: "deadline" });
    await deadline.ready;
    deadline.expire();
    await refused;
    await b.idle();
    deadline.restore();
    assert(module.requests.some((r) => r.path === "/bridge/v2/admit"));
    assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/hook").length, 0);
  });
}

test("admission time and hook time share a budget rather than resetting it", async (t) => {
  let clock = 0;
  const module = await moduleFor(t, (req) => {
    if (req.url === "/bridge/v2/admit") clock = DEADLINE_MS;
    return {};
  });
  const b = bridge(module.url, { now: () => clock });
  const outcome = await send(b).then(() => null, (error) => error);
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/admit").length, 1);
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/hook").length, 0,
    "admission consumed the whole budget, so the hook request must not be sent");
  assert.equal(outcome?.message, modelRefusal.message);
  assert.equal(outcome?.retryable, true);
  assert.equal(outcome?.reason, "deadline");
});

test("partial response body cannot bypass the hook deadline", async (t) => {
  const deadline = deadlineControl(t, "/bridge/v2/hook");
  const module = await moduleFor(t, (req, res) => {
    if (req.url === "/bridge/v2/hook") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.write('{"protocol_version":2,');
      return null;
    }
    return {};
  });
  const b = bridge(module.url);
  const refused = assert.rejects(send(b), modelRefusal);
  await deadline.ready;
  deadline.expire();
  await refused;
  deadline.restore();
});

test("unreachable module refuses both gates and reports observe failure", async (t) => {
  const module = await fakeModule();
  await module.close();
  const b = bridge(module.url);
  await assert.rejects(send(b), modelRefusal);
  await assert.rejects(execute(b), toolRefusal);
  b.hooks["tool.execute.after"](...tool());
  await b.idle();
  assert.equal(b.reports[0].code, "THALAMUS_OBSERVE_FAILED");
  // The assistant info, tool part and after-hook are three distinct observations.
  assert.equal(b.stats().failed, 3);
});

for (const invalid of [
  {}, envFor("http://localhost:12345"), envFor("https://127.0.0.1:12345"),
  envFor("http://127.0.0.1:0"), envFor("http://127.0.0.1:12345/path"),
  { ...envFor("http://127.0.0.1:12345"), THALAMUS_BRIDGE_TOKEN: "" },
  { ...envFor("http://127.0.0.1:12345"), THALAMUS_BRIDGE_TOKEN: "bad\nsecret" },
  // Even the right token in the environment refuses: there the model's shell could read it.
  { ...envFor("http://127.0.0.1:12345"), THALAMUS_BRIDGE_TOKEN: "private-test-token" },
  { ...envFor("http://127.0.0.1:12345"), THALAMUS_OPENCODE_VERSION: "" },
  // A token descriptor that is stdio or not a number refuses.
  { ...envFor("http://127.0.0.1:12345"), THALAMUS_BRIDGE_TOKEN_FD: "1" },
  { ...envFor("http://127.0.0.1:12345"), THALAMUS_BRIDGE_TOKEN_FD: "three" },
]) {
  test(`invalid launch settings preserve the loaded refusal hooks (${JSON.stringify(invalid)})`, async () => {
    const b = createBridge({ env: invalid, report: () => {} });
    await assert.rejects(send(b), modelRefusal);
    await assert.rejects(execute(b), toolRefusal);
  });
}

test("v1 entry exports one plugin and captures system prompts before admission", async () => {
  const entry = await import("../index.mjs");
  assert.deepEqual(Object.keys(entry), ["default"]);
  const hooks = await thalamus({});
  assert.equal(typeof hooks["experimental.chat.messages.transform"], "function");
  assert(!("tool" in hooks));
  assert.equal(typeof hooks["experimental.chat.system.transform"], "function");
  const output = { system: ["host system"] };
  await hooks["experimental.chat.system.transform"]({ sessionID: "ses_missing" }, output);
  assert.deepEqual(output.system, ["host system"], "capturing before admission changed the host prompt");
});

for (const reply of [
  { decision: "unknown" }, { decision: true }, { request_id: "wrong" }, { protocol_version: 1 },
]) {
  test(`invalid hook reply ${JSON.stringify(reply)} refuses both gates`, async (t) => {
    const module = await moduleFor(t, (req) => req.url === "/bridge/v2/hook" ? reply : {});
    const b = bridge(module.url);
    await assert.rejects(send(b), modelRefusal);
    await assert.rejects(execute(b), toolRefusal);
  });
}

test("malformed admission never becomes an admitted session", async (t) => {
  const module = await moduleFor(t, () => ({ request_id: "wrong" }));
  const b = bridge(module.url);
  await assert.rejects(send(b), modelRefusal);
  assert(module.requests.every((r) => r.path === "/bridge/v2/admit"));
});

for (const mode of ["http-error", "invalid-json", "oversized"]) {
  test(`${mode} response applies both gate defaults`, async (t) => {
    const module = await moduleFor(t, (req, res, body) => {
      if (req.url !== "/bridge/v2/hook") return {};
      if (mode === "http-error") json(res, { decision: "allow" }, 401);
      if (mode === "invalid-json") res.end("not JSON");
      if (mode === "oversized") json(res, { protocol_version: 2, request_id: body.request_id, decision: "allow", padding: "x".repeat(MAX_BYTES) });
      return null;
    });
    const b = bridge(module.url);
    await assert.rejects(send(b), modelRefusal);
    await assert.rejects(execute(b), toolRefusal);
  });
}

test("redirects never forward the per-session credential", async (t) => {
  let leaked = 0;
  const sink = await httpServer((_req, res) => { leaked++; json(res, {}); });
  t.after(() => sink.close());
  const module = await moduleFor(t, (_req, res) => {
    res.writeHead(307, { Location: sink.url });
    res.end();
    return null;
  });
  const b = bridge(module.url);
  await assert.rejects(send(b), modelRefusal);
  await assert.rejects(execute(b), toolRefusal);
  assert.equal(leaked, 0);
});

test("missing and mixed-session model identities and invalid tool input refuse locally", async (t) => {
  const module = await moduleFor(t);
  const b = bridge(module.url);
  for (const output of [undefined, { messages: [] }, { messages: [{}] }, { messages: [...history().messages, ...history("other").messages] }]) {
    await assert.rejects(send(b, output ?? { messages: [{}] }), modelRefusal);
  }
  await assert.rejects(execute(b, [{ tool: "bash" }, { args: {} }]), toolRefusal);
  assert.equal(module.requests.length, 0);
});

test("cyclic or oversized tool args apply the gate default", async (t) => {
  const module = await moduleFor(t);
  const b = bridge(module.url);
  const cyclic = {};
  cyclic.self = cyclic;
  for (const args of [cyclic, { text: "x".repeat(MAX_BYTES) }]) {
    await assert.rejects(execute(b, [tool()[0], { args }]), toolRefusal);
  }
  assert(module.requests.every((r) => r.path === "/bridge/v2/admit"));
});

test("observe hooks are fire-and-forget, snapshot payloads and report overflow", async (t) => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const module = await moduleFor(t, async (req) => {
    if (req.url === "/bridge/v2/observe") await held;
    return {};
  });
  const b = bridge(module.url);
  await send(b);
  const output = { text: "original" };
  assert.equal(b.hooks["tool.execute.after"](tool()[0], output), undefined);
  output.text = "changed";
  for (let i = 0; i < QUEUE_CAPACITY + 3; i++) b.hooks["tool.execute.after"](...tool());
  assert.equal(b.stats().queued, QUEUE_CAPACITY);
  assert.equal(b.stats().overflow, 3);
  assert.equal(b.reports.filter((r) => r.code === "THALAMUS_OBSERVE_OVERFLOW").length, 3);
  release();
  await b.idle();
  const observations = module.requests.filter((r) => r.path === "/bridge/v2/observe");
  assert.equal(observations.length, QUEUE_CAPACITY + 1);
  assert.equal(observations[0].body.payload.output.text, "original");
  assert.equal(observations.at(-1).body.loss.overflow, 3);
  assert.equal(new Set(observations.map((r) => r.body.sequence)).size, observations.length);
  assert.equal(b.stats().queued, 0);
});

test("observe timeout and malformed acknowledgement are reported, not silent", async (t) => {
  const deadline = deadlineControl(t);
  let mode = "timeout";
  const module = await moduleFor(t, (req) => {
    if (req.url !== "/bridge/v2/observe") return {};
    deadline.arrived();
    return mode === "timeout" ? null : { accepted: false };
  });
  const b = bridge(module.url);
  await send(b);
  b.hooks["tool.execute.after"](...tool());
  await deadline.ready;
  deadline.expire();
  await b.idle();
  deadline.restore();
  mode = "invalid";
  b.hooks["tool.execute.after"](...tool());
  await b.idle();
  assert.deepEqual(b.reports.map((r) => r.code), ["THALAMUS_OBSERVE_FAILED", "THALAMUS_OBSERVE_FAILED"]);
  assert.deepEqual(b.reports.map((r) => r.reason), ["deadline", "invalid_reply"]);
  assert.equal(b.stats().failed, 2);
});

test("unscoped and unserializable observations report explicit loss without leaking payloads", async (t) => {
  const module = await moduleFor(t);
  const b = bridge(module.url);
  // A bus event that belongs to no session isn't an observation: nothing is lost.
  b.hooks.event({ event: { type: "global.event", properties: {} } });
  assert.equal(b.stats().failed, 0);
  assert.deepEqual(b.reports, []);
  // One that names a session the plugin can't use is reported as loss.
  b.hooks.event({ event: { type: "message.updated", properties: { sessionID: "" } } });
  const cyclic = { secret: "private-test-token" };
  cyclic.self = cyclic;
  b.hooks["tool.execute.after"](tool()[0], cyclic);
  assert.equal(b.stats().failed, 2);
  assert.deepEqual(b.reports.map((r) => r.code), ["THALAMUS_OBSERVE_UNROUTABLE", "THALAMUS_OBSERVE_FAILED"]);
  assert(!JSON.stringify(b.reports).includes("private-test-token"));
  assert.equal(module.requests.length, 0);
  b.hooks["tool.execute.after"](...tool());
  await b.idle();
  assert.equal(module.requests.at(-1).body.loss.failed, 2);
});

test("chat.message admits resumed sessions and event identity routes message and part events", async (t) => {
  const module = await moduleFor(t);
  const b = bridge(module.url);
  b.hooks["chat.message"]({ sessionID: "ses_test" }, { parts: [] });
  b.hooks.event({ event: { type: "message.updated", properties: { info: { sessionID: "ses_test" } } } });
  b.hooks.event({ event: { type: "message.part.updated", properties: { part: { sessionID: "ses_test" } } } });
  await b.idle();
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/admit").length, 1);
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/observe").length, 3);
  b.hooks.event({ event: { type: "session.deleted", properties: { info: { id: "ses_test" } } } });
  await b.idle();
  assert.equal(b.stats().sessions, 0);
});

test("session tracking is bounded and excess identities refuse instead of evicting", async (t) => {
  const module = await moduleFor(t);
  const b = bridge(module.url);
  for (let i = 0; i < SESSION_CAPACITY; i++) await send(b, history(`ses_${i}`));
  await assert.rejects(send(b, history("ses_overflow")), modelRefusal);
  await assert.rejects(execute(b, tool("ses_overflow")), toolRefusal);
  assert.equal(b.stats().sessions, SESSION_CAPACITY);
  assert(!module.requests.some((r) => r.body.session_id === "ses_overflow"));
  await send(b, history("ses_0"));
  assert.equal(module.requests.filter((r) => r.path === "/bridge/v2/admit" && r.body.session_id === "ses_0").length, 1);
});

test("an already-expired admission wait refuses and still consumes a late rejection", async () => {
  const pending = new Promise((_, reject) => setTimeout(() => reject(new Error("late admission failure")), 5));
  await assert.rejects(within(pending, performance.now() - 1), { message: "deadline" });
  await new Promise((resolve) => setTimeout(resolve, 10));
});
