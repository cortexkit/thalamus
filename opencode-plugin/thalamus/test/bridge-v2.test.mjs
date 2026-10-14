import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import entry from "../server.mjs";
import { QUEUE_CAPACITY, SESSION_CAPACITY } from "../bridge.mjs";
import { CAPABILITIES_V2, MODEL_SEND_REFUSED, TOOL_REFUSED, setupV2 } from "../bridge-v2.mjs";
import { DEADLINE_MS, MAX_BYTES } from "../transport.mjs";
import { fakeModule, json } from "./helpers.mjs";
import { afterEvent, beforeEvent, contextEvent, envV2, fakeHostV2, promptEvent } from "./helpers-v2.mjs";

async function moduleFor(t, decide) {
  const module = await fakeModule(decide);
  t.after(() => module.close());
  return module;
}

async function plugin(env, options = {}) {
  const host = fakeHostV2();
  const reports = [];
  const bridge = await setupV2(host.ctx, { env, report: (entry) => reports.push(entry), ...options });
  if (options.bootstrap !== false) await bridge.created({ type: "session.created", data: { sessionID: "ses_v2" } });
  return { host, bridge, reports };
}

const paths = (module, path) => module.requests.filter((r) => r.path === path);
const modelRefusal = { message: MODEL_SEND_REFUSED, retryable: true };
const toolRefusal = { message: TOOL_REFUSED, retryable: true };

test("the entry is a single default {id, setup} object and registers every hook", async () => {
  const exports = await import("../server.mjs");
  assert.deepEqual(Object.keys(exports), ["default"]);
  assert.deepEqual(Object.keys(entry).sort(), ["id", "setup"]);
  assert.equal(entry.id, "thalamus");
  const host = fakeHostV2();
  // OpenCode 2 calls a value returned from setup as a cleanup function on unload.
  assert.equal(await entry.setup(host.ctx), undefined);
  assert.deepEqual([...host.registered.session.keys()].sort(), ["compaction", "context", "prompt"]);
  assert.deepEqual([...host.registered.tool.keys()].sort(), ["execute.after", "execute.before"]);
  assert.equal(host.transforms.length, 0, "no native tools without the launch flag");
});

test("session creation admits with the frozen 2.x values before a prompt and later hooks reuse it", async (t) => {
  const module = await moduleFor(t);
  const { host, bridge, reports } = await plugin(envV2(module.url));
  await host.session("prompt", promptEvent());
  await bridge.idle();
  assert.equal(paths(module, "/bridge/v2/admit").length, 1, "creation must start admission");
  const event = contextEvent();
  const original = structuredClone(event);
  await host.session("context", event);
  await host.tool("execute.before", beforeEvent());
  await host.tool("execute.after", afterEvent());
  await bridge.idle();
  assert.deepEqual(event, original, "the gate must not edit the step");
  const [admission] = paths(module, "/bridge/v2/admit");
  assert.equal(paths(module, "/bridge/v2/admit").length, 1);
  assert.equal(admission.body.plugin_version, "0.1.0");
  assert.equal(admission.body.opencode_version, "2.0.26");
  assert.deepEqual(admission.body.capabilities, {
    model_send_gate: true, tool_gate: true, observe_hooks: ["session.prompt", "tool.execute.after"],
    history_transform: false, magic_context: false, native_tools: false,
  });
  for (const request of module.requests) {
    assert.equal(request.headers.authorization, "Bearer private-test-token");
    assert.equal(request.body.protocol_version, 2);
    assert.equal(request.body.session_id, "ses_v2");
  }
  assert.equal(new Set(module.requests.map((r) => r.body.request_id)).size, module.requests.length);
  assert(!JSON.stringify(paths(module, "/bridge/v2/hook")).includes("PRIVATE_"), "history contents left the host");
  assert.deepEqual(reports, []);
});

test("a context step without creation admission refuses and cannot admit late", async (t) => {
  const module = await moduleFor(t);
  const { host } = await plugin(envV2(module.url), { bootstrap: false });
  await assert.rejects(host.session("context", contextEvent()), modelRefusal);
  await assert.rejects(host.tool("execute.before", beforeEvent()), toolRefusal);
  assert.deepEqual(module.requests, []);
});

// The harness module's validator is written against exactly these request
// bytes. The README's "2.x hook payloads" jsonl block is the published copy,
// so the test reads it from there rather than repeating it.
test("hook payloads and admission match the README's 2.x hook payloads byte for byte", async (t) => {
  const readme = readFileSync(new URL("../README.md", import.meta.url), "utf8");
  const section = readme.split("### 2.x hook payloads")[1];
  assert(section, "README lacks the 2.x hook payloads section");
  const block = /```jsonl\n([\s\S]*?)```/.exec(section)?.[1];
  assert(block, "README 2.x hook payloads section lacks its jsonl block");
  const published = block.trim().split("\n");
  const module = await moduleFor(t);
  const { host, bridge } = await plugin(envV2(module.url));
  await host.session("prompt", promptEvent());
  await bridge.idle();
  await host.session("context", contextEvent());
  await host.tool("execute.before", beforeEvent());
  await host.tool("execute.after", afterEvent());
  await bridge.idle();
  const sent = module.requests.map(({ path, body }) => {
    if (path === "/bridge/v2/admit") {
      const { plugin_version, opencode_version, capabilities } = body;
      return JSON.stringify({ route: path, plugin_version, opencode_version, capabilities });
    }
    return JSON.stringify({ route: path, hook: body.hook, payload: body.payload });
  });
  assert.deepEqual(sent, published);
});

// Each mode is one way the model-send check can fail. All of them must throw
// from the `context` hook, which OpenCode 2 turns into a failed execution with
// zero model calls (measured on 2.0.26).
const failureModes = [
  { name: "module down", down: true },
  { name: "admission timeout", decide: (req) => req.url === "/bridge/v2/admit" ? null : {}, reason: "deadline", noHook: true },
  // The two hook-timeout modes assert the refusal but not its `deadline` label:
  // transport.mjs can label a deadline that fires a millisecond early as
  // `unreachable`, which still refuses.
  { name: "hook timeout", decide: (req) => req.url === "/bridge/v2/hook" ? null : {} },
  { name: "partial hook body", decide: (req, res) => {
    if (req.url !== "/bridge/v2/hook") return {};
    res.writeHead(200, { "Content-Type": "application/json" });
    res.write('{"protocol_version":2,');
    return null;
  } },
  { name: "admission deny", decide: (req) => req.url === "/bridge/v2/admit" ? { decision: "deny" } : {}, noHook: true },
  { name: "hook deny", decide: (req) => req.url === "/bridge/v2/hook" ? { decision: "deny" } : {} },
  { name: "Magic Context binding on a host without its adapter", noHook: true,
    decide: (req, _res, body) => req.url === "/bridge/v2/admit" ? { decision: "prepare", magic_context: { enabled: true, session: body.session_id, harness: "opencode" } } : {} },
  { name: "malformed admission", decide: (req) => req.url === "/bridge/v2/admit" ? { request_id: "wrong" } : {}, noHook: true },
  { name: "admission with a binding on allow", decide: (req) => req.url === "/bridge/v2/admit" ? { magic_context: {} } : {}, noHook: true },
  ...[{ decision: "unknown" }, { decision: true }, { request_id: "wrong" }, { protocol_version: 1 }].map((reply) => ({
    name: `malformed hook reply ${JSON.stringify(reply)}`, decide: (req) => req.url === "/bridge/v2/hook" ? reply : {},
  })),
  ...["http-error", "invalid-json", "oversized"].map((mode) => ({
    name: `hook ${mode}`, decide: (req, res, body) => {
      if (req.url !== "/bridge/v2/hook") return {};
      if (mode === "http-error") json(res, { decision: "allow" }, 401);
      if (mode === "invalid-json") res.end("not JSON");
      if (mode === "oversized") json(res, { protocol_version: 2, request_id: body.request_id, decision: "allow", padding: "x".repeat(MAX_BYTES) });
      return null;
    },
  })),
  { name: "invalid launch settings", env: {}, noHook: true },
  { name: "the plugin's own exception", noHook: true, event: (base) => new Proxy(base, {
    get(target, key) {
      if (key === "sessionID") throw new TypeError("plugin bug");
      return target[key];
    },
  }) },
  { name: "session capacity", noHook: true, capacity: true },
  // Admission and the hook share one deadline rather than each getting a fresh one.
  { name: "admission consumed the whole budget", budget: true, reason: "deadline", noHook: true },
];

async function refusalCase(t, mode, fire, local) {
  let clock = 0;
  const module = await fakeModule(mode.budget ? (req) => {
    if (req.url === "/bridge/v2/admit") clock = DEADLINE_MS;
    return {};
  } : mode.decide);
  // Closing twice would wait forever for a second close event.
  if (mode.down) await module.close();
  else t.after(() => module.close());
  const { host, bridge } = await plugin(mode.env ?? envV2(module.url), mode.budget ? { now: () => clock, bootstrap: false } : {});
  if (mode.budget) void bridge.created({ type: "session.created", data: { sessionID: "ses_v2" } });
  let sessionID = "ses_v2";
  if (mode.capacity) {
    for (let i = 0; i < SESSION_CAPACITY - 1; i++) {
      await bridge.created({ type: "session.created", data: { sessionID: `ses_${i}` } });
      await host.session("context", contextEvent(`ses_${i}`));
    }
    sessionID = "ses_overflow";
  }
  const before = paths(module, "/bridge/v2/hook").length;
  const outcome = await fire(host, sessionID, mode.event ?? ((event) => event)).then(() => null, (error) => error);
  await bridge.idle();
  assert(outcome, `${mode.name}: the hook resolved, so the host would have proceeded`);
  assert.equal(outcome.message, local.message, mode.name);
  assert.equal(outcome.retryable, true, mode.name);
  if (mode.reason) assert.equal(outcome.reason, mode.reason, mode.name);
  if (mode.noHook) assert.equal(paths(module, "/bridge/v2/hook").length, before, `${mode.name}: a hook was sent without admission`);
  return { module, host };
}

test("every failure refuses the model step from the context hook", async (t) => {
  for (const mode of [...failureModes, { name: "a step with no id-bearing message", noHook: true,
    event: (event) => ({ ...event, messages: [event.messages[2]] }) }]) {
    await refusalCase(t, mode, (host, sessionID, shape) => host.session("context", shape(contextEvent(sessionID))), modelRefusal);
  }
  // A refused creation admission stays refused even if the module later recovers.
  let allow = false;
  const module = await moduleFor(t, () => ({ decision: allow ? "allow" : "deny" }));
  const { host } = await plugin(envV2(module.url));
  await assert.rejects(host.session("context", contextEvent()), modelRefusal);
  allow = true;
  await assert.rejects(host.session("context", contextEvent()), modelRefusal);
});

test("every failure refuses the tool call from execute.before and leaves its input alone", async (t) => {
  for (const mode of [...failureModes, ...[null, [], "text"].map((input) => ({
    name: `tool input ${JSON.stringify(input)}`, noHook: true, event: (event) => ({ ...event, input }),
  }))]) {
    const events = [];
    await refusalCase(t, mode, (host, sessionID, shape) => {
      const event = shape(beforeEvent(sessionID));
      events.push(structuredClone(beforeEvent(sessionID)));
      return host.tool("execute.before", event).finally(() => {
        if (!mode.event) assert.deepEqual(event, events.at(-1), `${mode.name}: the gate changed the tool input`);
      });
    }, toolRefusal);
  }
});

test("compaction is refused while Magic Context owns history and left to the host otherwise", async (t) => {
  const module = await moduleFor(t);
  const owned = await plugin({ ...envV2(module.url), THALAMUS_MAGIC_CONTEXT_HOST_RUNNER: "/pin/mc/host-runner.js" }, { bootstrap: false });
  const event = { ...contextEvent(), result: undefined };
  await assert.rejects(owned.host.session("compaction", event), { ...modelRefusal, reason: "magic_context_owns_history" });
  assert.equal(event.result, undefined, "a refused compaction must not supply a summary");
  // A launch with invalid settings still knows Magic Context owns history.
  const broken = await plugin({ THALAMUS_MAGIC_CONTEXT_HOST_RUNNER: "/pin/mc/host-runner.js" });
  await assert.rejects(broken.host.session("compaction", { ...contextEvent() }), modelRefusal);
  const plain = await plugin(envV2(module.url), { bootstrap: false });
  assert.equal(await plain.host.session("compaction", { ...contextEvent() }), undefined);
  assert.equal(module.requests.length, 0);
});

test("observations are fire-and-forget, snapshot the event and report overflow", async (t) => {
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const module = await moduleFor(t, async (req) => {
    if (req.url === "/bridge/v2/observe") await held;
    return {};
  });
  const { host, bridge, reports } = await plugin(envV2(module.url));
  await host.session("context", contextEvent());
  const event = afterEvent();
  assert.equal(await host.tool("execute.after", event), undefined);
  event.result.content[0].text = "changed";
  for (let i = 0; i < QUEUE_CAPACITY + 3; i++) host.tool("execute.after", afterEvent());
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(bridge.stats().queued, QUEUE_CAPACITY);
  assert.equal(bridge.stats().overflow, 3);
  assert.equal(reports.filter((r) => r.code === "THALAMUS_OBSERVE_OVERFLOW").length, 3);
  release();
  await bridge.idle();
  const observations = paths(module, "/bridge/v2/observe");
  assert.equal(observations.length, QUEUE_CAPACITY + 1);
  assert.equal(observations[0].body.payload.result.content[0].text, "ok");
  assert.equal(observations.at(-1).body.loss.overflow, 3);
  assert.deepEqual(observations.map((r) => r.body.sequence), observations.map((_, i) => i + 1));
});

test("observation failures are counted and reported, never thrown into the host", async (t) => {
  const module = await fakeModule();
  await module.close();
  const { host, bridge, reports } = await plugin(envV2(module.url));
  assert.equal(await host.session("prompt", promptEvent()), undefined);
  assert.equal(await host.tool("execute.after", afterEvent()), undefined);
  assert.equal(await host.tool("execute.after", { status: "completed" }), undefined);
  const cyclic = afterEvent();
  cyclic.self = cyclic;
  assert.equal(await host.tool("execute.after", cyclic), undefined);
  await bridge.idle();
  assert.deepEqual(reports.map((r) => r.code).sort(), [
    "THALAMUS_ADMISSION_FAILED", "THALAMUS_OBSERVE_FAILED", "THALAMUS_OBSERVE_FAILED",
    "THALAMUS_OBSERVE_FAILED", "THALAMUS_OBSERVE_UNROUTABLE",
  ]);
  assert.equal(bridge.stats().failed, 4);
  assert(!JSON.stringify(reports).includes("private-test-token"));
});

test("native tools are not registered and capability stays false when the catalog is unavailable", async (t) => {
  const module = await moduleFor(t, (req) => req.url.endsWith("/catalog") ? { catalog: { owner: "someone-else" } } : {});
  const { host, bridge, reports } = await plugin({ ...envV2(module.url), THALAMUS_NATIVE_TOOLS: "true" });
  assert.equal(host.transforms.length, 0);
  assert.equal(bridge.stats().nativeReady, false);
  assert.deepEqual(reports.map((r) => r.code), ["THALAMUS_NATIVE_TOOLS_FAILED"]);
  assert.equal(host.registered.session.has("context"), true);
  await host.session("context", contextEvent());
  assert.deepEqual(paths(module, "/bridge/v2/admit")[0].body.capabilities, CAPABILITIES_V2);
});

// Session create must finish admission before a runner is allowed to hand over text.
// The event iterator is the real 2.0.26 Promise API, not callback registration.
test("creation subscription admits before any prompt and a duplicate creation cannot retry", async (t) => {
  const admitted = new Set();
  const module = await moduleFor(t, (req, _res, body) => {
    if (req.url === "/bridge/v2/admit") admitted.add(body.session_id);
    return {};
  });
  const host = fakeHostV2();
  host.ctx.event = { async *subscribe() {
    yield { type: "session.created", data: { sessionID: "ses_v2" } };
    yield { type: "session.created", data: { sessionID: "ses_v2" } };
  } };
  const bridge = await setupV2(host.ctx, { env: envV2(module.url), report() {} });
  const deadline = Date.now() + 1000;
  while (!admitted.has("ses_v2") && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 5));
  assert(admitted.has("ses_v2"), "creation admission never opened the session: not_admitted");
  const second = fakeHostV2();
  await setupV2(second.ctx, { bridge });
  await second.session("context", contextEvent());
  await second.tool("execute.before", beforeEvent());
  assert.equal(paths(module, "/bridge/v2/admit").length, 1);
});
