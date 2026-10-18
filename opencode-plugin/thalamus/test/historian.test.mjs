import test from "node:test";
import assert from "node:assert/strict";
import { createHistorianExecutor, createHistorianHost, historianConfig } from "../historian.mjs";
import { createBridge } from "../bridge.mjs";
import { envFor, fakeModule } from "./helpers.mjs";

const claim = { run_id: "run-1", session_id: "parent", attempt: 1, token: "token", prompt: { system: "system", user: "PRIVATE_HISTORIAN_PROMPT" }, model_chain: ["fake/model"], await_budget_ms: 10000, historian_timeout_ms: 5000 };
const identity = { run_id: "run-1", attempt: 1, token: "token" };
const message = (tokens, text = "summary") => ({ info: { role: "assistant", finish: "stop", time: { completed: 1 }, tokens }, parts: [{ type: "text", text }] });
function fixture({ busy = false, messages = [message({ input: 3, output: 4, cache: { read: 5, write: 6 } })] } = {}) {
  const calls = [];
  let prompted;
  const sent = new Promise((resolve) => { prompted = resolve; });
  const client = { session: Object.fromEntries(["create", "promptAsync", "status", "messages", "abort", "delete", "list"].map((method) => [method, async (request) => {
    calls.push({ method, request });
    if (method === "create") return { data: { id: "child" } };
    if (method === "promptAsync") prompted();
    if (method === "status") return { data: { child: { type: busy ? "busy" : "idle" } } };
    if (method === "messages") return { data: messages };
    if (method === "list") return { data: [{ id: "orphan", parentID: "parent", title: "thalamus-historian:run-1:1" }, { id: "other", parentID: "parent", title: "ordinary" }] };
    return { data: true };
  }])) };
  const executor = createHistorianExecutor({ client, directory: "/project" });
  return { client, calls, executor, sent };
}

test("historian children have no tools", async () => {
  const config = { agent: { "thalamus-historian": { permission: { "*": "allow" } } } };
  historianConfig(config);
  assert.deepEqual(config.agent["thalamus-historian"].permission, { "*": "deny", task: "deny" });
  assert.deepEqual(config.agent["thalamus-historian"].tools, { "*": false });
  assert.equal(config.agent["thalamus-historian"].hidden, true);
  const f = fixture();
  await f.executor.run(claim, async () => {}, new AbortController().signal);
  const request = f.calls.find((c) => c.method === "promptAsync").request;
  assert.deepEqual(request.body.tools, { "*": false });
  assert.equal(request.body.agent, "thalamus-historian");
});

test("historian text never reaches parent", async () => {
  const f = fixture();
  let opened = false;
  const result = await f.executor.run(claim, async (id) => {
    assert.equal(id, "child");
    assert.equal(f.calls.some((c) => c.method === "promptAsync"), false);
    opened = true;
  }, new AbortController().signal);
  assert.equal(opened, true);
  assert.equal(result.output.text, "summary");
  const create = f.calls.find((c) => c.method === "create").request;
  assert.equal(create.body.parentID, "parent");
  assert.equal(create.query.directory, "/project");
  const prompts = f.calls.filter((c) => c.method === "promptAsync");
  assert.equal(prompts.length, 1);
  assert.equal(prompts[0].request.path.id, "child", "historian text leaked into parent");
  assert.equal(prompts[0].request.body.parts[0].text, claim.prompt.user);
  assert.equal(prompts[0].request.body.system, "system");
});

test("historian sums assistant usage and retires child on close", async () => {
  const f = fixture({ messages: [message({ input: 3, output: 4, cache: { read: 5, write: 6 } }, "first"), { info: { role: "user", tokens: { input: 900 } } }, message({ input: 7, output: 8, cache: { read: 9, write: 10 } }, "last")] });
  const result = await f.executor.run(claim, async () => {}, new AbortController().signal);
  assert.equal(result.output.text, "last");
  assert.deepEqual([result.invocations[0].input_tokens, result.invocations[0].output_tokens, result.invocations[0].cache_read_tokens, result.invocations[0].cache_write_tokens], [10, 12, 14, 16]);
  assert.deepEqual(f.calls.slice(-2).map((c) => c.method), ["abort", "delete"]);
  assert.equal(f.executor.children.size, 0);
});

test("historian abort interrupts and retires the child", async () => {
  const f = fixture({ busy: true });
  const controller = new AbortController();
  const run = f.executor.run(claim, async () => {}, controller.signal);
  await f.sent;
  controller.abort();
  const result = await run;
  assert.equal(result.error.code, "aborted");
  assert.deepEqual(f.calls.slice(-2).map((c) => c.method), ["abort", "delete"]);
});

test("historian honors the pending deadline without spending", async () => {
  const f = fixture();
  const result = await f.executor.run(claim, async () => {}, new AbortController().signal, Date.now() - 1);
  assert.equal(result.error.code, "timed_out");
  assert.equal(f.calls.length, 0);
});

test("historian empty fallback reuses one child and accounts each attempt", async () => {
  const f = fixture();
  let prompts = 0;
  f.client.session.promptAsync = async (request) => { f.calls.push({ method: "promptAsync", request }); prompts++; return {}; };
  f.client.session.messages = async () => ({ data: [message({ input: 2, output: 0 }, ""), ...(prompts > 1 ? [message({ input: 3, output: 4 }, " exact\r\nsummary ")] : [])] });
  const result = await f.executor.run({ ...claim, model_chain: ["fake/a", "fake/b"] }, async () => {}, new AbortController().signal);
  assert.equal(result.output.text, " exact\r\nsummary ");
  assert.deepEqual(result.invocations.map((i) => [i.model_id, i.status, i.input_tokens, i.output_tokens]), [["a", "empty", 2, 0], ["b", "completed", 3, 4]]);
  assert.equal(f.calls.filter((c) => c.method === "create").length, 1);
  assert.deepEqual(f.calls.filter((c) => ["abort", "delete"].includes(c.method)).map((c) => c.method), ["abort", "delete"]);
  assert.deepEqual(f.calls.filter((c) => c.method === "promptAsync").map((c) => c.request.body.model.modelID), ["a", "b"]);
});

test("historian terminal host failure does not try a fallback", async () => {
  const f = fixture({ messages: [{ info: { role: "assistant", error: { name: "ContextOverflowError" }, finish: "error" }, parts: [] }] });
  const result = await f.executor.run({ ...claim, model_chain: ["fake/a", "fake/b"] }, async () => {}, new AbortController().signal);
  assert.equal(result.error.code, "run_failed");
  assert.equal(result.invocations.length, 1);
  assert.equal(f.calls.filter((c) => c.method === "promptAsync").length, 1);
});

test("historian reports length caps without adding generation fields", async () => {
  const output = message({ input: 1, output: 2 }, "<complete-looking/>\r\n");
  output.info.finish = "max_tokens";
  const f = fixture({ messages: [output] });
  const result = await f.executor.run(claim, async () => {}, new AbortController().signal);
  assert.deepEqual(result.output, { text: "<complete-looking/>\r\n", length_capped: true });
  const body = f.calls.find((c) => c.method === "promptAsync").request.body;
  assert.equal(Object.hasOwn(body, "temperature"), false);
  assert.equal(Object.hasOwn(body, "max_output"), false);
});

test("historian restart discovers unacknowledged children by parent and title", async () => {
  const f = fixture();
  await f.executor.reconcile(identity, null, "parent");
  assert.deepEqual(f.calls.filter((c) => ["abort", "delete"].includes(c.method)).map((c) => [c.method, c.request.path.id]), [["abort", "orphan"], ["delete", "orphan"]]);
});

test("historian capability requires all hidden child APIs", () => {
  const f = fixture();
  assert.equal(f.executor.capable, true);
  delete f.client.session.abort;
  assert.equal(createHistorianExecutor({ client: f.client }).capable, false);
});

test("historian host obeys retirement and acknowledges after interrupt", async () => {
  const f = fixture({ busy: true });
  const events = [];
  let finish;
  const done = new Promise((resolve) => { finish = resolve; });
  let n = 0;
  const host = createHistorianHost({ executor: f.executor, pause: async () => {}, send: async (event) => {
    events.push(event);
    if (event?.kind === "opened") return { kind: "wait" };
    if (event?.kind === "retired") { finish(); return { kind: "wait" }; }
    if (++n === 1) return { kind: "run", claim };
    await f.sent;
    return { kind: "retire", identity, child_id: "child", session_id: "parent" };
  } });
  host.start();
  await done;
  await host.stop();
  assert.equal(events.some((e) => e?.kind === "result"), false);
  assert.equal(events.some((e) => e?.kind === "retired"), true);
  assert.equal(f.calls.some((c) => c.method === "abort"), true);
});

test("historian result finishing during check-in is retained until acknowledged", async () => {
  let finishRun;
  let releaseCheckIn;
  let checkInStarted;
  let acknowledged;
  const started = new Promise((resolve) => { checkInStarted = resolve; });
  const done = new Promise((resolve) => { acknowledged = resolve; });
  let calls = 0;
  const host = createHistorianHost({
    executor: { run: async () => new Promise((resolve) => { finishRun = resolve; }) },
    pause: async () => {},
    send: async (event) => {
      if (++calls === 1) return { kind: "run", claim };
      if (calls === 2) {
        checkInStarted();
        return new Promise((resolve) => { releaseCheckIn = resolve; });
      }
      if (event?.kind === "result") acknowledged(event);
      return { kind: "wait" };
    },
  });
  host.start();
  await started;
  finishRun({ output: { text: "summary", length_capped: false }, invocations: [] });
  await new Promise((resolve) => setImmediate(resolve));
  releaseCheckIn({ kind: "wait" });
  const event = await done;
  await host.stop();
  assert.equal(event.report.output.text, "summary");
});

test("historian bridge uses admitted MC directory and advertises host capability", async (t) => {
  const f = fixture();
  let completed;
  const done = new Promise((resolve) => { completed = resolve; });
  let handed = false;
  const module = await fakeModule((_request, _response, body) => {
    if (_request.url === "/bridge/v2/admit") {
      assert.equal(body.capabilities.historian_host, true);
      return { decision: "prepare", historian: true, magic_context: { enabled: true, session: "parent", harness: "opencode", project_root: "/admitted-project" } };
    }
    if (_request.url === "/bridge/v2/historian/check-in") {
      assert.match(body.host_instance, /^[0-9a-f-]{36}$/);
      if (body.event?.kind === "result") completed(body.event);
      if (!handed) { handed = true; return { command: { kind: "run", claim } }; }
      return { command: { kind: "wait" } };
    }
    return {};
  });
  const bridge = createBridge({ env: envFor(module.url), openCodeClient: f.client, directory: "/wrong-initial-directory", loadMagicContext: async () => ({ run() {}, isFallbackAdmissible() {}, recordProviderUsage() {} }), report() {} });
  const prompt = f.client.session.promptAsync;
  f.client.session.promptAsync = async (input) => {
    for (const order of ["stock", "system-first"]) {
      const system = ["historian system"];
      const output = { system };
      const messages = { messages: [{ info: { sessionID: input.path.id, id: "child-user", role: "user" }, parts: [{ type: "text", text: "child prompt" }] }] };
      const before = structuredClone(messages);
      if (order === "stock") await bridge.hooks["experimental.chat.messages.transform"]({}, messages);
      assert.equal(bridge.hooks["experimental.chat.system.transform"]({ sessionID: input.path.id }, output), undefined, "historian system hook waited");
      if (order === "system-first") await bridge.hooks["experimental.chat.messages.transform"]({}, messages);
      await bridge.hooks["chat.params"]({ sessionID: input.path.id, agent: "thalamus-historian" }, {});
      assert.deepEqual(messages, before);
      assert.equal(output.system, system);
      assert.deepEqual(system, ["historian system"]);
    }
    return prompt(input);
  };
  t.after(async () => {
    bridge.hooks.event({ event: { type: "session.deleted", properties: { info: { id: "parent" } } } });
    await bridge.idle();
    await module.close();
  });
  bridge.hooks.event({ event: { type: "session.created", properties: { info: { id: "parent" } } } });
  const event = await done;
  assert.equal(event.report.output.text, "summary");
  assert.equal(f.calls.find((c) => c.method === "create").request.query.directory, "/admitted-project");
});
