import test from "node:test";
import assert from "node:assert/strict";
import { AGENT, childTools, createDreamerLane, dreamerConfig } from "../dreamer.mjs";
import { createBridge } from "../bridge.mjs";
import { envFor, fakeModule } from "./helpers.mjs";

const openCommand = { kind: "open", entry_id: "entry-1", title: "thalamus-dreamer:entry-1", parent_session_id: "parent", directory: "/project" };
const spec = (overrides = {}) => ({
  system: "system", prompt: "PRIVATE_DREAM_PROMPT", model: { model: "fake/model/with/slash", qualifier: "high" },
  allowed_tools: ["ctx_memory"], max_steps: 3, token_budget: 1000, deadline_ms: Date.now() + 60_000, ...overrides,
});
const assistant = (id, tokens, text = "dreamt") => ({ info: { id, sessionID: "child", role: "assistant", finish: "stop", time: { completed: 1 }, tokens }, parts: [{ type: "text", text }] });

function fixture({ busy = false, messages = [assistant("a1", { input: 3, output: 4, cache: { read: 5, write: 6 } })], reply = () => null } = {}) {
  const calls = [];
  const sent = [];
  let prompted;
  const promptSent = new Promise((resolve) => { prompted = resolve; });
  const client = { session: Object.fromEntries(["create", "promptAsync", "status", "messages", "abort", "delete", "list"].map((method) => [method, async (request) => {
    calls.push({ method, request });
    if (method === "create") return { data: { id: "child" } };
    if (method === "promptAsync") prompted();
    if (method === "status") return { data: { child: { type: busy ? "busy" : "idle" } } };
    if (method === "messages") return { data: messages };
    if (method === "list") return { data: [{ id: "orphan", parentID: "parent", title: "thalamus-dreamer:entry-1" }, { id: "other", parentID: "parent", title: "ordinary" }] };
    return { data: true };
  }])) };
  const send = async (path, body) => {
    sent.push({ path, body });
    const override = reply(path, body);
    if (override) return override;
    if (body.report?.kind === "usage") return { result: { ok: true, budget_action: "continue" } };
    if (path === "/bridge/v2/dreamer/tool") return { result: { ok: true, output: { effect: "applied" } } };
    return { result: { ok: true } };
  };
  const lane = createDreamerLane({ enabled: true, client, directory: "/fallback" });
  return { client, calls, sent, send, lane, promptSent };
}

async function running(f, overrides) {
  const id = await f.lane.open(openCommand, f.send);
  const run = f.lane.run(id, spec(overrides)).catch((error) => error);
  await f.promptSent;
  return { id, run };
}

test("dreamer child tools are exactly the descriptor's MC tools", async () => {
  const config = { permission: { ctx_memory: "allow", "*": "allow", bash: "ask" }, agent: { [AGENT]: { permission: { "*": "allow" } } } };
  dreamerConfig(config);
  assert.deepEqual(config.agent[AGENT].tools, { "*": false, ctx_memory: true });
  assert.deepEqual(config.agent[AGENT].permission, { "*": "deny", ctx_memory: "allow" });
  assert.equal(config.agent[AGENT].hidden, true);
  // OpenCode applies the last matching rule: every other agent loses ctx_memory.
  assert.deepEqual(Object.entries(config.permission), [["*", "allow"], ["bash", "ask"], ["ctx_memory", "deny"]]);
  const stringConfig = { permission: "allow" };
  dreamerConfig(stringConfig);
  assert.deepEqual(stringConfig.permission, { "*": "allow", ctx_memory: "deny" });

  // A descriptor naming tools this plugin cannot route never enables them.
  assert.deepEqual(childTools(["ctx_memory", "read", "bash", "aft_outline", "mcp_server_tool"]), { "*": false, ctx_memory: true });
  assert.deepEqual(childTools([]), { "*": false });

  const f = fixture();
  const id = await f.lane.open(openCommand, f.send);
  await f.lane.run(id, spec({ allowed_tools: ["ctx_memory", "read", "bash"] }));
  const body = f.calls.find((c) => c.method === "promptAsync").request.body;
  assert.equal(body.agent, AGENT);
  assert.deepEqual(body.tools, { "*": false, ctx_memory: true });
  assert.deepEqual(Object.keys(f.lane.tools), ["ctx_memory"]);
  // Model and qualifier are carried unchanged; no generation settings are invented.
  assert.deepEqual(body.model, { providerID: "fake", modelID: "model/with/slash" });
  assert.equal(body.variant, "high");
  assert.equal(Object.hasOwn(body, "temperature"), false);
});

test("the fence refuses every other tool from a dreamer child", async () => {
  const f = fixture({ busy: true });
  const { id, run } = await running(f, { allowed_tools: ["ctx_memory", "bash"] });
  for (const tool of ["bash", "read", "edit", "write", "glob", "grep", "webfetch", "task", "todowrite", "aft_outline", "server_tool", "list_mcp_resources"]) {
    assert.throws(() => f.lane.fence({ sessionID: id, tool }), /THALAMUS_DREAMER_TOOL_REFUSED/, `${tool} passed the fence`);
  }
  f.lane.fence({ sessionID: id, tool: "ctx_memory" });
  // The MC tool does not exist for any session but a running dreamer child.
  await assert.rejects(f.lane.tools.ctx_memory.execute({}, { sessionID: "parent", callID: "c1" }), /THALAMUS_DREAMER_TOOL_REFUSED/);
  f.lane.children.get(id).controller.abort();
  await run;
  assert.throws(() => f.lane.fence({ sessionID: id, tool: "ctx_memory" }), /THALAMUS_DREAMER_TOOL_REFUSED/, "a stopped child kept its tool");
});

test("dreamer tool calls carry entry and child only; model arguments are data", async () => {
  const f = fixture({ busy: true });
  const { id, run } = await running(f);
  const args = { action: "write", content: "fact", token: "forged", child_id: "forged", entry_id: "forged" };
  const output = await f.lane.tools.ctx_memory.execute(args, { sessionID: id, callID: "call-1" });
  assert.equal(output, JSON.stringify({ effect: "applied" }));
  const call = f.sent.find((s) => s.path === "/bridge/v2/dreamer/tool");
  assert.deepEqual(call.body, { entry_id: "entry-1", host_child_id: id, call_id: "call-1", tool: "ctx_memory", arguments: args });
  f.lane.children.get(id).controller.abort();
  await run;
});

test("step cap aborts the child before another paid step", async () => {
  const f = fixture({ busy: true });
  const { id, run } = await running(f, { max_steps: 2 });
  const history = [{ info: { id: "u1", sessionID: id, role: "user" }, parts: [] }];
  await f.lane.step(history);
  await f.lane.step(history);
  await assert.rejects(f.lane.step(history), /THALAMUS_DREAMER_STEP_CAP/);
  assert.equal(f.sent.filter((s) => s.body.report?.kind === "step").length, 2, "the over-cap step was reported as admitted");
  assert.equal(f.calls.some((c) => c.method === "abort" && c.request.path.id === id), true, "the child was not aborted");
  await run;
});

test("token cap and an MC budget stop abort the child", async () => {
  const f = fixture({ busy: true });
  const { id, run } = await running(f, { token_budget: 10 });
  const history = [assistant("a1", { input: 8, output: 1, cache: { read: 2, write: 1 } })];
  await assert.rejects(f.lane.step(history), /THALAMUS_DREAMER_TOKEN_CAP/);
  assert.equal(f.sent.some((s) => s.body.report?.kind === "step"), false);
  assert.equal(f.calls.some((c) => c.method === "abort" && c.request.path.id === id), true);
  await run;

  const g = fixture({ busy: true, reply: (_path, body) => (body.report?.kind === "usage" ? { result: { ok: true, budget_action: "stop" } } : null) });
  const second = await running(g);
  await assert.rejects(g.lane.step([assistant("a1", { input: 1 })]), /THALAMUS_DREAMER_STOPPED/);
  assert.equal(g.calls.some((c) => c.method === "abort"), true);
  await second.run;

  const h = fixture({ busy: true, reply: (_path, body) => (body.report?.kind === "usage" ? { result: { ok: true, budget_action: "finalize" } } : null) });
  const third = await running(h);
  await h.lane.step([assistant("a1", { input: 1 })]);
  assert.throws(() => h.lane.fence({ sessionID: third.id, tool: "ctx_memory" }), /THALAMUS_DREAMER_TOOL_REFUSED/, "finalize left investigation tools open");
  h.lane.children.get(third.id).controller.abort();
  await third.run;
});

test("dreamer text never reaches the parent", async () => {
  const f = fixture({ messages: [assistant("a1", { input: 3, output: 4, cache: { read: 5, write: 6 } }, "first"), assistant("a2", { input: 7, output: 8 }, "last")] });
  const id = await f.lane.open(openCommand, f.send);
  await f.lane.run(id, spec());
  const create = f.calls.find((c) => c.method === "create").request;
  assert.deepEqual(create.body, { parentID: "parent", title: "thalamus-dreamer:entry-1" });
  assert.equal(create.query.directory, "/project");
  const prompts = f.calls.filter((c) => c.method === "promptAsync");
  assert.equal(prompts.length, 1);
  assert.equal(prompts[0].request.path.id, "child", "dream prompt sent outside the hidden child");
  assert.equal(prompts[0].request.body.parts[0].text, "PRIVATE_DREAM_PROMPT");
  const reports = f.sent.filter((s) => s.path === "/bridge/v2/dreamer/event").map((s) => s.body.report);
  assert.deepEqual(reports, [
    { kind: "message", message_id: "a1", role: "assistant", text: "first" },
    { kind: "usage", message_id: "a1", usage: { input: 3, output: 4, cache_read: 5, cache_write: 6 }, completed: false },
    { kind: "message", message_id: "a2", role: "assistant", text: "last" },
    { kind: "usage", message_id: "a2", usage: { input: 7, output: 8, cache_read: 0, cache_write: 0 }, completed: true },
    { kind: "complete", text: "last", length_capped: false },
  ]);
  assert.equal(f.sent.every((s) => s.body.host_child_id === "child" && s.body.entry_id === "entry-1"), true);
});

test("dreamer host retires on command and acknowledges after interrupt", async () => {
  const f = fixture({ busy: true });
  const lane = createDreamerLane({ enabled: true, client: f.client, directory: "/fallback", pause: async () => {} });
  const events = [];
  let finish;
  const done = new Promise((resolve) => { finish = resolve; });
  let n = 0;
  const host = lane.host(async (path, body) => {
    if (path !== "/bridge/v2/dreamer/check-in") return { result: { ok: true } };
    assert.match(body.host_instance, /^[0-9a-f-]{36}$/);
    events.push(body.event);
    if (body.event?.kind === "retired") { finish(); return { command: { kind: "wait" } }; }
    if (body.event?.kind === "opened") return { command: { kind: "start", entry_id: "entry-1", host_child_id: body.event.host_child_id, attempt: spec() } };
    if (++n === 1) return { command: openCommand };
    await f.promptSent;
    return { command: { kind: "retire", entry_id: "entry-1", host_child_id: "child", title: "thalamus-dreamer:entry-1", session_id: "parent" } };
  });
  host.start();
  await done;
  await host.stop();
  assert.deepEqual(events.filter(Boolean).map((e) => e.kind), ["opened", "retired"]);
  assert.deepEqual(f.calls.filter((c) => c.method === "delete").map((c) => c.request.path.id).sort(), ["child", "orphan"]);
  assert.equal(lane.children.size, 0);
});

test("dreamer restart reconcile finds unacknowledged children by parent and title", async () => {
  const f = fixture();
  await f.lane.reconcile({ entry_id: "entry-1", host_child_id: null }, "parent");
  assert.deepEqual(f.calls.filter((c) => ["abort", "delete"].includes(c.method)).map((c) => [c.method, c.request.path.id]), [["abort", "orphan"], ["delete", "orphan"]]);
});

test("dreamer lane is off unless enabled", () => {
  const f = fixture();
  const lane = createDreamerLane({ client: f.client });
  assert.equal(lane.capable, false);
  assert.equal(lane.tools, null);
  const config = {};
  lane.config(config);
  assert.deepEqual(config, {});
});

test("dreamer bridge advertises capability, registers only its MC tool and runs an attempt", async (t) => {
  const f = fixture();
  let finished;
  const done = new Promise((resolve) => { finished = resolve; });
  const reports = [];
  const module = await fakeModule((request, _response, body) => {
    if (request.url === "/bridge/v2/admit") {
      assert.equal(body.capabilities.dreamer_host, true);
      return { decision: "prepare", dreamer: true, magic_context: { enabled: true, session: "parent", harness: "opencode", project_root: "/admitted-project" } };
    }
    if (request.url === "/bridge/v2/dreamer/check-in") {
      assert.equal(body.session_id, "parent");
      if (body.event?.kind === "opened") return { command: { kind: "start", entry_id: "entry-1", host_child_id: body.event.host_child_id, attempt: spec() } };
      if (body.event?.kind === "retired") { finished(); return { command: { kind: "wait" } }; }
      return { command: reports.length ? { kind: "running", entry_id: "entry-1", host_child_id: "child" } : { ...openCommand, directory: "/admitted-project" } };
    }
    if (request.url === "/bridge/v2/dreamer/event") {
      assert.equal(body.session_id, "parent");
      reports.push(body.report);
      return { result: { ok: true } };
    }
    return {};
  });
  const bridge = createBridge({ env: envFor(module.url), openCodeClient: f.client, directory: "/wrong-initial-directory", dreamer: true, loadMagicContext: async () => ({ run() {}, isFallbackAdmissible() {}, recordProviderUsage() {} }), report() {} });
  const prompt = f.client.session.promptAsync;
  f.client.session.promptAsync = async (input) => {
    for (const order of ["stock", "system-first"]) {
      const system = ["dreamer system"];
      const output = { system };
      const messages = { messages: [{ info: { sessionID: input.path.id, id: "child-user", role: "user" }, parts: [{ type: "text", text: "child prompt" }] }] };
      const before = structuredClone(messages);
      if (order === "stock") await bridge.hooks["experimental.chat.messages.transform"]({}, messages);
      assert.equal(bridge.hooks["experimental.chat.system.transform"]({ sessionID: input.path.id }, output), undefined, "dreamer system hook waited");
      if (order === "system-first") await bridge.hooks["experimental.chat.messages.transform"]({}, messages);
      await bridge.hooks["chat.params"]({ sessionID: input.path.id, agent: "thalamus-dreamer" }, {});
      assert.deepEqual(messages, before);
      assert.equal(output.system, system);
      assert.deepEqual(system, ["dreamer system"]);
    }
    return prompt(input);
  };
  t.after(async () => {
    bridge.hooks.event({ event: { type: "session.deleted", properties: { info: { id: "parent" } } } });
    await bridge.idle();
    await module.close();
  });
  assert.deepEqual(Object.keys(bridge.hooks.tool), ["ctx_memory"]);
  const config = {};
  await bridge.hooks.config(config);
  assert.deepEqual(config.permission, { ctx_memory: "deny" });
  bridge.hooks.event({ event: { type: "session.created", properties: { info: { id: "parent" } } } });
  await done;
  assert.equal(reports.at(-1).kind, "complete");
  assert.equal(f.calls.find((c) => c.method === "create").request.query.directory, "/admitted-project");
  // Hooks for the hidden child never reach the module's parent gates.
  await assert.rejects(bridge.hooks["tool.execute.before"]({ sessionID: "child", tool: "bash", callID: "x" }, { args: {} }), /THALAMUS_/);
});
