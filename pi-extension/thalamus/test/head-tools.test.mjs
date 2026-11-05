import assert from "node:assert/strict";
import test from "node:test";
import { registerPlanTools } from "../head/tools.mjs";
import { fakePi } from "./fake-pi.mjs";

const tool = (name, description = `${name} tool`) => ({ name, description, input_schema: { type: "object", properties: {} } });

// A fake Pi with the tool APIs a plan change uses, and one attached session whose module
// answers the run-start surface with `surface()` and each confirmation with
// `confirm(request)`. `override` replaces the system prompt Pi reports once the run's
// options are set, as another extension could.
function rig({ surface, confirm, override } = {}) {
  const pi = fakePi();
  const definitions = new Map();
  let active = [];
  pi.registerTool = (definition) => { definitions.set(definition.name, definition); };
  pi.setActiveTools = (names) => { active = names.filter((name) => definitions.has(name)); };
  pi.getActiveTools = () => [...active];
  pi.getAllTools = () => [...definitions.values()].map(({ name, description, parameters }) => ({ name, description, parameters }));
  const confirmed = [];
  const diverged = [];
  const notices = [];
  let aborted = 0;
  const connection = {
    toolCalls: [],
    tool: async (request) => { connection.toolCalls.push(["execute", request]); return { pending: true }; },
    waitTool: async (request) => {
      connection.toolCalls.push(["wait", request]);
      return connection.toolCalls.length < 4 ? { pending: true }
        : { result: { outcome: "completed", result: { content: [{ type: "text", text: "consented" }] } } };
    },
    cancelTool: async () => ({ accepted: true }),
    surface: async () => surface(),
    surfaceDiverged: async (request) => { diverged.push(request); return { accepted: true }; },
    confirmSurface: async (request) => { confirmed.push(request); return confirm(request); },
  };
  const initial = { surface_generation: 0, system_text: "OLD SYSTEM", tools: [tool("read"), tool("knowhow")] };
  registerPlanTools(pi, { session: (id) => (id === "s" ? { connection, initial } : undefined) });
  let systemPrompt;
  const ctx = {
    sessionManager: { getSessionId: () => "s" },
    getSystemPrompt: () => override ?? systemPrompt,
    abort: () => { aborted += 1; },
    ui: { notify: (text) => notices.push(text) },
  };
  return {
    connection, definitions, ctx,
    active: () => active,
    confirmed, diverged, notices, aborted: () => aborted,
    // One model request's `context_with_system`, its system messages declaring `tools`.
    async request(tools) {
      const messages = [{ role: "system", content: "x", toolsAdded: tools.map((t) => ({ name: t.name, description: t.description, parameters: t.input_schema })) },
        { role: "user", content: "hi" }];
      await pi.emit("context_with_system", { type: "context_with_system", messages }, ctx);
    },
    async start() { await pi.emit("session_start", {}, ctx); },
    async call(toolName) { return (await pi.emit("tool_call", { type: "tool_call", toolName, toolCallId: "c1", input: {} }, ctx))[0]; },
    // One run's start: Pi's before_agent_start, then agent_start once its options are set.
    async run() {
      const [result] = await pi.emit("before_agent_start", { systemPrompt: "pi's own" }, ctx);
      systemPrompt = result?.systemPrompt;
      await pi.emit("agent_start", {}, ctx);
      return systemPrompt;
    },
  };
}

const changed = { generation: 1, system_text: "NEW SYSTEM", tools: [tool("read")], install: true };
const effective = { generation: 0, system_text: "OLD SYSTEM", tools: [tool("read"), tool("knowhow")] };

test("a_due_change_is_installed_read_back_and_confirmed_at_the_runs_start", async () => {
  const r = rig({ surface: () => changed, confirm: () => ({ ...changed, install: undefined }) });
  await r.start();
  assert.deepEqual(r.active(), ["read", "knowhow"]);
  assert.equal(await r.run(), "NEW SYSTEM");
  assert.deepEqual(r.active(), ["read"], "the dropped tool is no longer offered");
  assert.deepEqual(r.confirmed, [{ generation: 1, verified: true }]);
  assert.equal(r.aborted(), 0);
});

test("an_install_another_extension_overrode_is_reported_and_put_back", async () => {
  const r = rig({ surface: () => changed, confirm: () => effective, override: "SOMEONE ELSE'S" });
  await r.start();
  await r.run();
  assert.deepEqual(r.confirmed, [{ generation: 1, verified: false, reason: "install_not_verified" }]);
  assert.deepEqual(r.active(), ["read", "knowhow"], "the plan in effect is put back");
  assert.equal(r.aborted(), 0, "a change that isn't required doesn't stop the run");
});

test("a_failed_required_change_stops_the_run_before_its_first_request", async () => {
  const r = rig({ surface: () => changed, confirm: () => ({ ...effective, abort: "host_relaunch_failed" }),
    override: "SOMEONE ELSE'S" });
  await r.start();
  await r.run();
  assert.equal(r.aborted(), 1);
  assert.match(r.notices[0], /host_relaunch_failed/);
});

test("an_unreachable_module_keeps_the_surface_in_effect", async () => {
  const r = rig({ surface: () => { throw new Error("down"); }, confirm: () => assert.fail("nothing to confirm") });
  await r.start();
  assert.equal(await r.run(), "OLD SYSTEM");
  assert.deepEqual(r.active(), ["read", "knowhow"]);
  assert.equal(r.confirmed.length, 0);
});

test("a_call_to_a_tool_outside_the_plan_is_blocked_by_name", async () => {
  const r = rig({ surface: () => effective, confirm: () => effective });
  await r.start();
  assert.equal(await r.call("read"), undefined, "a plan tool goes on to the module");
  assert.deepEqual(await r.call("bash"), { block: true, reason: "tool_not_selected" }, "Pi's built-in is refused");
});

test("a_request_declaring_the_runs_own_tools_goes_on", async () => {
  const r = rig({ surface: () => effective, confirm: () => effective });
  await r.start();
  await r.run();
  await r.request(effective.tools);
  assert.equal(r.aborted(), 0);
  assert.equal(r.diverged.length, 0);
});

test("a_request_whose_tools_changed_mid_run_stops_the_run", async () => {
  const r = rig({ surface: () => effective, confirm: () => effective });
  await r.start();
  await r.run();
  // Another extension switched a built-in on after the run started.
  await r.request([...effective.tools, tool("bash")]);
  assert.equal(r.aborted(), 1);
  assert.deepEqual(r.diverged, [{ generation: 0 }]);
  assert.match(r.notices.at(-1), /host_relaunch_failed/);
});

test("a_tool_call_still_running_in_the_module_is_asked_for_again_until_it_settles", async () => {
  const r = rig({ surface: () => effective, confirm: () => effective });
  await r.start();
  const result = await r.definitions.get("read").execute("c1", {}, undefined, undefined, r.ctx);
  assert.deepEqual(result.content, [{ type: "text", text: "consented" }]);
  assert.deepEqual(r.connection.toolCalls.map(([kind]) => kind), ["execute", "wait", "wait", "wait"]);
  for (const [, request] of r.connection.toolCalls) assert.equal(request.call_id, "c1");
});
