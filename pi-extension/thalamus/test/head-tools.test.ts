import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { createHeadConnector } from "../head/connect.ts";
import { callKey, piResult, registerPlanTools } from "../head/tools.ts";
import type { HeadSession } from "../head/bootstrap.ts";
import type { ExtensionAPI, SessionEntry, ToolInfo } from "../host.ts";
import type { ConfirmBody, DivergedBody, OpenBody, PiToolOrder, StepRefusedBody, SurfaceBody, ToolCallKey, ToolExecuteBody } from "../wire.ts";
import { fakePi } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

const tool = (name: string, description = `${name} tool`) => ({ name, description, input_schema: { type: "object", properties: {} } });

// A fake Pi with the tool APIs a plan change uses, and one attached session whose module
// answers the run-start surface with `surface()` and each confirmation with
// `confirm(request)`. `override` replaces the system prompt Pi reports once the run's
// options are set, as another extension could.
function rig({ surface, confirm, override, model, toolConnection }: {
  surface?: (request: SurfaceBody) => unknown;
  confirm?: (request: ConfirmBody) => unknown;
  override?: string;
  model?: { provider: string; id: string };
  toolConnection?: HeadSession["connection"];
} = {}) {
  const pi = fakePi();
  // The tool definitions the extension registered, which the tests call as Pi would.
  const definitions = new Map<string, Observed>();
  let active: string[] = [];
  pi.registerTool = ((definition: Observed) => { definitions.set(definition.name, definition); }) as ExtensionAPI["registerTool"];
  pi.setActiveTools = (names) => { active = names.filter((name) => definitions.has(name)); };
  pi.getActiveTools = () => [...active];
  pi.getAllTools = () => fake<ToolInfo[]>([...definitions.values()].map(({ name, description, parameters }) => ({ name, description, parameters })));
  const confirmed: ConfirmBody[] = [];
  const orders: PiToolOrder[] = [];
  const diverged: DivergedBody[] = [];
  const refused: StepRefusedBody[] = [];
  const notices: string[] = [];
  let aborted = 0;
  const toolCalls: [string, ToolCallKey][] = [];
  const connection = {
    toolCalls,
    tool: async (request: ToolExecuteBody) => { toolCalls.push(["execute", request]); return { pending: true }; },
    waitTool: async (request: ToolCallKey) => {
      toolCalls.push(["wait", request]);
      return toolCalls.length < 4 ? { pending: true }
        : { result: { outcome: "completed", result: { content: [{ type: "text", text: "consented" }] } } };
    },
    cancelTool: async () => ({ accepted: true }),
    surface: async (request: SurfaceBody) => surface!(request),
    surfaceDiverged: async (request: DivergedBody) => { diverged.push(request); return { accepted: true }; },
    confirmSurface: async (request: ConfirmBody) => { confirmed.push(request); return confirm!(request); },
    setToolOrder: (order: PiToolOrder) => { orders.push(order); },
    stepRefused: async (request: StepRefusedBody) => { refused.push(request); return {}; },
    outageMs: () => 0,
  };
  const initial = { surface_generation: 0, system_text: "OLD SYSTEM", tools: [tool("read"), tool("knowhow")] };
  const plan = registerPlanTools(pi, { session: (id) => (id === "s" ? fake<HeadSession>({ connection: toolConnection ?? connection, initial }) : undefined), confirmRetryMs: 0 });
  let systemPrompt: string | undefined;
  const ctx = {
    sessionManager: { getSessionId: () => "s" },
    getSystemPrompt: () => override ?? systemPrompt,
    abort: () => { aborted += 1; },
    ui: { notify: (text: string) => notices.push(text) },
    model,
  };
  return {
    connection, definitions, ctx,
    // The system text a fork copies for this session's runs (head/forks.ts).
    systemText: (id: string) => plan.systemText(id),
    active: () => active,
    confirmed, orders, diverged, refused, notices, aborted: () => aborted,
    // One model request's `context_with_system`, its system messages declaring `tools`.
    async request(tools: { name: string; description: string; input_schema: unknown }[]) {
      const messages = [{ role: "system", content: "x", toolsAdded: tools.map((t) => ({ name: t.name, description: t.description, parameters: t.input_schema })) },
        { role: "user", content: "hi" }];
      await pi.emit("context_with_system", { type: "context_with_system", messages }, ctx);
    },
    // The session attaching, which compose.ts reports to the plan's tools.
    async start() { plan.attached("s"); },
    async call(toolName: string) { return (await pi.emit("tool_call", { type: "tool_call", toolName, toolCallId: "c1", input: {} }, ctx))[0]; },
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

test("tool result text prefers output to content and serializes the whole fallback", () => {
  assert.deepEqual(piResult({ content: [{ type: "text", text: "not shown" }], output: "é" }).content,
    [{ type: "text", text: "é" }]);
  assert.deepEqual(piResult({ extra: "x", result: "ok" }).content,
    [{ type: "text", text: '{"extra":"x","result":"ok"}' }]);
  assert.deepEqual(piResult({ extra: "x", result: [1e-6, 1.0] }).content,
    [{ type: "text", text: '{"extra":"x","result":[0.000001,1]}' }]);
});

test("delivered tool errors set Pi's flag without replacing result content", async () => {
  const content = [
    { type: "text", text: "Approval needed 🪄\nTry again after approval." },
    { type: "image", mimeType: "image/png", data: "dGVzdA==" },
    { type: "text", text: "Use the same reference." },
  ];
  const structuredContent = { resume_id: "call-2" };
  let result: unknown;
  const r = rig({ toolConnection: fake<HeadSession["connection"]>({
    tool: async () => ({ result: { outcome: "completed", result } }),
    outageMs: () => 0,
    setToolOrder: () => {},
  }) });
  await r.start();
  const execute = () => r.definitions.get("read")!.execute("c1", {}, undefined, undefined, r.ctx);
  result = { content, structuredContent, isError: false };
  const success = { content, structuredContent, details: undefined };
  assert.deepEqual(await execute(), success);
  result = { content, structuredContent, isError: true };
  assert.deepEqual(await execute(), { ...success, isError: true });
  result = { content, error: { code: "spend_approval_pending" } };
  assert.deepEqual(await execute(), { content, details: undefined, isError: true });
});

test("a module-cancelled Pi tool returns an error with an unknown-outcome message", async () => {
  const r = rig({ toolConnection: fake<HeadSession["connection"]>({
    tool: async () => ({ pending: true }),
    waitTool: async () => ({ result: { outcome: "cancelled" } }),
    outageMs: () => 0,
    setToolOrder: () => {},
  }) });
  await r.start();
  const result = await r.definitions.get("read")!.execute("c1", {}, undefined, undefined, r.ctx);
  assert.equal(result.isError, true);
  assert.deepEqual(result.content, [{
    type: "text",
    text: "The call was cancelled before it finished, so it may have run partly or fully. Check its effects before repeating it.",
  }]);
});

test("an object without properties is registered and verified as a no-argument tool", async () => {
  const input = { type: "object", additionalProperties: false };
  const submit = { ...tool("submit_result"), input_schema: { type: "object" } };
  const update = { ...changed, tools: [
    { ...tool("read"), input_schema: input, schema_digest: "a".repeat(64) },
    submit,
  ] };
  const r = rig({ surface: () => update, confirm: () => ({ ...update, install: undefined }) });
  await r.start();
  await r.run();
  const expected = { type: "object", additionalProperties: false, properties: {} };
  assert.deepEqual(r.definitions.get("read")!.parameters, expected);
  assert.equal(JSON.stringify(r.definitions.get("submit_result")!.parameters), '{"type":"object"}');
  await r.request([{ ...tool("read"), input_schema: expected }, submit]);
  assert.deepEqual(r.confirmed, [{ generation: 1, verified: true, tool_names: ["read", "submit_result"] }]);
  assert.equal(r.aborted(), 0);
  assert.deepEqual(input, { type: "object", additionalProperties: false });
});

test("an_attached_plan_without_system_text_never_inherits_the_pi_prompt", async () => {
  const empty = { ...effective, system_text: null };
  const r = rig({ surface: () => empty, confirm: () => empty });
  await r.start();
  assert.equal(await r.run(), "");
  // A fork copies the same empty text, not Pi's prompt; a session without a surface has none.
  assert.equal(r.systemText("s"), "");
  assert.equal(r.systemText("other"), undefined);
});

test("a_due_change_is_installed_read_back_and_confirmed_at_the_runs_start", async () => {
  const r = rig({ surface: () => changed, confirm: () => ({ ...changed, install: undefined }) });
  await r.start();
  assert.deepEqual(r.active(), ["read", "knowhow"]);
  assert.equal(await r.run(), "NEW SYSTEM");
  assert.deepEqual(r.active(), ["read"], "the dropped tool is no longer offered");
  assert.deepEqual(r.confirmed, [{ generation: 1, verified: true, tool_names: ["read"] }]);
  assert.deepEqual(r.orders, [{ generation: 0, names: ["read", "knowhow"] }, { generation: 1, names: ["read"] }]);
  assert.equal(r.aborted(), 0);
});

// A pending change applies at a run that starts on another model or route: the module
// compares the run's provider and model with the session's previous request.
test("a_runs_start_names_its_provider_and_model", async () => {
  const asked: SurfaceBody[] = [];
  const r = rig({ surface: (request) => { asked.push(request); return effective; }, confirm: () => effective,
    model: { provider: "anthropic", id: "claude-opus-5-5" } });
  await r.start();
  await r.run();
  assert.deepEqual(asked, [{ provider: "anthropic", model: "claude-opus-5-5" }]);
  // A context without a model asks with an empty body, as before.
  const bareAsked: SurfaceBody[] = [];
  const bare = rig({ surface: (request) => { bareAsked.push(request); return effective; }, confirm: () => effective });
  await bare.start();
  await bare.run();
  assert.deepEqual(bareAsked, [{}]);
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

test("a_confirmation_whose_answer_was_lost_is_asked_again", async () => {
  let answers = 0;
  const r = rig({ surface: () => changed, confirm: () => {
    answers += 1;
    if (answers === 1) throw new Error("confirmation link lost");
    return { ...changed, install: undefined };
  } });
  await r.start();
  assert.equal(await r.run(), "NEW SYSTEM");
  assert.deepEqual(r.confirmed, Array(2).fill({ generation: 1, verified: true, tool_names: ["read"] }),
    "the same report is sent again");
  assert.equal(r.aborted(), 0);
  await r.request(changed.tools);
  assert.equal(r.aborted(), 0, "the confirmed run's request goes on");
});

test("a_run_whose_install_is_never_confirmed_stops_and_the_install_stays_pending", async () => {
  let reachable = false;
  let offer = () => changed;
  const r = rig({ surface: () => offer(), confirm: () => {
    if (!reachable) throw new Error("confirmation link lost");
    return { ...changed, install: undefined };
  } });
  await r.start();
  await r.run();
  assert.equal(r.confirmed.length, 3, "the report is sent again before the run is stopped");
  assert.equal(r.aborted(), 1, "the run stops before its first request");
  assert.deepEqual(r.refused, [{ reason: "surface_unconfirmed", detail: "confirmation link lost" }]);
  assert.match(r.notices[0], /surface_unconfirmed/);
  // A request the run still makes doesn't go out on a surface the module never confirmed,
  // even one declaring exactly that surface's tools.
  await r.request(changed.tools);
  assert.equal(r.aborted(), 2);
  assert.equal(r.diverged.length, 0);
  // The next run reports the install again, even when the module's run-start surface
  // can't be read, and goes on once the module answers.
  offer = () => { throw new Error("down"); };
  reachable = true;
  assert.equal(await r.run(), "NEW SYSTEM");
  assert.equal(r.confirmed.length, 4);
  assert.deepEqual(r.confirmed.at(-1), { generation: 1, verified: true, tool_names: ["read"] });
  assert.equal(r.aborted(), 2);
  await r.request(changed.tools);
  assert.equal(r.aborted(), 2, "the confirmed run's request goes on");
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
  assert.match(r.notices.at(-1)!, /host_relaunch_failed/);
});

test("a_tool_call_still_running_in_the_module_is_asked_for_again_until_it_settles", async () => {
  const r = rig({ surface: () => effective, confirm: () => effective });
  await r.start();
  const result = await r.definitions.get("read").execute("c1", {}, undefined, undefined, r.ctx);
  assert.deepEqual(result.content, [{ type: "text", text: "consented" }]);
  assert.deepEqual(r.connection.toolCalls.map(([kind]) => kind), ["execute", "wait", "wait", "wait"]);
  for (const [, request] of r.connection.toolCalls) assert.equal(request.call_id, "c1");
});

// Pi's journal as a session manager reads it: entries by id, each naming its parent.
function journal(entries: readonly SessionEntry[]) {
  const byId = new Map(entries.map((entry) => [entry.id, entry]));
  return { getLeafId: () => entries.at(-1)?.id ?? null, getEntry: (id: string) => byId.get(id) };
}
// Entries with only the fields the key lookup reads.
const reply = (id: string, parentId: string | null, calls: string[]) => fake<SessionEntry>({ type: "message", id, parentId, message: { role: "assistant",
  content: calls.map((call) => ({ type: "toolCall", id: call, name: "read", arguments: {} })) } });
const answer = (id: string, parentId: string, call: string) => fake<SessionEntry>({ type: "message", id, parentId,
  message: { role: "toolResult", toolCallId: call, content: [] } });

test("a_call_is_keyed_by_its_session_and_the_reply_holding_it_even_when_a_later_step_reuses_its_id", () => {
  // The model used `call_0` in two steps; each step's call is keyed by its own reply, and
  // every key names the session, since an entry id is unique only within its session.
  const entries = [reply("r1", null, ["call_0"]), answer("t1", "r1", "call_0"),
    reply("r2", "t1", ["call_0", "call_1"])];
  assert.equal(callKey(journal(entries), "ses-1", "call_0"), "ses-1/r2/call_0");
  // A sibling's result already stored doesn't hide the reply.
  entries.push(answer("t2", "r2", "call_0"), fake<SessionEntry>({ type: "model_change", id: "m", parentId: "t2" }));
  assert.equal(callKey(journal(entries), "ses-1", "call_1"), "ses-1/r2/call_1");
  // The newest reply doesn't hold this call: no key rather than another reply's.
  assert.equal(callKey(journal(entries), "ses-1", "call_9"), undefined);
  assert.equal(callKey(undefined, "ses-1", "call_0"), undefined);
  // Without the session's id there is no key that is unique across sessions.
  assert.equal(callKey(journal(entries), undefined, "call_0"), undefined);
});

test("a_keyed_call_names_its_key_on_every_request_for_it", async () => {
  const r = rig({ surface: () => effective, confirm: () => effective });
  await r.start();
  r.ctx.sessionManager = { ...r.ctx.sessionManager, ...journal([reply("r1", null, ["c1"])]) };
  await r.definitions.get("read").execute("c1", {}, undefined, undefined, r.ctx);
  for (const [, request] of r.connection.toolCalls) {
    assert.equal(request.call_id, "c1");
    assert.equal(request.call_key, "s/r1/c1");
  }
});

const unknownContent = [{ type: "text", text: "this call may have run; check its effects before repeating it" }];

for (const fault of ["outage", "undecodable reply", "module refusal"] as const) {
  test(`a keyed Pi tool handles ${fault} on the module's link`, async (t) => {
    let clock = 0;
    const requests: { path: string; text: string }[] = [];
    const connection = createHeadConnector({
      link: { origin: "http://module.test", token: "a".repeat(64) },
      outageMs: 25, retryMs: 10, now: () => clock, sleep: async (ms) => { clock += ms; },
      fetchImpl: async (url, init) => {
        const path = new URL(String(url)).pathname;
        const text = String(init?.body);
        const envelope = { protocol_version: 4, request_id: JSON.parse(text).request_id };
        if (path === "/pi/open") return Response.json({ ...envelope, lineage: "test", first_ordinal: 0, session_token: "b".repeat(64) });
        requests.push({ path, text });
        if (fault === "outage") return new Response(null, { status: 503 });
        if (fault === "module refusal") return Response.json({ ...envelope, accepted: false, reason: "thalamus_unavailable" });
        if (path === "/pi/tools/execute") return Response.json({ ...envelope, pending: true });
        return new Response("{invalid");
      },
    });
    t.after(() => connection.close());
    await connection.open(fake<OpenBody>({ session_id: "s" }));
    const r = rig({ toolConnection: connection });
    r.ctx.sessionManager = { ...r.ctx.sessionManager, ...journal([reply("r1", null, ["c1"])]) };
    await r.start();
    const result = r.definitions.get("read").execute("c1", {}, undefined, undefined, r.ctx);
    if (fault === "module refusal") {
      await assert.rejects(result, { code: "thalamus_unavailable" });
      assert.deepEqual(requests.map(({ path }) => path), ["/pi/tools/execute"]);
    } else {
      assert.deepEqual((await result).content, unknownContent);
      if (fault === "outage") {
        assert.equal(clock, 25, "the adapter waited out the whole outage window");
        assert.deepEqual(requests.map(({ path }) => path), Array(3).fill("/pi/tools/execute"));
        assert.equal(new Set(requests.map(({ text }) => text)).size, 1, "recovery only sent the same keyed request");
      } else {
        assert.deepEqual(requests.map(({ path }) => path), ["/pi/tools/execute", "/pi/tools/wait"]);
      }
    }
    assert.ok(requests.every(({ text }) => JSON.parse(text).call_key === "s/r1/c1"));
  });
}

// A call to a tool a pending plan change removes is refused with the contract's removal
// sentence, not a code. Pi writes a refused call's error message as its result, so the
// message must be that sentence, not a protocol failure the model can't act on.
test("a_call_refused_with_a_sentence_reaches_the_model_as_that_sentence", async (t) => {
  await checkRefusalSentence(t, 'Tool "read" is no longer available. Do not call it.');
});

test("Pi sends the program-move refusal verbatim", async (t) => {
  await checkRefusalSentence(t, 'Tool "read" is now available only inside code programs. Call it as tools.read from codemode, not directly.');
});

async function checkRefusalSentence(t: TestContext, sentence: string) {
  const connection = createHeadConnector({
    link: { origin: "http://module.test", token: "a".repeat(64) },
    fetchImpl: async (url, init) => {
      const path = new URL(String(url)).pathname;
      const envelope = { protocol_version: 4, request_id: JSON.parse(String(init?.body)).request_id };
      if (path === "/pi/open") return Response.json({ ...envelope, lineage: "test", first_ordinal: 0, session_token: "b".repeat(64) });
      return Response.json({ ...envelope, accepted: false, reason: sentence });
    },
  });
  t.after(() => connection.close());
  await connection.open(fake<OpenBody>({ session_id: "s" }));
  const r = rig({ toolConnection: connection });
  r.ctx.sessionManager = { ...r.ctx.sessionManager, ...journal([reply("r1", null, ["c1"])]) };
  await r.start();
  await assert.rejects(r.definitions.get("read").execute("c1", {}, undefined, undefined, r.ctx),
    { code: "tool_refused", message: sentence });
}

// A call's own reply limit counts only time the module could answer: a call the module
// still runs (`pending`) across an outage is not ended by its limit while the outage
// lasts, and is still ended by it once the module answers again and the limit passes.
test("a_tool_calls_own_reply_limit_doesnt_count_an_outage", async () => {
  let clock = 0;
  let away = 0;
  let waits = 0;
  const cancels: unknown[] = [];
  const pi = fakePi();
  pi.registerTool = ((definition: Observed) => { definitions.set(definition.name, definition); }) as ExtensionAPI["registerTool"];
  pi.setActiveTools = () => {};
  pi.getActiveTools = () => ["read"];
  const definitions = new Map<string, Observed>();
  const limited = { ...tool("read"), reply: { max_ms: 1_000 } };
  const connection = fake<HeadSession["connection"]>({
    setToolOrder: () => {},
    tool: async () => ({ pending: true }),
    // Each wait spans 20 s of the clock, all of it while the module was away, until the
    // fourth answers.
    waitTool: async () => {
      waits += 1;
      clock += 20_000;
      away += 20_000;
      return waits < 4 ? { pending: true } : { result: { outcome: "completed", result: "done" } };
    },
    cancelTool: async (request: unknown) => { cancels.push(request); return { accepted: true }; },
    outageMs: () => away,
  });
  const plan = registerPlanTools(pi, { session: () => fake<HeadSession>({ connection, initial: { surface_generation: 0, tools: [limited] } }),
    loadSchema: async () => fake({}), now: () => clock });
  const ctx = { sessionManager: { getSessionId: () => "s", ...journal([reply("r1", null, ["c1"])]) }, ui: { notify() {} }, abort() {} };
  plan.attached("s");
  const result = await definitions.get("read").execute("c1", {}, undefined, undefined, ctx);
  assert.deepEqual(result.content, [{ type: "text", text: "done" }], "the outage didn't use up the call's limit");
  assert.equal(cancels.length, 0);
  // With the module answering `pending` the whole time, the same limit ends the call.
  waits = 0;
  clock = 0;
  const reachable = fake<HeadSession["connection"]>({
    setToolOrder: () => {},
    tool: async () => ({ pending: true }),
    waitTool: async () => { waits += 1; clock += 20_000; return { pending: true }; },
    cancelTool: async (request: unknown) => { cancels.push(request); return new Promise(() => {}); },
    outageMs: () => 0,
  });
  const other = fakePi();
  const registered = new Map<string, Observed>();
  other.registerTool = ((definition: Observed) => { registered.set(definition.name, definition); }) as ExtensionAPI["registerTool"];
  other.setActiveTools = () => {};
  other.getActiveTools = () => ["read"];
  registerPlanTools(other, { session: () => fake<HeadSession>({ connection: reachable, initial: { surface_generation: 0, tools: [limited] } }),
    loadSchema: async () => fake({}), now: () => clock }).attached("s");
  assert.deepEqual((await registered.get("read").execute("c1", {}, undefined, undefined, ctx)).content, unknownContent);
  assert.deepEqual(cancels, [{ call_id: "c1", call_key: "s/r1/c1" }],
    "the call was cancelled by its key without waiting for the cancel reply");
  // A call that its provider holds has no limit, however many hours pass.
  waits = 0;
  cancels.length = 0;
  reachable.waitTool = async () => {
    waits += 1;
    if (waits === 1) return { pending: true, held: true };
    clock += 3_600_000;
    return waits < 5 ? { pending: true } : { result: { outcome: "completed", result: "approved" } };
  };
  assert.deepEqual((await registered.get("read").execute("c1", {}, undefined, undefined, ctx)).content,
    [{ type: "text", text: "approved" }]);
  assert.equal(cancels.length, 0);
});

test("an undeclared call can outlast ten minutes but not the full day and reply margin", async () => {
  let clock = 0;
  let elapsed = 660_000;
  const definitions = new Map<string, Observed>();
  const pi = fakePi();
  pi.registerTool = ((definition: Observed) => { definitions.set(definition.name, definition); }) as ExtensionAPI["registerTool"];
  pi.setActiveTools = () => {};
  pi.getActiveTools = () => ["read"];
  const connection = fake<HeadSession["connection"]>({
    setToolOrder: () => {},
    tool: async () => { clock += elapsed; return { pending: true }; },
    waitTool: async () => ({ result: { outcome: "completed", result: "done" } }),
    cancelTool: async () => ({ accepted: true }),
    outageMs: () => 0,
  });
  registerPlanTools(pi, { session: () => fake<HeadSession>({ connection, initial: { surface_generation: 0, tools: [tool("read")] } }),
    loadSchema: async () => fake({}), now: () => clock }).attached("s");
  const ctx = { sessionManager: { getSessionId: () => "s", ...journal([reply("r1", null, ["c1"])]) }, ui: { notify() {} }, abort() {} };
  const run = () => definitions.get("read").execute("c1", {}, undefined, undefined, ctx);
  assert.deepEqual((await run()).content, [{ type: "text", text: "done" }]);
  elapsed = 86_430_000;
  assert.deepEqual((await run()).content, unknownContent);
});

test("tool_wait_names_a_running_plan_tool_call_until_the_module_answers_it", async () => {
  const definitions = new Map<string, Observed>();
  const pi = fakePi();
  pi.registerTool = ((definition: Observed) => { definitions.set(definition.name, definition); }) as ExtensionAPI["registerTool"];
  pi.setActiveTools = () => {};
  pi.getActiveTools = () => ["read"];
  const seen: ({ since: number } | null)[] = [];
  let plan!: ReturnType<typeof registerPlanTools>;
  const connection = fake<HeadSession["connection"]>({
    setToolOrder: () => {},
    tool: async () => { seen.push(plan.toolWait("s")); return { pending: true }; },
    waitTool: async () => { seen.push(plan.toolWait("s")); return { result: { outcome: "completed", result: "done" } }; },
    cancelTool: async () => ({ accepted: true }),
    outageMs: () => 0,
  });
  plan = registerPlanTools(pi, { session: () => fake<HeadSession>({ connection, initial: { surface_generation: 0, tools: [tool("read")] } }),
    loadSchema: async () => fake({}) });
  const ctx = { sessionManager: { getSessionId: () => "s", ...journal([reply("r1", null, ["c1"])]) }, ui: { notify() {} }, abort() {} };
  plan.attached("s");
  assert.equal(plan.toolWait("s"), null, "no call runs before the call");
  const before = Date.now();
  await definitions.get("read").execute("c1", {}, undefined, undefined, ctx);
  assert.equal(seen.length, 2);
  for (const wait of seen) assert.ok(wait && wait.since >= before, "the call counts while the module runs it");
  assert.equal(seen[0]!.since, seen[1]!.since, "one wait keeps one start");
  assert.equal(plan.toolWait("s"), null, "an answered call no longer counts");
  assert.equal(plan.toolWait("other"), null);
});

test("a_tool_free_chat_switches_every_tool_off_and_stops_a_request_that_declares_one", async () => {
  const pi = fakePi();
  // Pi starts with its own tools on.
  let active = ["read", "bash"];
  pi.registerTool = () => { throw new Error("a tool-free chat registers no tool"); };
  pi.setActiveTools = (names) => { active = [...names]; };
  pi.getActiveTools = () => [...active];
  const diverged: DivergedBody[] = [];
  let aborted = 0;
  const connection = { setToolOrder: () => {}, outageMs: () => 0,
    surfaceDiverged: async (request: DivergedBody) => { diverged.push(request); return { accepted: true }; } };
  const plan = registerPlanTools(pi, { confirmRetryMs: 0,
    session: () => fake<HeadSession>({ connection, initial: { surface_generation: 0, system_text: "S", tools: [] } }) });
  const ctx = { sessionManager: { getSessionId: () => "s" }, getSystemPrompt: () => "S", abort: () => { aborted += 1; }, ui: { notify() {} } };
  plan.attached("s");
  assert.deepEqual(active, []);
  const request = (toolsAdded: unknown[]) => pi.emit("context_with_system",
    { type: "context_with_system", messages: [{ role: "system", content: "S", toolsAdded }, { role: "user", content: "hi" }] }, ctx);
  await request([]);
  assert.equal(aborted, 0);
  await request([{ name: "bash", description: "Pi's own", parameters: {} }]);
  assert.equal(aborted, 1);
  assert.deepEqual(diverged, [{ generation: 0 }]);
});
